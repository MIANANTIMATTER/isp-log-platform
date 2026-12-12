//! `isp-search`'s JSON on its socket (ADR 0030), written and read here without `search-service`'s code: the lookup
//! body, and the answer decoded into the form the oracle compares. Decoding also checks that the answer agrees with
//! itself: each RFC 3339 time with its nanoseconds, each count with its list, `start_known` and `ended` with the
//! bounds.

use std::collections::BTreeMap;
use std::net::IpAddr;

use jiff::Timestamp;
use search_core::{ExactLookup, ResultRow, SessionResult};
use serde_json::{Map, Value, json};

use crate::compare::Answer;
use crate::model::{ICMP, ICMPV6, TCP, UDP};

const PROTOCOLS: [(&str, i32); 6] = [
    ("tcp", TCP),
    ("udp", UDP),
    ("icmp", ICMP),
    ("icmpv6", ICMPV6),
    ("gre", 5),
    ("esp", 6),
];
const EVENT_TYPES: [(&str, i32); 4] = [
    ("nat_translation", 1),
    ("firewall_connection", 2),
    ("nat_session", 3),
    ("nat_port_block", 4),
];

/// RFC 3339 with nanoseconds, in UTC.
///
/// # Errors
/// A time outside jiff's range.
pub fn rfc3339(ns: i64) -> Result<String, String> {
    Timestamp::from_nanosecond(i128::from(ns))
        .map(|t| format!("{t:.9}"))
        .map_err(|_| "a time out of range".to_owned())
}

/// The body of `POST /v1/lookup` for `q`.
///
/// # Errors
/// A protocol `isp-search` does not take, or a time out of range.
pub fn request_body(q: &ExactLookup) -> Result<String, String> {
    let protocol = match q.protocol {
        TCP => "tcp",
        UDP => "udp",
        ICMP => "icmp",
        ICMPV6 => "icmpv6",
        _ => return Err("a protocol isp-search does not take".to_owned()),
    };
    let mut body = Map::new();
    body.insert("tenants".into(), json!(q.tenants));
    body.insert("public_ip".into(), json!(q.public_ip.to_string()));
    match q.public_ports {
        Some((lo, hi)) if lo == hi => {
            body.insert("public_port".into(), json!(lo));
        }
        Some((lo, hi)) => {
            body.insert("public_port_range".into(), json!({"from": lo, "to": hi}));
        }
        None => {}
    }
    body.insert("protocol".into(), json!(protocol));
    body.insert("time".into(), json!(rfc3339(q.time_ns)?));
    if let Some(t) = q.tolerance_seconds {
        body.insert("tolerance_seconds".into(), json!(t));
    }
    if let Some(m) = q.max_rows {
        body.insert("max_rows".into(), json!(m));
    }
    let f = &q.filters;
    let mut filters = Map::new();
    if let Some(ip) = f.destination_ip {
        filters.insert("destination_ip".into(), json!(ip.to_string()));
    }
    if let Some(p) = f.destination_port {
        filters.insert("destination_port".into(), json!(p));
    }
    if let Some(s) = &f.subscriber_ref {
        filters.insert("subscriber_ref".into(), json!(s));
    }
    if let Some(ip) = f.private_ip {
        filters.insert("private_ip".into(), json!(ip.to_string()));
    }
    if let Some(p) = f.private_port {
        filters.insert("private_port".into(), json!(p));
    }
    if let Some(d) = &f.device_id {
        filters.insert("device_id".into(), json!(d));
    }
    if !filters.is_empty() {
        body.insert("filters".into(), Value::Object(filters));
    }
    Ok(Value::Object(body).to_string())
}

/// Reading one answer. Messages name fields, never values.
struct Fields<'a>(&'a Value, &'static str);

impl<'a> Fields<'a> {
    fn get(&self, name: &str) -> Result<&'a Value, String> {
        self.0
            .get(name)
            .ok_or_else(|| format!("{}: {name} is missing", self.1))
    }

    fn i64(&self, name: &str) -> Result<i64, String> {
        self.get(name)?
            .as_i64()
            .ok_or_else(|| format!("{}: {name} is not an integer", self.1))
    }

    fn u64(&self, name: &str) -> Result<u64, String> {
        self.get(name)?
            .as_u64()
            .ok_or_else(|| format!("{}: {name} is not a count", self.1))
    }

    fn u32(&self, name: &str) -> Result<u32, String> {
        u32::try_from(self.u64(name)?).map_err(|_| format!("{}: {name} is too large", self.1))
    }

    fn bool(&self, name: &str) -> Result<bool, String> {
        self.get(name)?
            .as_bool()
            .ok_or_else(|| format!("{}: {name} is not true or false", self.1))
    }

    fn str(&self, name: &str) -> Result<&'a str, String> {
        self.get(name)?
            .as_str()
            .ok_or_else(|| format!("{}: {name} is not text", self.1))
    }

    fn list(&self, name: &str) -> Result<&'a Vec<Value>, String> {
        self.get(name)?
            .as_array()
            .ok_or_else(|| format!("{}: {name} is not a list", self.1))
    }

    fn opt_str(&self, name: &str) -> Result<Option<String>, String> {
        match self.get(name)? {
            Value::Null => Ok(None),
            Value::String(s) => Ok(Some(s.clone())),
            _ => Err(format!("{}: {name} is not text or null", self.1)),
        }
    }

    fn opt_ip(&self, name: &str) -> Result<Option<IpAddr>, String> {
        self.opt_str(name)?
            .map(|s| {
                s.parse()
                    .map_err(|_| format!("{}: {name} is not an address", self.1))
            })
            .transpose()
    }

    fn opt_port(&self, name: &str) -> Result<Option<u16>, String> {
        match self.get(name)? {
            Value::Null => Ok(None),
            v => v
                .as_u64()
                .and_then(|p| u16::try_from(p).ok())
                .map(Some)
                .ok_or_else(|| format!("{}: {name} is not a port", self.1)),
        }
    }

    fn opt_i64(&self, name: &str) -> Result<Option<i64>, String> {
        match self.get(name)? {
            Value::Null => Ok(None),
            v => v
                .as_i64()
                .map(Some)
                .ok_or_else(|| format!("{}: {name} is not an integer", self.1)),
        }
    }

    fn strings(&self, name: &str) -> Result<Vec<String>, String> {
        self.list(name)?
            .iter()
            .map(|v| {
                v.as_str()
                    .map(str::to_owned)
                    .ok_or_else(|| format!("{}: {name} holds a value that is not text", self.1))
            })
            .collect()
    }

    /// `text` is the RFC 3339 form of `ns`.
    fn same_time(&self, text: Option<&str>, ns: Option<i64>, name: &str) -> Result<(), String> {
        let parsed = text
            .map(|t| {
                t.parse::<Timestamp>()
                    .map(|t| t.as_nanosecond())
                    .map_err(|_| format!("{}: {name} is not RFC 3339", self.1))
            })
            .transpose()?;
        if parsed == ns.map(i128::from) {
            Ok(())
        } else {
            Err(format!("{}: {name} and {name}_ns differ", self.1))
        }
    }

    fn named(&self, name: &str, names: &[(&str, i32)]) -> Result<i32, String> {
        let text = self.str(name)?;
        names
            .iter()
            .find(|(n, _)| *n == text)
            .map(|(_, v)| *v)
            .ok_or_else(|| format!("{}: {name} is not a known name", self.1))
    }
}

fn row(v: &Value) -> Result<ResultRow, String> {
    let f = Fields(v, "a row");
    let event_time_ns = f.i64("time_ns")?;
    f.same_time(Some(f.str("time")?), Some(event_time_ns), "time")?;
    Ok(ResultRow {
        row_id: f.str("row_id")?.to_owned(),
        tenant_id: f.str("tenant_id")?.to_owned(),
        event_time_ns,
        device_id: f.str("device_id")?.to_owned(),
        device_hostname: f.str("device_hostname")?.to_owned(),
        subscriber_ref: f.opt_str("subscriber_ref")?,
        private_ip: f.opt_ip("private_ip")?,
        private_port: f.opt_port("private_port")?,
        public_ip: f.opt_ip("public_ip")?,
        public_port: f.opt_port("public_port")?,
        destination_ip: f.opt_ip("destination_ip")?,
        destination_port: f.opt_port("destination_port")?,
        protocol: f.named("protocol", &PROTOCOLS)?,
        event_type: f.named("event_type", &EVENT_TYPES)?,
        raw_archive_ref: f.opt_str("raw_archive_ref")?,
    })
}

fn session(v: &Value, event_type: &str) -> Result<SessionResult, String> {
    let f = Fields(v, "a session or port block");
    if f.str("event_type")? != event_type {
        return Err(format!("{}: event_type is not {event_type}", f.1));
    }
    let start_ns = f.opt_i64("start_ns")?;
    let end_ns = f.opt_i64("end_ns")?;
    f.same_time(f.opt_str("start")?.as_deref(), start_ns, "start")?;
    f.same_time(f.opt_str("end")?.as_deref(), end_ns, "end")?;
    if f.bool("start_known")? != start_ns.is_some() || f.bool("ended")? != end_ns.is_some() {
        return Err(format!(
            "{}: start_known or ended disagrees with its bound",
            f.1
        ));
    }
    let query_ids: BTreeMap<String, String> = f
        .get("query_ids")?
        .as_object()
        .ok_or_else(|| format!("{}: query_ids is not an object", f.1))?
        .iter()
        .map(|(k, v)| {
            v.as_str()
                .map(|s| (k.clone(), s.to_owned()))
                .ok_or_else(|| format!("{}: a query id is not text", f.1))
        })
        .collect::<Result<_, _>>()?;
    Ok(SessionResult {
        tenant_id: f.str("tenant_id")?.to_owned(),
        device_id: f.str("device_id")?.to_owned(),
        device_hostname: f.str("device_hostname")?.to_owned(),
        subscriber_ref: f.opt_str("subscriber_ref")?,
        private_ip: f.opt_ip("private_ip")?,
        private_port: f.opt_port("private_port")?,
        public_ip: f.opt_ip("public_ip")?,
        public_port: f.opt_port("public_port")?,
        public_port_start: f.opt_port("public_port_start")?,
        public_port_end: f.opt_port("public_port_end")?,
        destination_ip: f.opt_ip("destination_ip")?,
        destination_port: f.opt_port("destination_port")?,
        protocol: f.named("protocol", &PROTOCOLS)?,
        query_ids: query_ids.into_iter().collect(),
        start_ns,
        end_ns,
        create_ids: f.strings("create_ids")?,
        delete_ids: f.strings("delete_ids")?,
        raw_archive_refs: f.strings("raw_archive_refs")?,
    })
}

/// Decodes one answer of `POST /v1/lookup`.
///
/// # Errors
/// What is missing or inconsistent, by field name, never with a value.
pub fn parse_answer(body: &str) -> Result<Answer, String> {
    let v: Value = serde_json::from_str(body).map_err(|_| "the answer is not JSON".to_owned())?;
    let top = Fields(&v, "the answer");
    let window = Fields(top.get("window")?, "the window");
    let sessions = Fields(top.get("session_window")?, "the session window");
    let (from_ns, to_ns) = (window.i64("from_ns")?, window.i64("to_ns")?);
    window.same_time(Some(window.str("from")?), Some(from_ns), "from")?;
    window.same_time(Some(window.str("to")?), Some(to_ns), "to")?;
    let (session_from_ns, session_to_ns) = (sessions.i64("from_ns")?, sessions.i64("to_ns")?);
    sessions.same_time(Some(sessions.str("from")?), Some(session_from_ns), "from")?;
    sessions.same_time(Some(sessions.str("to")?), Some(session_to_ns), "to")?;
    let rows = top
        .list("rows")?
        .iter()
        .map(row)
        .collect::<Result<Vec<_>, _>>()?;
    let found_sessions = top
        .list("sessions")?
        .iter()
        .map(|s| session(s, "nat_session"))
        .collect::<Result<Vec<_>, _>>()?;
    let port_blocks = top
        .list("port_blocks")?
        .iter()
        .map(|s| session(s, "nat_port_block"))
        .collect::<Result<Vec<_>, _>>()?;
    let counts = (
        top.u64("row_count")?,
        top.u64("session_count")?,
        top.u64("port_block_count")?,
    );
    if counts
        != (
            rows.len() as u64,
            found_sessions.len() as u64,
            port_blocks.len() as u64,
        )
    {
        return Err("the answer: a count disagrees with its list".to_owned());
    }
    Ok(Answer {
        from_ns,
        to_ns,
        tolerance_seconds: window.u32("tolerance_seconds")?,
        session_from_ns,
        session_to_ns,
        max_session_seconds: sessions.u32("max_session_seconds")?,
        complete: top.bool("complete")?,
        incomplete: top.strings("incomplete")?,
        unavailable: top.list("segments_unavailable")?.len(),
        excluded_rows: top.u64("excluded_rows")?,
        rows,
        sessions: found_sessions,
        port_blocks,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use search_core::Filters;

    fn lookup() -> ExactLookup {
        ExactLookup {
            tenants: vec!["tenant-a".to_owned()],
            public_ip: "203.0.113.5".parse().expect("ip"),
            public_ports: Some((1024, 1024)),
            protocol: TCP,
            time_ns: 1_795_029_600_000_000_001,
            tolerance_seconds: Some(0),
            max_rows: None,
            filters: Filters {
                destination_port: Some(443),
                ..Filters::default()
            },
        }
    }

    #[test]
    fn a_lookup_body_has_the_service_fields_and_nanosecond_time() {
        let body: Value =
            serde_json::from_str(&request_body(&lookup()).expect("body")).expect("json");
        assert_eq!(body["public_port"], 1024);
        assert_eq!(body["time"], "2026-11-18T19:20:00.000000001Z");
        assert_eq!(body["filters"], json!({"destination_port": 443}));
        let mut range = lookup();
        range.public_ports = Some((1, 2));
        range.filters = Filters::default();
        let body: Value = serde_json::from_str(&request_body(&range).expect("body")).expect("json");
        assert_eq!(body["public_port_range"], json!({"from": 1, "to": 2}));
        assert!(body.get("filters").is_none() && body.get("public_port").is_none());
    }

    fn answer() -> Value {
        json!({
            "window": {"from": "2026-11-18T19:20:00Z", "to": "2026-11-18T19:20:01Z",
                       "from_ns": 1_795_029_600_000_000_000_i64, "to_ns": 1_795_029_601_000_000_000_i64,
                       "tolerance_seconds": 0},
            "session_window": {"from": "2026-11-18T19:20:00Z", "to": "2026-11-18T19:20:01Z",
                               "from_ns": 1_795_029_600_000_000_000_i64, "to_ns": 1_795_029_601_000_000_000_i64,
                               "max_session_seconds": 3600},
            "complete": true, "incomplete": [], "segments_unavailable": [], "excluded_rows": 1,
            "row_count": 1, "session_count": 0, "port_block_count": 0, "sessions": [], "port_blocks": [],
            "rows": [{"row_id": "s@1", "tenant_id": "tenant-a", "time": "2026-11-18T19:20:00Z",
                      "time_ns": 1_795_029_600_000_000_000_i64, "device_id": "r", "device_hostname": "h",
                      "subscriber_ref": null, "private_ip": "100.64.0.1", "private_port": 10000,
                      "public_ip": "203.0.113.5", "public_port": 1024, "destination_ip": null,
                      "destination_port": null, "protocol": "tcp", "event_type": "nat_translation",
                      "raw_archive_ref": "ref"}]
        })
    }

    #[test]
    fn an_answer_is_decoded_and_one_that_disagrees_with_itself_is_refused() {
        let a = parse_answer(&answer().to_string()).expect("answer");
        assert_eq!(
            (a.rows.len(), a.excluded_rows, a.rows[0].protocol),
            (1, 1, TCP)
        );
        let mut bad = answer();
        bad["rows"][0]["time"] = json!("2026-11-18T19:20:00.5Z");
        assert_eq!(
            parse_answer(&bad.to_string()).expect_err("time"),
            "a row: time and time_ns differ"
        );
        let mut bad = answer();
        bad["row_count"] = json!(2);
        assert!(parse_answer(&bad.to_string()).is_err());
        let mut bad = answer();
        bad["rows"][0]["protocol"] = json!("sctp");
        assert!(parse_answer(&bad.to_string()).is_err());
    }
}
