//! The JSON of `isp-search`'s API, version 1 (ADR 0030, decision 2).
//!
//! **`POST /v1/lookup`**, body:
//!
//! ```json
//! {"tenants": ["tenant-a"], "public_ip": "203.0.113.7", "public_port": 40123, "protocol": "tcp",
//!  "time": "2026-12-11T10:00:00Z", "tolerance_seconds": 60, "max_rows": 500,
//!  "filters": {"destination_ip": "198.51.100.7", "destination_port": 443, "subscriber_ref": "user.Example01",
//!              "private_ip": "100.64.0.1", "private_port": 40000, "device_id": "dev-bng-01"}}
//! ```
//!
//! `tenants` are the ones `isp-api` authorized. `public_ip` is IPv4 or IPv6. `protocol` is `tcp`, `udp`, `icmp` or
//! `icmpv6`. TCP and UDP take `public_port` or `public_port_range` (`{"from": 1024, "to": 2047}`, inclusive), never
//! both; ICMP takes neither (part 2.3b2). `time` is RFC 3339 with an offset. `tolerance_seconds`, `max_rows` and
//! `filters` are optional; every filter is optional (`subscriber_ref` is the PPPoE user, `device_id` the router's
//! inventory id) and each one given must hold. Unknown fields are refused.
//!
//! **The answer** states the exact window (`from`, `to`, both inclusive, UTC, nanoseconds), the tolerance, the
//! catalog snapshot, what was read, whether the page index fell back, `complete`, and when not complete the reasons
//! (`timeout`, `row_cap`, `read_limit`, `segment_unavailable`), then the unavailable segments by reason, then the
//! translation rows, then the sessions and the port blocks active at some instant of the window (parts 2.3b1 and
//! 2.3b2), each with its start and end or `null` where unknown, and the wider `session_window` their records were
//! read from. **Errors** are `{"request_id": ..., "error": {"code": ..., "message": ...}}`; a message never repeats the
//! request's values.

use std::net::IpAddr;

use jiff::Timestamp;
use search_core::{
    ExactLookup, Filters, ICMP, ICMPV6, ResultRow, SESSION_CLOCK_SLACK_SECONDS, SearchAnswer,
    SessionResult, TCP, UDP,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

/// The body of `POST /v1/lookup`.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LookupBody {
    /// The tenants `isp-api` authorized for the caller.
    pub tenants: Vec<String>,
    /// The public address.
    pub public_ip: String,
    /// One public port (TCP and UDP).
    #[serde(default)]
    pub public_port: Option<u16>,
    /// An inclusive public port range (TCP and UDP), instead of `public_port`.
    #[serde(default)]
    pub public_port_range: Option<PortRange>,
    /// `tcp`, `udp`, `icmp` or `icmpv6`.
    pub protocol: String,
    /// RFC 3339.
    pub time: String,
    /// Optional; at most the service's maximum.
    #[serde(default)]
    pub tolerance_seconds: Option<u32>,
    /// Optional; at most the service's row cap.
    #[serde(default)]
    pub max_rows: Option<u32>,
    /// Optional filters.
    #[serde(default)]
    pub filters: Option<FiltersBody>,
}

/// An inclusive port range.
#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PortRange {
    /// First port.
    pub from: u16,
    /// Last port.
    pub to: u16,
}

/// The filters of a lookup body.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FiltersBody {
    /// Destination address.
    #[serde(default)]
    pub destination_ip: Option<String>,
    /// Destination port.
    #[serde(default)]
    pub destination_port: Option<u16>,
    /// The subscriber reference, such as the PPPoE user.
    #[serde(default)]
    pub subscriber_ref: Option<String>,
    /// Private address.
    #[serde(default)]
    pub private_ip: Option<String>,
    /// Private port.
    #[serde(default)]
    pub private_port: Option<u16>,
    /// The router's inventory id.
    #[serde(default)]
    pub device_id: Option<String>,
}

fn address(field: &str, text: Option<&str>) -> Result<Option<IpAddr>, String> {
    text.map(|t| {
        t.parse()
            .map_err(|_| format!("{field} is not an IPv4 or IPv6 address"))
    })
    .transpose()
}

/// Turns a body into a lookup.
///
/// # Errors
/// Why the body is refused. The message names the field, never its value.
pub fn parse_lookup(body: &[u8]) -> Result<ExactLookup, String> {
    let body: LookupBody = serde_json::from_slice(body)
        .map_err(|e| format!("the body is not a lookup: {}", e.classify_name()))?;
    let public_ip: IpAddr = body
        .public_ip
        .parse()
        .map_err(|_| "public_ip is not an IPv4 or IPv6 address".to_owned())?;
    let protocol = match body.protocol.as_str() {
        "tcp" => TCP,
        "udp" => UDP,
        "icmp" => ICMP,
        "icmpv6" => ICMPV6,
        _ => return Err("protocol must be tcp, udp, icmp or icmpv6".to_owned()),
    };
    let public_ports = match (body.public_port, body.public_port_range) {
        (Some(_), Some(_)) => {
            return Err("give public_port or public_port_range, not both".to_owned());
        }
        (Some(port), None) => Some((port, port)),
        (None, Some(range)) => Some((range.from, range.to)),
        (None, None) => None,
    };
    let f = body.filters.unwrap_or_default();
    let filters = Filters {
        destination_ip: address("filters.destination_ip", f.destination_ip.as_deref())?,
        destination_port: f.destination_port,
        subscriber_ref: f.subscriber_ref,
        private_ip: address("filters.private_ip", f.private_ip.as_deref())?,
        private_port: f.private_port,
        device_id: f.device_id,
    };
    let time: Timestamp = body.time.parse().map_err(|_| {
        "time must be RFC 3339 with an offset, for example 2026-12-11T10:00:00Z".to_owned()
    })?;
    let time_ns =
        i64::try_from(time.as_nanosecond()).map_err(|_| "time is out of range".to_owned())?;
    Ok(ExactLookup {
        tenants: body.tenants,
        public_ip,
        public_ports,
        protocol,
        time_ns,
        tolerance_seconds: body.tolerance_seconds,
        max_rows: body.max_rows,
        filters,
    })
}

/// What a serde error was about, without the input it quotes.
trait Classify {
    fn classify_name(&self) -> &'static str;
}

impl Classify for serde_json::Error {
    fn classify_name(&self) -> &'static str {
        match self.classify() {
            serde_json::error::Category::Io => "read error",
            serde_json::error::Category::Syntax => "invalid JSON",
            serde_json::error::Category::Data => "a field is missing, unknown or of the wrong type",
            serde_json::error::Category::Eof => "the JSON ends early",
        }
    }
}

/// RFC 3339 in UTC with nanoseconds.
#[must_use]
pub fn rfc3339(ns: i64) -> String {
    Timestamp::from_nanosecond(i128::from(ns))
        .map_or_else(|_| ns.to_string(), |t| format!("{t:.9}"))
}

const fn protocol_name(value: i32) -> &'static str {
    match value {
        1 => "tcp",
        2 => "udp",
        3 => "icmp",
        4 => "icmpv6",
        5 => "gre",
        6 => "esp",
        7 => "sctp",
        99 => "other",
        _ => "unspecified",
    }
}

const fn event_type_name(value: i32) -> &'static str {
    match value {
        1 => "nat_translation",
        2 => "firewall_connection",
        3 => "nat_session",
        4 => "nat_port_block",
        _ => "unspecified",
    }
}

/// One row of an answer.
#[derive(Debug, Serialize)]
struct RowJson<'a> {
    row_id: &'a str,
    tenant_id: &'a str,
    time: String,
    time_ns: i64,
    device_id: &'a str,
    device_hostname: &'a str,
    subscriber_ref: Option<&'a str>,
    private_ip: Option<IpAddr>,
    private_port: Option<u16>,
    public_ip: Option<IpAddr>,
    public_port: Option<u16>,
    destination_ip: Option<IpAddr>,
    destination_port: Option<u16>,
    protocol: &'static str,
    event_type: &'static str,
    raw_archive_ref: Option<&'a str>,
}

impl<'a> From<&'a ResultRow> for RowJson<'a> {
    fn from(r: &'a ResultRow) -> Self {
        Self {
            row_id: &r.row_id,
            tenant_id: &r.tenant_id,
            time: rfc3339(r.event_time_ns),
            time_ns: r.event_time_ns,
            device_id: &r.device_id,
            device_hostname: &r.device_hostname,
            subscriber_ref: r.subscriber_ref.as_deref(),
            private_ip: r.private_ip,
            private_port: r.private_port,
            public_ip: r.public_ip,
            public_port: r.public_port,
            destination_ip: r.destination_ip,
            destination_port: r.destination_port,
            protocol: protocol_name(r.protocol),
            event_type: event_type_name(r.event_type),
            raw_archive_ref: r.raw_archive_ref.as_deref(),
        }
    }
}

/// One session or port block of an answer. An unknown start or end is `null` with `start_known` or `ended` false:
/// unbounded, never guessed (ADR 0016).
fn session_json(s: &SessionResult, event_type: &str) -> Value {
    let query_ids: serde_json::Map<String, Value> = s
        .query_ids
        .iter()
        .map(|(k, v)| (k.clone(), Value::String(v.clone())))
        .collect();
    json!({
        "tenant_id": s.tenant_id,
        "start": s.start_ns.map(rfc3339),
        "start_ns": s.start_ns,
        "start_known": s.start_ns.is_some(),
        "end": s.end_ns.map(rfc3339),
        "end_ns": s.end_ns,
        "ended": s.end_ns.is_some(),
        "device_id": s.device_id,
        "device_hostname": s.device_hostname,
        "subscriber_ref": s.subscriber_ref,
        "private_ip": s.private_ip,
        "private_port": s.private_port,
        "public_ip": s.public_ip,
        "public_port": s.public_port,
        "public_port_start": s.public_port_start,
        "public_port_end": s.public_port_end,
        "destination_ip": s.destination_ip,
        "destination_port": s.destination_port,
        "protocol": protocol_name(s.protocol),
        "query_ids": query_ids,
        "event_type": event_type,
        "create_ids": s.create_ids,
        "delete_ids": s.delete_ids,
        "raw_archive_refs": s.raw_archive_refs,
    })
}

/// The answer to a lookup, as JSON.
#[must_use]
pub fn answer_json(request_id: &str, a: &SearchAnswer) -> String {
    let rows: Vec<RowJson<'_>> = a.rows.iter().map(RowJson::from).collect();
    let sessions: Vec<Value> = a
        .sessions
        .iter()
        .map(|s| session_json(s, "nat_session"))
        .collect();
    let port_blocks: Vec<Value> = a
        .port_blocks
        .iter()
        .map(|s| session_json(s, "nat_port_block"))
        .collect();
    let unavailable: Vec<_> = a
        .unavailable
        .iter()
        .map(|u| json!({"segment_id": u.segment_id, "reason": u.reason.name()}))
        .collect();
    json!({
        "request_id": request_id,
        "window": {
            "from": rfc3339(a.from_ns),
            "to": rfc3339(a.to_ns),
            "from_ns": a.from_ns,
            "to_ns": a.to_ns,
            "tolerance_seconds": a.tolerance_seconds,
        },
        "session_window": {
            "from": rfc3339(a.session_read_from_ns),
            "to": rfc3339(a.session_read_to_ns),
            "from_ns": a.session_read_from_ns,
            "to_ns": a.session_read_to_ns,
            "max_session_seconds": a.max_session_seconds,
            "clock_slack_seconds": SESSION_CLOCK_SLACK_SECONDS,
        },
        "snapshot": rfc3339(a.snapshot_micros.saturating_mul(1_000)),
        "segments_considered": a.segments_considered,
        "segments_read": a.segments_read,
        "row_groups_read": a.row_groups_read,
        "bytes_read": a.bytes_read,
        "index_fallback": a.index_fallback,
        "complete": a.complete,
        "incomplete": a.incomplete.iter().map(|i| i.name()).collect::<Vec<_>>(),
        "segments_unavailable": unavailable,
        "excluded_rows": a.excluded_rows,
        "seconds": a.seconds,
        "session_records": a.session_records,
        "row_count": a.rows.len(),
        "rows": rows,
        "session_count": a.sessions.len(),
        "sessions": sessions,
        "port_block_records": a.port_block_records,
        "port_block_count": a.port_blocks.len(),
        "port_blocks": port_blocks,
    })
    .to_string()
}

/// An error answer.
#[must_use]
pub fn error_json(request_id: &str, code: &str, message: &str) -> String {
    json!({"request_id": request_id, "error": {"code": code, "message": message}}).to_string()
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use std::net::Ipv4Addr;

    use search_core::{Incomplete, Reason, Unavailable};

    use super::*;

    #[test]
    fn a_lookup_body_becomes_a_lookup() {
        let lookup = parse_lookup(
            br#"{"tenants":["tenant-a","tenant-b"],"public_ip":"203.0.113.7","public_port":40123,
                 "protocol":"udp","time":"2026-11-18T19:20:00.5+05:00","tolerance_seconds":5,"max_rows":10}"#,
        )
        .expect("lookup");
        assert_eq!(lookup.tenants, ["tenant-a", "tenant-b"]);
        assert_eq!(lookup.public_ip, IpAddr::V4(Ipv4Addr::new(203, 0, 113, 7)));
        assert_eq!(
            (lookup.public_ports, lookup.protocol),
            (Some((40123, 40123)), UDP)
        );
        assert_eq!(lookup.filters, Filters::default());
        assert_eq!(lookup.time_ns, 1_795_011_600_500_000_000);
        assert_eq!(
            (lookup.tolerance_seconds, lookup.max_rows),
            (Some(5), Some(10))
        );
        let v6 = parse_lookup(
            br#"{"tenants":["t"],"public_ip":"2001:db8::1","public_port":1,"protocol":"tcp","time":"2026-11-18T19:20:00Z"}"#,
        )
        .expect("v6");
        assert_eq!(
            (v6.protocol, v6.tolerance_seconds, v6.max_rows),
            (TCP, None, None)
        );
        let range = parse_lookup(
            br#"{"tenants":["t"],"public_ip":"2001:db8::1","public_port_range":{"from":1024,"to":2047},
                 "protocol":"tcp","time":"2026-11-18T19:20:00Z",
                 "filters":{"destination_ip":"2001:db8::9","destination_port":443,"subscriber_ref":"user.Example01",
                            "private_ip":"100.64.0.1","private_port":40000,"device_id":"dev-bng-01"}}"#,
        )
        .expect("range");
        assert_eq!(range.public_ports, Some((1024, 2047)));
        assert_eq!(
            range.filters,
            Filters {
                destination_ip: Some("2001:db8::9".parse().expect("ip")),
                destination_port: Some(443),
                subscriber_ref: Some("user.Example01".to_owned()),
                private_ip: Some("100.64.0.1".parse().expect("ip")),
                private_port: Some(40000),
                device_id: Some("dev-bng-01".to_owned()),
            }
        );
        let icmp = parse_lookup(
            br#"{"tenants":["t"],"public_ip":"203.0.113.7","protocol":"icmp","time":"2026-11-18T19:20:00Z"}"#,
        )
        .expect("icmp");
        assert_eq!((icmp.protocol, icmp.public_ports), (ICMP, None));
    }

    #[test]
    fn bad_bodies_are_refused_without_repeating_their_values() {
        let base = r#""tenants":["t"],"public_ip":"203.0.113.7","public_port":1,"protocol":"tcp","time":"2026-11-18T19:20:00Z""#;
        for (body, why) in [
            ("{".to_owned(), "the JSON ends early"),
            ("[1]".to_owned(), "wrong type"),
            (
                format!("{{{base},\"subscriber\":\"secret-user\"}}"),
                "unknown",
            ),
            (base.replace("203.0.113.7", "secret-host"), "wrong type"),
            ("{\"tenants\": [\"secret\"],}".to_owned(), "invalid JSON"),
            (
                format!("{{{}}}", base.replace("203.0.113.7", "secret-host")),
                "public_ip",
            ),
            (
                format!(
                    "{{{}}}",
                    base.replace("\"public_port\":1", "\"public_port\":65536")
                ),
                "wrong type",
            ),
            (format!("{{{}}}", base.replace("tcp", "gre")), "protocol"),
            (
                format!("{{{base},\"public_port_range\":{{\"from\":1,\"to\":2}}}}"),
                "not both",
            ),
            (
                format!("{{{base},\"public_port_range\":{{\"from\":1,\"secret\":2}}}}"),
                "unknown",
            ),
            (
                format!("{{{base},\"filters\":{{\"private_ip\":\"secret-host\"}}}}"),
                "filters.private_ip",
            ),
            (
                format!("{{{base},\"filters\":{{\"destination_ip\":\"secret-host\"}}}}"),
                "filters.destination_ip",
            ),
            (
                format!("{{{base},\"filters\":{{\"username\":\"secret-user\"}}}}"),
                "unknown",
            ),
            (
                format!(
                    "{{{}}}",
                    base.replace("2026-11-18T19:20:00Z", "2026-11-18 19:20")
                ),
                "RFC 3339",
            ),
            (
                format!(
                    "{{{}}}",
                    base.replace("2026-11-18T19:20:00Z", "2026-11-18T19:20:00")
                ),
                "RFC 3339",
            ),
        ] {
            let message = parse_lookup(body.as_bytes()).expect_err(&body);
            assert!(message.contains(why), "{body}: {message}");
            assert!(!message.contains("secret"), "{message}");
        }
    }

    #[test]
    fn an_answer_states_its_window_reads_and_rows() {
        let row = ResultRow {
            row_id: "test-tenant-a@7".to_owned(),
            tenant_id: "tenant-a".to_owned(),
            event_time_ns: 1_795_029_600_000_000_001,
            device_id: "dev-1".to_owned(),
            device_hostname: "EXAMPLE-1".to_owned(),
            subscriber_ref: Some("user-1".to_owned()),
            private_ip: Some("198.18.0.1".parse().expect("ip")),
            private_port: Some(5000),
            public_ip: Some("203.0.113.7".parse().expect("ip")),
            public_port: Some(40123),
            destination_ip: Some("2001:db8::9".parse().expect("ip")),
            destination_port: None,
            protocol: TCP,
            event_type: 1,
            raw_archive_ref: None,
        };
        let answer = SearchAnswer {
            from_ns: 1_795_029_540_000_000_000,
            to_ns: 1_795_029_660_000_000_000,
            tolerance_seconds: 60,
            snapshot_micros: 1_795_029_700_000_001,
            segments_considered: 3,
            segments_read: 2,
            row_groups_read: 2,
            bytes_read: 4096,
            rows: vec![row],
            sessions: vec![SessionResult {
                tenant_id: "tenant-a".to_owned(),
                device_id: "dev-bng".to_owned(),
                device_hostname: "EXAMPLE-BNG".to_owned(),
                subscriber_ref: None,
                private_ip: Some("198.18.0.2".parse().expect("ip")),
                private_port: Some(6000),
                public_ip: Some("203.0.113.7".parse().expect("ip")),
                public_port: Some(40123),
                public_port_start: None,
                public_port_end: None,
                destination_ip: None,
                destination_port: None,
                protocol: TCP,
                query_ids: Vec::new(),
                start_ns: None,
                end_ns: Some(1_795_029_610_000_000_000),
                create_ids: Vec::new(),
                delete_ids: vec!["bng@9".to_owned()],
                raw_archive_refs: vec!["a/b.log:9".to_owned()],
            }],
            session_read_from_ns: 1_795_029_540_000_000_000 - 86_700_000_000_000,
            session_read_to_ns: 1_795_029_660_000_000_000 + 86_700_000_000_000,
            max_session_seconds: 86_400,
            session_records: 1,
            port_blocks: vec![SessionResult {
                tenant_id: "tenant-a".to_owned(),
                device_id: "dev-bng".to_owned(),
                device_hostname: "EXAMPLE-BNG".to_owned(),
                subscriber_ref: Some("user.Example01".to_owned()),
                private_ip: Some("198.18.0.3".parse().expect("ip")),
                private_port: None,
                public_ip: Some("203.0.113.7".parse().expect("ip")),
                public_port: None,
                public_port_start: Some(40_000),
                public_port_end: Some(40_999),
                destination_ip: None,
                destination_port: None,
                protocol: 0,
                query_ids: Vec::new(),
                start_ns: Some(1_795_029_000_000_000_000),
                end_ns: None,
                create_ids: vec!["bng@3".to_owned()],
                delete_ids: Vec::new(),
                raw_archive_refs: vec!["a/b.log:3".to_owned()],
            }],
            port_block_records: 1,
            complete: false,
            incomplete: vec![Incomplete::SegmentUnavailable],
            unavailable: vec![Unavailable {
                segment_id: "seg-1".to_owned(),
                relative_path: "tenant=tenant-a/x.parquet".to_owned(),
                reason: Reason::Missing,
            }],
            index_fallback: true,
            excluded_rows: 1,
            seconds: 0.25,
        };
        let v: Value = serde_json::from_str(&answer_json("r-1", &answer)).expect("json");
        assert_eq!(v["request_id"], "r-1");
        assert_eq!(v["window"]["from"], "2026-11-18T19:19:00.000000000Z");
        assert_eq!(v["window"]["to"], "2026-11-18T19:21:00.000000000Z");
        assert_eq!(v["window"]["tolerance_seconds"], 60);
        assert_eq!(v["snapshot"], "2026-11-18T19:21:40.000001000Z");
        assert_eq!(
            (
                v["segments_considered"].as_u64(),
                v["segments_read"].as_u64()
            ),
            (Some(3), Some(2))
        );
        assert_eq!(
            (v["complete"].as_bool(), v["index_fallback"].as_bool()),
            (Some(false), Some(true))
        );
        assert_eq!(v["incomplete"], json!(["segment_unavailable"]));
        assert_eq!(
            v["segments_unavailable"],
            json!([{"segment_id": "seg-1", "reason": "missing"}])
        );
        assert_eq!(v["row_count"], 1);
        let r = &v["rows"][0];
        assert_eq!(r["row_id"], "test-tenant-a@7");
        assert_eq!(r["time"], "2026-11-18T19:20:00.000000001Z");
        assert_eq!(
            (r["protocol"].as_str(), r["event_type"].as_str()),
            (Some("tcp"), Some("nat_translation"))
        );
        assert_eq!(
            (r["public_ip"].as_str(), r["public_port"].as_u64()),
            (Some("203.0.113.7"), Some(40123))
        );
        assert_eq!(r["destination_ip"], "2001:db8::9");
        assert!(r["destination_port"].is_null() && r["raw_archive_ref"].is_null());
        assert_eq!(
            v["session_window"]["from"],
            "2026-11-17T19:14:00.000000000Z"
        );
        assert_eq!(v["session_window"]["to"], "2026-11-19T19:26:00.000000000Z");
        assert_eq!(v["session_window"]["max_session_seconds"], 86_400);
        assert_eq!(v["session_count"], 1);
        let session = &v["sessions"][0];
        assert_eq!(
            (session["start"].is_null(), session["start_known"].as_bool()),
            (true, Some(false))
        );
        assert_eq!(session["end"], "2026-11-18T19:20:10.000000000Z");
        assert_eq!(session["ended"], true);
        assert_eq!(session["delete_ids"], json!(["bng@9"]));
        assert_eq!(session["event_type"], "nat_session");
        assert_eq!(session["query_ids"], json!({}));
        assert_eq!(
            (
                v["port_block_records"].as_u64(),
                v["port_block_count"].as_u64()
            ),
            (Some(1), Some(1))
        );
        let block = &v["port_blocks"][0];
        assert_eq!(block["event_type"], "nat_port_block");
        assert_eq!(
            (
                block["public_port"].is_null(),
                block["public_port_start"].as_u64(),
                block["public_port_end"].as_u64()
            ),
            (true, Some(40_000), Some(40_999))
        );
        assert_eq!(block["protocol"], "unspecified");
        assert_eq!(
            (block["ended"].as_bool(), block["end"].is_null()),
            (Some(false), true)
        );
        // The segment's path stays in the catalog.
        assert!(!v.to_string().contains("x.parquet"));
    }

    #[test]
    fn errors_have_one_shape() {
        let v: Value =
            serde_json::from_str(&error_json("r-2", "busy", "all search slots are taken"))
                .expect("json");
        assert_eq!(
            v,
            json!({"request_id": "r-2", "error": {"code": "busy", "message": "all search slots are taken"}})
        );
    }
}
