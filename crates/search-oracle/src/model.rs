//! The brute-force scan and the expected answer, from the rules of ADR 0016, ADR 0030 and ADR 0033, with code that
//! shares nothing with `search-core`'s read path. Only `search-core`'s request and answer types are used.

use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::net::IpAddr;
use std::path::{Path, PathBuf};

use common::canonical::v1::{CanonicalEvent, EventType, NatEventAction, Protocol};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use pbjson_types::Timestamp;
use search_core::{ExactLookup, Filters, ResultRow, SessionResult};
use segment_writer::schema::decode;

/// Nanoseconds per second.
pub const NS: i64 = 1_000_000_000;
/// ADR 0033: session records are read from the window widened by the maximum session length and this slack.
pub const CLOCK_SLACK_SECONDS: i64 = 300;
/// `VALIDATION_FLAG_ADMISSION_WOULD_QUARANTINE` (ADR 0010, ADR 0018): such a row is counted, never returned.
pub const ADMISSION_FLAG: i32 = 9;
/// ADR 0028: the self-test tenant, never searchable by people.
pub const SELF_TEST_TENANT: &str = "_selftest";
/// Protocol numbers, as the canonical schema has them.
pub const TCP: i32 = Protocol::Tcp as i32;
/// UDP.
pub const UDP: i32 = Protocol::Udp as i32;
/// ICMP.
pub const ICMP: i32 = Protocol::Icmp as i32;
/// ICMPv6.
pub const ICMPV6: i32 = Protocol::Icmpv6 as i32;

/// What the catalog says about a file, as far as search may use it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Class {
    /// Published, and not the self-test tenant's.
    Searchable,
    /// Catalogued with another status.
    Quarantined,
    /// Not in the catalog.
    Uncatalogued,
    /// Under `.superseded/`, never catalogued.
    Superseded,
    /// The self-test tenant's.
    SelfTest,
}

impl Class {
    /// The name in reports.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Searchable => "searchable",
            Self::Quarantined => "quarantined",
            Self::Uncatalogued => "uncatalogued",
            Self::Superseded => "superseded",
            Self::SelfTest => "self_test",
        }
    }
}

/// One catalog row, as far as the oracle needs it.
#[derive(Debug, Clone)]
pub struct Entry {
    /// `published` or `quarantined`.
    pub status: String,
    /// The segment's tenant.
    pub tenant_id: String,
    /// The segment holds late arrivals.
    pub late: bool,
}

/// The catalog by relative path.
pub type Catalog = HashMap<String, Entry>;

/// Reads the catalog from tab-separated lines `relative_path status tenant_id is_late`, as `psql -At -F'\t'` prints
/// `SELECT relative_path, status, tenant_id, is_late FROM isp_catalog.segments`.
///
/// # Errors
/// A line that does not have those four fields. The message gives the line number only.
pub fn parse_catalog(text: &str) -> Result<Catalog, String> {
    let mut out = Catalog::new();
    for (n, line) in text.lines().enumerate().filter(|(_, l)| !l.is_empty()) {
        let fields: Vec<&str> = line.split('\t').collect();
        let [path, status, tenant, late] = fields[..] else {
            return Err(format!("catalog line {} does not have four fields", n + 1));
        };
        let late = match late {
            "t" | "true" => true,
            "f" | "false" => false,
            _ => return Err(format!("catalog line {}: is_late is not t or f", n + 1)),
        };
        out.insert(
            path.to_owned(),
            Entry {
                status: status.to_owned(),
                tenant_id: tenant.to_owned(),
                late,
            },
        );
    }
    Ok(out)
}

/// One stored row, with what the oracle needs precomputed.
#[derive(Debug)]
pub struct Stored {
    /// The row as stored, unless the scan dropped its raw line and other extensions (see [`scan`]).
    pub event: CanonicalEvent,
    /// Whether search may use its file.
    pub class: Class,
    /// Its segment holds late arrivals.
    pub late: bool,
    /// The public address as the writer stores it.
    pub public: Option<IpAddr>,
    /// The event time.
    pub time_ns: i64,
    /// Flagged by the monitor-mode admission check.
    pub flagged: bool,
    /// A hash of the raw line, for finding repeated identical lines without keeping them.
    pub raw_hash: u64,
}

/// Every row of every Parquet file under a data root.
#[derive(Debug, Default)]
pub struct Scan {
    /// The rows.
    pub stored: Vec<Stored>,
    /// Files read, by class.
    pub files: BTreeMap<Class, u64>,
    /// Files search may not use that could not be read (a crash's partial work), by class. Search cannot return
    /// them either.
    pub unreadable: BTreeMap<Class, u64>,
}

/// Reads every `*.parquet` file under `root` whole, and every `*.parquet.tmp` a crashed writer's restart moved under
/// `.superseded/`, with Arrow's plain reader: no catalog pruning, no page index, no
/// row selection. Whether search may use a file is decided from `catalog` alone. With `keep_all` false the raw lines
/// are dropped once hashed, and the extensions other than the ICMP query ids (the only ones an answer uses), which
/// roughly halves the memory a large sample needs.
///
/// # Errors
/// A searchable file that cannot be read, or a row without an event time. The message names the file's path.
pub fn scan(root: &Path, catalog: &Catalog, keep_all: bool) -> Result<Scan, String> {
    let mut files = Vec::new();
    walk(root, false, &mut files)?;
    files.sort();
    let mut out = Scan::default();
    for path in files {
        let relative = path
            .strip_prefix(root)
            .map_err(|_| "a file outside the root".to_owned())?
            .to_string_lossy()
            .into_owned();
        let (class, late) = if relative.starts_with(".superseded/") {
            (Class::Superseded, false)
        } else {
            match catalog.get(&relative) {
                None => (Class::Uncatalogued, false),
                Some(e) if e.status != "published" => (Class::Quarantined, e.late),
                Some(e) if e.tenant_id == SELF_TEST_TENANT => (Class::SelfTest, e.late),
                Some(e) => (Class::Searchable, e.late),
            }
        };
        let events = match read_file(&path) {
            Ok(events) => events,
            Err(_) if class != Class::Searchable => {
                *out.unreadable.entry(class).or_default() += 1;
                continue;
            }
            Err(why) => return Err(format!("{relative}: {why}")),
        };
        *out.files.entry(class).or_default() += 1;
        for mut event in events {
            let time_ns = nanos(event.event_time_utc.as_ref())
                .ok_or_else(|| format!("{relative}: a row without an event time"))?;
            let mut hasher = DefaultHasher::new();
            event.raw_message.hash(&mut hasher);
            let raw_hash = hasher.finish();
            if !keep_all {
                event.raw_message = String::new();
                event.extensions.retain(|k, _| is_query_id(k));
            }
            out.stored.push(Stored {
                public: event.public_ip.parse::<IpAddr>().ok().map(canonical),
                flagged: event.validation_flags.contains(&ADMISSION_FLAG),
                event,
                class,
                late,
                time_ns,
                raw_hash,
            });
        }
    }
    Ok(out)
}

fn read_file(path: &Path) -> Result<Vec<CanonicalEvent>, String> {
    let file = fs::File::open(path).map_err(|e| e.kind().to_string())?;
    let reader = ParquetRecordBatchReaderBuilder::try_new(file)
        .and_then(ParquetRecordBatchReaderBuilder::build)
        .map_err(|e| e.to_string())?;
    let mut events = Vec::new();
    for batch in reader {
        let batch = batch.map_err(|e| e.to_string())?;
        events.extend(decode(&batch).map_err(|e| e.to_string())?);
    }
    Ok(events)
}

fn walk(dir: &Path, superseded: bool, out: &mut Vec<PathBuf>) -> Result<(), String> {
    let entries = fs::read_dir(dir).map_err(|e| format!("reading a directory: {}", e.kind()))?;
    for entry in entries {
        let path = entry
            .map_err(|e| format!("reading a directory: {}", e.kind()))?
            .path();
        let name = path
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_default();
        if path.is_dir() {
            walk(&path, superseded || name == ".superseded", out)?;
        } else if name.ends_with(".parquet") || (superseded && name.ends_with(".parquet.tmp")) {
            out.push(path);
        }
    }
    Ok(())
}

/// An address as the writer stores it: an IPv4-mapped IPv6 address is its IPv4 address.
#[must_use]
pub fn canonical(ip: IpAddr) -> IpAddr {
    ip.to_canonical()
}

/// A timestamp in nanoseconds.
#[must_use]
pub fn nanos(t: Option<&Timestamp>) -> Option<i64> {
    t.map(|t| t.seconds * NS + i64::from(t.nanos))
}

/// A port as an answer gives it.
#[must_use]
pub fn port_of(p: Option<u32>) -> Option<u16> {
    p.and_then(|p| u16::try_from(p).ok())
}

/// The stored rows, indexed by public address (an exact-equality grouping; every row of an address is still tested).
#[derive(Debug)]
pub struct Index<'a> {
    /// Rows by canonical public address.
    pub by_ip: HashMap<IpAddr, Vec<&'a Stored>>,
    /// Rows by event id.
    pub by_id: HashMap<&'a str, &'a Stored>,
}

impl<'a> Index<'a> {
    /// Indexes `stored`.
    #[must_use]
    pub fn new(stored: &'a [Stored]) -> Self {
        let mut by_ip: HashMap<IpAddr, Vec<&Stored>> = HashMap::new();
        let mut by_id = HashMap::new();
        for s in stored {
            if let Some(ip) = s.public {
                by_ip.entry(ip).or_default().push(s);
            }
            by_id.insert(s.event.event_id.as_str(), s);
        }
        Self { by_ip, by_id }
    }
}

/// The answer a lookup must give.
#[derive(Debug, Default)]
pub struct Expected {
    /// Rows, by time and row id.
    pub rows: Vec<ResultRow>,
    /// Sessions, by their `CREATE` and `DELETE` ids.
    pub sessions: Vec<SessionResult>,
    /// Port blocks, the same way.
    pub port_blocks: Vec<SessionResult>,
    /// Flagged rows and records that met the lookup: counted, never returned.
    pub excluded: u64,
    /// Rows and records that met the lookup in files search must not use, by class.
    pub left_out: BTreeMap<Class, u64>,
    /// Returned rows from segments of late arrivals.
    pub late_rows: u64,
}

impl Expected {
    /// Whether the answer holds the row or record `id` (in a row, a session or a port block).
    #[must_use]
    pub fn holds(&self, id: &str) -> bool {
        self.rows.iter().any(|r| r.row_id == id)
            || self
                .sessions
                .iter()
                .chain(&self.port_blocks)
                .any(|s| s.create_ids.iter().chain(&s.delete_ids).any(|i| i == id))
    }
}

fn ports_hold(port: Option<u32>, asked: Option<(u16, u16)>) -> bool {
    asked.is_none_or(|(lo, hi)| port.is_some_and(|p| u32::from(lo) <= p && p <= u32::from(hi)))
}

/// A port block holds a port of `asked` when the ranges overlap; a missing bound is unbounded.
fn block_holds(e: &CanonicalEvent, (lo, hi): (u16, u16)) -> bool {
    e.public_port_start.is_none_or(|s| s <= u32::from(hi))
        && e.public_port_end.is_none_or(|end| end >= u32::from(lo))
}

fn ip_of(text: &str) -> Option<IpAddr> {
    text.parse().ok()
}

fn text_of(s: &str) -> Option<String> {
    (!s.is_empty()).then(|| s.to_owned())
}

/// The values the filters look at.
struct Seen<'a> {
    destination_ip: Option<IpAddr>,
    destination_port: Option<u16>,
    subscriber_ref: Option<&'a str>,
    private_ip: Option<IpAddr>,
    private_port: Option<u16>,
    device_id: &'a str,
}

/// A filter on a field the record does not log never matches it.
fn passes(f: &Filters, v: &Seen<'_>) -> bool {
    let ip = |want: Option<IpAddr>, got: Option<IpAddr>| {
        want.is_none_or(|w| got.is_some_and(|g| canonical(g) == canonical(w)))
    };
    let port = |want: Option<u16>, got: Option<u16>| want.is_none_or(|w| got == Some(w));
    ip(f.destination_ip, v.destination_ip)
        && port(f.destination_port, v.destination_port)
        && ip(f.private_ip, v.private_ip)
        && port(f.private_port, v.private_port)
        && f.subscriber_ref
            .as_deref()
            .is_none_or(|w| v.subscriber_ref == Some(w))
        && f.device_id.as_deref().is_none_or(|w| v.device_id == w)
}

/// A stored row as an answer gives it.
#[must_use]
pub fn row_of(s: &Stored) -> ResultRow {
    let e = &s.event;
    ResultRow {
        row_id: e.event_id.clone(),
        tenant_id: e.tenant_id.clone(),
        event_time_ns: s.time_ns,
        device_id: e.device_id.clone(),
        device_hostname: e.device_hostname.clone(),
        subscriber_ref: text_of(&e.subscriber_ref),
        private_ip: ip_of(&e.private_ip),
        private_port: port_of(e.private_port),
        public_ip: ip_of(&e.public_ip),
        public_port: port_of(e.public_port),
        destination_ip: ip_of(&e.destination_ip),
        destination_port: port_of(e.destination_port),
        protocol: e.protocol,
        event_type: e.event_type,
        raw_archive_ref: text_of(&e.raw_archive_ref),
    }
}

fn row_seen(r: &ResultRow) -> Seen<'_> {
    Seen {
        destination_ip: r.destination_ip,
        destination_port: r.destination_port,
        subscriber_ref: r.subscriber_ref.as_deref(),
        private_ip: r.private_ip,
        private_port: r.private_port,
        device_id: &r.device_id,
    }
}

fn session_seen(s: &SessionResult) -> Seen<'_> {
    Seen {
        destination_ip: s.destination_ip,
        destination_port: s.destination_port,
        subscriber_ref: s.subscriber_ref.as_deref(),
        private_ip: s.private_ip,
        private_port: s.private_port,
        device_id: &s.device_id,
    }
}

fn is_query_id(key: &str) -> bool {
    key.ends_with(".icmp_inside_id") || key.ends_with(".icmp_outside_id")
}

/// What two records must share to pair (ADR 0033 decision 3): every identifying field and the ICMP query ids.
fn pairing_key(e: &CanonicalEvent) -> String {
    let mut query: Vec<String> = e
        .extensions
        .iter()
        .filter(|(k, _)| is_query_id(k))
        .map(|(k, v)| format!("{k}={v}"))
        .collect();
    query.sort();
    format!(
        "{}|{}|{}|{}|{}|{:?}|{}|{:?}|{}|{:?}|{}|{:?}|{:?}|{:?}|{}|{:?}|{}",
        e.event_type,
        e.tenant_id,
        e.device_id,
        e.vrf,
        e.protocol,
        e.protocol_number,
        e.source_ip,
        e.source_port,
        e.private_ip,
        e.private_port,
        e.public_ip,
        e.public_port,
        e.public_port_start,
        e.public_port_end,
        e.destination_ip,
        e.destination_port,
        query.join(",")
    )
}

fn query_ids(e: &CanonicalEvent) -> Vec<(String, String)> {
    let mut ids: Vec<(String, String)> = e
        .extensions
        .iter()
        .filter(|(k, _)| is_query_id(k))
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    ids.sort();
    ids
}

/// One interval: start, end (unknown is `None`), `CREATE` ids, `DELETE` ids.
type Interval = (Option<i64>, Option<i64>, Vec<String>, Vec<String>);

/// Pairs session or port-block records by the rules of ADR 0033 decision 3, written independently of
/// `search_core::sessions`: exact duplicates (same key, action and time) are one point; each `DELETE`, in time order,
/// takes the latest unpaired `CREATE` at or before it; a `DELETE` with none has an unknown start, a `CREATE` never
/// paired has no end; a record with no session time has neither.
fn intervals(records: &[&CanonicalEvent]) -> Vec<Interval> {
    let mut groups: BTreeMap<String, Vec<&CanonicalEvent>> = BTreeMap::new();
    for e in records {
        groups.entry(pairing_key(e)).or_default().push(e);
    }
    let mut out = Vec::new();
    for list in groups.values() {
        // (time, is_delete) -> ids
        let mut points: BTreeMap<(i64, bool), Vec<String>> = BTreeMap::new();
        for e in list {
            let delete = e.nat_event_action == NatEventAction::Delete as i32;
            let time = if delete {
                e.session_end_utc.as_ref()
            } else {
                e.session_start_utc.as_ref()
            };
            match nanos(time) {
                Some(t) => points
                    .entry((t, delete))
                    .or_default()
                    .push(e.event_id.clone()),
                None if delete => out.push((None, None, Vec::new(), vec![e.event_id.clone()])),
                None => out.push((None, None, vec![e.event_id.clone()], Vec::new())),
            }
        }
        let mut creates: Vec<(i64, Vec<String>, bool)> = Vec::new();
        let mut deletes: Vec<(i64, Vec<String>)> = Vec::new();
        for ((time, delete), mut ids) in points {
            ids.sort();
            if delete {
                deletes.push((time, ids));
            } else {
                creates.push((time, ids, false));
            }
        }
        for (end, delete_ids) in deletes {
            let latest = creates
                .iter_mut()
                .filter(|(start, _, used)| !used && *start <= end)
                .max_by_key(|(start, _, _)| *start);
            match latest {
                Some((start, create_ids, used)) => {
                    *used = true;
                    out.push((Some(*start), Some(end), create_ids.clone(), delete_ids));
                }
                None => out.push((None, Some(end), Vec::new(), delete_ids)),
            }
        }
        for (start, create_ids, used) in creates {
            if !used {
                out.push((Some(start), None, create_ids, Vec::new()));
            }
        }
    }
    out
}

/// An interval as an answer shows it: the fields of its first record (the first `CREATE`, else the first `DELETE`),
/// the first subscriber any of its records logs, and every archive reference.
fn session_of(
    (start_ns, end_ns, create_ids, delete_ids): Interval,
    by_id: &HashMap<&str, &CanonicalEvent>,
) -> Option<SessionResult> {
    let records: Vec<&CanonicalEvent> = create_ids
        .iter()
        .chain(&delete_ids)
        .filter_map(|id| by_id.get(id.as_str()).copied())
        .collect();
    let first = *records.first()?;
    Some(SessionResult {
        tenant_id: first.tenant_id.clone(),
        device_id: first.device_id.clone(),
        device_hostname: first.device_hostname.clone(),
        subscriber_ref: records
            .iter()
            .find(|e| !e.subscriber_ref.is_empty())
            .map(|e| e.subscriber_ref.clone()),
        private_ip: ip_of(&first.private_ip),
        private_port: port_of(first.private_port),
        public_ip: ip_of(&first.public_ip),
        public_port: port_of(first.public_port),
        public_port_start: port_of(first.public_port_start),
        public_port_end: port_of(first.public_port_end),
        destination_ip: ip_of(&first.destination_ip),
        destination_port: port_of(first.destination_port),
        protocol: first.protocol,
        query_ids: query_ids(first),
        start_ns,
        end_ns,
        create_ids,
        delete_ids,
        raw_archive_refs: records
            .iter()
            .filter(|e| !e.raw_archive_ref.is_empty())
            .map(|e| e.raw_archive_ref.clone())
            .collect(),
    })
}

/// Sorts sessions or port blocks the way the oracle compares them.
pub fn sort_sessions(list: &mut [SessionResult]) {
    list.sort_by(|a, b| (&a.create_ids, &a.delete_ids).cmp(&(&b.create_ids, &b.delete_ids)));
}

/// The answer a lookup must give, from the scan: translation rows in the window; session and port-block records read
/// from the window widened by the maximum session length and the clock slack, paired, and kept when active at some
/// instant of the window; the filters; a flagged row counted, never returned. No lookup may name the self-test tenant
/// (search refuses it), so its rows are counted as left out when everything but the tenant matches.
#[must_use]
pub fn expect(
    index: &Index<'_>,
    q: &ExactLookup,
    tolerance: u32,
    max_session_seconds: u32,
) -> Expected {
    let span = i64::from(tolerance) * NS;
    let (from, to) = (q.time_ns - span, q.time_ns + span);
    let reach = (i64::from(max_session_seconds) + CLOCK_SLACK_SECONDS) * NS;
    let (session_from, session_to) = (from - reach, to + reach);
    let with_blocks = q.protocol == TCP || q.protocol == UDP;
    let asked = q.public_ports.unwrap_or((0, u16::MAX));
    let mut out = Expected::default();
    let (mut sessions, mut blocks) = (Vec::new(), Vec::new());
    let Some(candidates) = index.by_ip.get(&canonical(q.public_ip)) else {
        return out;
    };
    for s in candidates {
        let e = &s.event;
        if !q.tenants.contains(&e.tenant_id) && s.class != Class::SelfTest {
            continue;
        }
        let kind = EventType::try_from(e.event_type).unwrap_or(EventType::Unspecified);
        let met = match kind {
            EventType::NatTranslation => {
                e.protocol == q.protocol
                    && ports_hold(e.public_port, q.public_ports)
                    && (from..=to).contains(&s.time_ns)
                    && passes(&q.filters, &row_seen(&row_of(s)))
            }
            EventType::NatSession => {
                e.protocol == q.protocol
                    && ports_hold(e.public_port, q.public_ports)
                    && (session_from..=session_to).contains(&s.time_ns)
            }
            EventType::NatPortBlock => {
                with_blocks
                    && (e.protocol == q.protocol || e.protocol == Protocol::Unspecified as i32)
                    && block_holds(e, asked)
                    && (session_from..=session_to).contains(&s.time_ns)
            }
            _ => false,
        };
        if !met {
            continue;
        }
        if s.class != Class::Searchable {
            *out.left_out.entry(s.class).or_default() += 1;
            continue;
        }
        if s.flagged {
            out.excluded += 1;
            continue;
        }
        match kind {
            EventType::NatTranslation => {
                out.late_rows += u64::from(s.late);
                out.rows.push(row_of(s));
            }
            EventType::NatSession => sessions.push(e),
            _ => blocks.push(e),
        }
    }
    let active = |(start, end, _, _): &Interval| {
        start.is_none_or(|s| s <= to) && end.is_none_or(|e| e >= from)
    };
    for (records, target) in [
        (sessions, &mut out.sessions),
        (blocks, &mut out.port_blocks),
    ] {
        let by_id: HashMap<&str, &CanonicalEvent> =
            records.iter().map(|e| (e.event_id.as_str(), *e)).collect();
        for interval in intervals(&records).into_iter().filter(active) {
            if let Some(found) = session_of(interval, &by_id)
                && passes(&q.filters, &session_seen(&found))
            {
                target.push(found);
            }
        }
        sort_sessions(target);
    }
    out.rows
        .sort_by(|a, b| (a.event_time_ns, &a.row_id).cmp(&(b.event_time_ns, &b.row_id)));
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_catalog_lines_are_read_and_a_bad_line_is_refused_by_number() {
        let c = parse_catalog(
            "a/b.parquet\tpublished\ttenant-a\tf\nc.parquet\tquarantined\ttenant-b\tt\n",
        )
        .expect("catalog");
        assert_eq!(c.len(), 2);
        assert!(c["c.parquet"].late && c["c.parquet"].status == "quarantined");
        assert_eq!(
            parse_catalog("a\tb\n").expect_err("short"),
            "catalog line 1 does not have four fields"
        );
        assert!(parse_catalog("a\tb\tc\tyes").is_err());
    }
}
