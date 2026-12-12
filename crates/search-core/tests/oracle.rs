//! Oracle tests (Phase 2 part 2.3c, ADR 0030): every exact lookup must equal what a brute-force scan of the same
//! stored data finds. Run with `make test-integration`.
//!
//! - **The scan** reads every Parquet file under the data root whole, with Arrow's plain reader: no catalog pruning,
//!   no page index, no row selection. Whether search may use a file is decided here from the catalog table itself
//!   (published, and not the self-test tenant). Quarantined, uncatalogued and superseded files and the self-test
//!   tenant's are scanned too, so the tests show that they held matching rows that search left out.
//! - **The expected answer** is computed here from the rules in ADR 0016, ADR 0030 and ADR 0033, with code that shares
//!   nothing with `search-core`'s read path: translation rows in the window; session and port-block records read
//!   from the window widened by the maximum session length and the 5-minute clock slack, paired, and kept when active
//!   at some instant of the window; the filters; a row flagged by the monitor-mode admission check counted, never
//!   returned. Addresses are compared as the writer stores them, so an IPv4-mapped IPv6 address is its IPv4 address.
//! - **Two datasets:** the golden fixtures, and a generated one (seeded; `ISP_ORACLE_SEED` replays another seed):
//!   two tenants and two writers each, translations, sessions and port blocks on IPv4 and IPv6, small row groups and
//!   pages, late arrivals, repeated identical lines, flagged rows, sessions written when they close or as they
//!   happen, lost halves, exact duplicates, records without a session time, and a key used again later.

mod support;

use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::net::IpAddr;
use std::path::{Path, PathBuf};

use common::canonical::v1::{
    CanonicalEvent, EventType, IngestRef, IpFamily, NatEventAction, Protocol, SubscriberRefSource,
};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use pbjson_types::Timestamp;
use postgres::Client;
use search_core::{
    CacheLimits, DEFAULT_MAX_FOOTER_BYTES, DataRoot, ExactLookup, Filters, PruneError, ResultRow,
    SearchAnswer, SearchError, SearchLimits, Searcher, SessionResult,
};
use segment_writer::schema::decode;
use support::TestDb;

const NS: i64 = 1_000_000_000;
/// 2026-11-18T19:20:00Z, on a 5-minute boundary.
const T0: i64 = 1_795_029_600;
/// ADR 0033: session records are read from the window widened by the maximum session length and this slack.
const CLOCK_SLACK_SECONDS: i64 = 300;
/// `VALIDATION_FLAG_ADMISSION_WOULD_QUARANTINE` (ADR 0010, ADR 0018).
const ADMISSION_FLAG: i32 = 9;
/// The writer settings of the generated dataset: several row groups per segment and several pages per row group.
const ROW_GROUP_ROWS: usize = 300;
const PAGE_ROWS: usize = 128;
/// The default seed; `ISP_ORACLE_SEED` replays another.
const SEED: u64 = 20_261_212;

const TCP: i32 = Protocol::Tcp as i32;
const UDP: i32 = Protocol::Udp as i32;
const ICMP: i32 = Protocol::Icmp as i32;
const ICMPV6: i32 = Protocol::Icmpv6 as i32;

// ------------------------------------------------------------------------------------------------------------------
// The brute-force scan.

/// What the catalog says about a file, as far as search may use it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
enum Class {
    Searchable,
    Quarantined,
    Uncatalogued,
    Superseded,
    SelfTest,
}

/// One stored row, with what the oracle needs precomputed.
struct Stored {
    event: CanonicalEvent,
    class: Class,
    late: bool,
    /// The public address as the writer stores it.
    public: Option<IpAddr>,
    time_ns: i64,
    flagged: bool,
}

/// Every row of every Parquet file under the data root, read whole.
fn scan(db: &TestDb) -> Vec<Stored> {
    let mut catalog: HashMap<String, (String, String, bool)> = HashMap::new();
    for row in db
        .admin()
        .query(
            "SELECT relative_path, status, tenant_id, is_late FROM isp_catalog.segments",
            &[],
        )
        .expect("catalog")
    {
        catalog.insert(row.get(0), (row.get(1), row.get(2), row.get(3)));
    }
    let root = db.root();
    let mut files = Vec::new();
    walk(&root, &mut files);
    let mut out = Vec::new();
    for path in files {
        let relative = path
            .strip_prefix(&root)
            .expect("under the root")
            .to_string_lossy()
            .into_owned();
        let (class, late) = if relative.starts_with(".superseded/") {
            (Class::Superseded, false)
        } else {
            match catalog.get(&relative) {
                None => (Class::Uncatalogued, false),
                Some((status, _, late)) if status != "published" => (Class::Quarantined, *late),
                Some((_, tenant, late)) if tenant == "_selftest" => (Class::SelfTest, *late),
                Some((_, _, late)) => (Class::Searchable, *late),
            }
        };
        let file = fs::File::open(&path).expect("open");
        let reader = ParquetRecordBatchReaderBuilder::try_new(file)
            .expect("parquet")
            .build()
            .expect("reader");
        for batch in reader {
            for event in decode(&batch.expect("batch")).expect("decode") {
                let public = event.public_ip.parse::<IpAddr>().ok().map(canonical);
                let time_ns = nanos(event.event_time_utc.as_ref());
                let flagged = event.validation_flags.contains(&ADMISSION_FLAG);
                out.push(Stored {
                    event,
                    class,
                    late,
                    public,
                    time_ns,
                    flagged,
                });
            }
        }
    }
    out
}

fn walk(dir: &Path, out: &mut Vec<PathBuf>) {
    for entry in fs::read_dir(dir).expect("read dir") {
        let path = entry.expect("entry").path();
        if path.is_dir() {
            walk(&path, out);
        } else if path.extension().is_some_and(|x| x == "parquet") {
            out.push(path);
        }
    }
}

/// An address as the writer stores it: an IPv4-mapped IPv6 address is its IPv4 address.
fn canonical(ip: IpAddr) -> IpAddr {
    ip.to_canonical()
}

fn nanos(t: Option<&Timestamp>) -> i64 {
    let t = t.expect("time");
    t.seconds * NS + i64::from(t.nanos)
}

/// The stored rows, indexed by public address (an exact-equality grouping; every row of an address is still tested).
struct Index<'a> {
    by_ip: HashMap<IpAddr, Vec<&'a Stored>>,
    by_id: HashMap<&'a str, &'a Stored>,
}

impl<'a> Index<'a> {
    fn new(stored: &'a [Stored]) -> Self {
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

// ------------------------------------------------------------------------------------------------------------------
// The expected answer.

#[derive(Debug, Default)]
struct Expected {
    rows: Vec<ResultRow>,
    sessions: Vec<SessionResult>,
    port_blocks: Vec<SessionResult>,
    excluded: u64,
    /// Rows and records that met the lookup in files search must not use, by class.
    left_out: BTreeMap<Class, u64>,
    late_rows: u64,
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

fn port_of(p: Option<u32>) -> Option<u16> {
    p.and_then(|p| u16::try_from(p).ok())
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

fn row_of(e: &CanonicalEvent) -> ResultRow {
    ResultRow {
        row_id: e.event_id.clone(),
        tenant_id: e.tenant_id.clone(),
        event_time_ns: nanos(e.event_time_utc.as_ref()),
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

/// What two records must share to pair (ADR 0033 decision 3): every identifying field and the ICMP query ids.
fn pairing_key(e: &CanonicalEvent) -> String {
    let mut query: Vec<String> = e
        .extensions
        .iter()
        .filter(|(k, _)| k.ends_with(".icmp_inside_id") || k.ends_with(".icmp_outside_id"))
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
        .filter(|(k, _)| k.ends_with(".icmp_inside_id") || k.ends_with(".icmp_outside_id"))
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
            match time {
                Some(t) => points
                    .entry((nanos(Some(t)), delete))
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
) -> SessionResult {
    let records: Vec<&CanonicalEvent> = create_ids
        .iter()
        .chain(&delete_ids)
        .map(|id| by_id[id.as_str()])
        .collect();
    let first = records[0];
    SessionResult {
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
    }
}

/// The answer a lookup must give, from the scan.
fn expect(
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
        // No lookup may name the self-test tenant (it is refused), so its rows are met when everything but the
        // tenant matches: they show that matching rows were there and search left them out.
        if !q.tenants.contains(&e.tenant_id) && s.class != Class::SelfTest {
            continue;
        }
        let kind = EventType::try_from(e.event_type).unwrap_or(EventType::Unspecified);
        let met = match kind {
            EventType::NatTranslation => {
                e.protocol == q.protocol
                    && ports_hold(e.public_port, q.public_ports)
                    && (from..=to).contains(&s.time_ns)
                    && passes(&q.filters, &row_seen(&row_of(e)))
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
                out.rows.push(row_of(e));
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
            let found = session_of(interval, &by_id);
            if passes(&q.filters, &session_seen(&found)) {
                target.push(found);
            }
        }
        target.sort_by(|a, b| (&a.create_ids, &a.delete_ids).cmp(&(&b.create_ids, &b.delete_ids)));
    }
    out.rows
        .sort_by(|a, b| (a.event_time_ns, &a.row_id).cmp(&(b.event_time_ns, &b.row_id)));
    out
}

// ------------------------------------------------------------------------------------------------------------------
// Checking one lookup.

#[derive(Debug, Default)]
struct Tally {
    lookups: u64,
    rows: u64,
    sessions: u64,
    port_blocks: u64,
    excluded: u64,
    late_rows: u64,
    left_out: BTreeMap<Class, u64>,
    unknown_starts: u64,
    open_ends: u64,
    duplicates_merged: u64,
    untimed: u64,
    empty_answers: u64,
}

fn sorted(mut list: Vec<SessionResult>) -> Vec<SessionResult> {
    list.sort_by(|a, b| (&a.create_ids, &a.delete_ids).cmp(&(&b.create_ids, &b.delete_ids)));
    list
}

/// Says which ids differ, so a failure is readable without printing whole answers.
fn differ<T: std::fmt::Debug>(
    what: &str,
    got: &[T],
    want: &[T],
    id: impl Fn(&T) -> String,
) -> String {
    let got_ids: Vec<String> = got.iter().map(&id).collect();
    let want_ids: Vec<String> = want.iter().map(&id).collect();
    let missing: Vec<&String> = want_ids
        .iter()
        .filter(|i| !got_ids.contains(i))
        .take(5)
        .collect();
    let extra: Vec<&String> = got_ids
        .iter()
        .filter(|i| !want_ids.contains(i))
        .take(5)
        .collect();
    let changed: Vec<String> = got
        .iter()
        .zip(want)
        .filter(|(g, w)| format!("{g:?}") != format!("{w:?}"))
        .take(1)
        .map(|(g, w)| format!("got {g:?}\nwant {w:?}"))
        .collect();
    format!(
        "{what}: {} given, {} expected; missing {missing:?}; extra {extra:?}; {}",
        got.len(),
        want.len(),
        changed.join("")
    )
}

struct Run<'a> {
    seed: u64,
    index: &'a Index<'a>,
    tally: Tally,
}

impl Run<'_> {
    /// Runs one lookup and checks it against the oracle: the exact window, a complete answer, the same rows, sessions
    /// and port blocks, and the same count of flagged rows left out.
    fn check(
        &mut self,
        search: &Searcher,
        limits: &SearchLimits,
        reader: &mut Client,
        q: &ExactLookup,
        what: &str,
    ) -> SearchAnswer {
        let seed = self.seed;
        let answer = search
            .exact(reader, q)
            .unwrap_or_else(|e| panic!("seed {seed}, {what}: {e} for {q:?}"));
        let tolerance = q
            .tolerance_seconds
            .unwrap_or(limits.default_tolerance_seconds);
        let want = expect(self.index, q, tolerance, limits.max_session_seconds);
        let span = i64::from(tolerance) * NS;
        assert_eq!(
            (answer.from_ns, answer.to_ns, answer.tolerance_seconds),
            (q.time_ns - span, q.time_ns + span, tolerance),
            "seed {seed}, {what}: the window is exactly the time ± the tolerance, never widened ({q:?})"
        );
        let reach = (i64::from(limits.max_session_seconds) + CLOCK_SLACK_SECONDS) * NS;
        assert_eq!(
            (answer.session_read_from_ns, answer.session_read_to_ns),
            (answer.from_ns - reach, answer.to_ns + reach),
            "seed {seed}, {what}: the session read window"
        );
        assert!(
            answer.complete && answer.incomplete.is_empty() && answer.unavailable.is_empty(),
            "seed {seed}, {what}: incomplete {:?}, unavailable {:?}",
            answer.incomplete,
            answer.unavailable
        );
        let id = |r: &ResultRow| r.row_id.clone();
        let sid = |s: &SessionResult| format!("{:?}/{:?}", s.create_ids, s.delete_ids);
        assert!(
            answer.rows == want.rows,
            "seed {seed}, {what} {q:?}\n{}",
            differ("rows", &answer.rows, &want.rows, id)
        );
        let (sessions, blocks) = (
            sorted(answer.sessions.clone()),
            sorted(answer.port_blocks.clone()),
        );
        assert!(
            sessions == want.sessions,
            "seed {seed}, {what} {q:?}\n{}",
            differ("sessions", &sessions, &want.sessions, sid)
        );
        assert!(
            blocks == want.port_blocks,
            "seed {seed}, {what} {q:?}\n{}",
            differ("port blocks", &blocks, &want.port_blocks, sid)
        );
        assert_eq!(
            answer.excluded_rows, want.excluded,
            "seed {seed}, {what}: flagged rows left out ({q:?})"
        );
        let t = &mut self.tally;
        t.lookups += 1;
        t.rows += want.rows.len() as u64;
        t.sessions += want.sessions.len() as u64;
        t.port_blocks += want.port_blocks.len() as u64;
        t.excluded += want.excluded;
        t.late_rows += want.late_rows;
        for (class, n) in &want.left_out {
            *t.left_out.entry(*class).or_default() += n;
        }
        for s in want.sessions.iter().chain(&want.port_blocks) {
            t.unknown_starts += u64::from(s.start_ns.is_none() && s.end_ns.is_some());
            t.open_ends += u64::from(s.start_ns.is_some() && s.end_ns.is_none());
            t.untimed += u64::from(s.start_ns.is_none() && s.end_ns.is_none());
            t.duplicates_merged += u64::from(s.create_ids.len() > 1 || s.delete_ids.len() > 1);
        }
        t.empty_answers += u64::from(
            want.rows.is_empty() && want.sessions.is_empty() && want.port_blocks.is_empty(),
        );
        answer
    }
}

fn lookup(
    tenants: &[&str],
    ip: IpAddr,
    ports: Option<(u16, u16)>,
    protocol: i32,
    time_ns: i64,
    tolerance: Option<u32>,
    filters: Filters,
) -> ExactLookup {
    ExactLookup {
        tenants: tenants.iter().map(|t| (*t).to_owned()).collect(),
        public_ip: ip,
        public_ports: ports,
        protocol,
        time_ns,
        tolerance_seconds: tolerance,
        max_rows: None,
        filters,
    }
}

fn searcher(db: &TestDb, limits: SearchLimits) -> Searcher {
    Searcher::new(
        DataRoot::open(&db.root(), DEFAULT_MAX_FOOTER_BYTES).expect("data root"),
        CacheLimits::default(),
        limits,
    )
    .expect("searcher")
}

// ------------------------------------------------------------------------------------------------------------------
// The generated dataset.

/// SplitMix64: small, deterministic, and enough to spread fictional values.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }

    fn int(&mut self, n: i64) -> i64 {
        i64::try_from(self.below(u64::try_from(n).expect("positive"))).expect("fits")
    }

    fn chance(&mut self, percent: u64) -> bool {
        self.below(100) < percent
    }

    fn pick<T: Copy>(&mut self, items: &[T]) -> T {
        items[usize::try_from(self.below(items.len() as u64)).expect("index")]
    }
}

fn fixtures_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures")
}

fn fixture_events(file: &Path) -> Vec<CanonicalEvent> {
    let text = fs::read_to_string(file).expect("fixture");
    let v: serde_json::Value = serde_json::from_str(&text).expect("json");
    v["events"]
        .as_array()
        .map(|list| {
            list.iter()
                .map(|e| serde_json::from_value(e.clone()).expect("event"))
                .collect()
        })
        .unwrap_or_default()
}

fn template(file: &str, index: usize) -> CanonicalEvent {
    let mut e = fixture_events(&fixtures_dir().join(file)).swap_remove(index);
    e.validation_flags.retain(|f| *f < 5);
    e
}

fn at(ns: i64) -> Option<Timestamp> {
    Some(Timestamp {
        seconds: ns.div_euclid(NS),
        nanos: i32::try_from(ns.rem_euclid(NS)).expect("nanos"),
    })
}

struct Templates {
    tcp: CanonicalEvent,
    udp: CanonicalEvent,
    icmp: CanonicalEvent,
    session_tcp: CanonicalEvent,
    session_udp: CanonicalEvent,
    session_icmp: CanonicalEvent,
}

impl Templates {
    fn load() -> Self {
        Self {
            tcp: template("mikrotik/tcp-flags-syn.expected.json", 0),
            udp: template("mikrotik/udp-snat-basic.expected.json", 0),
            icmp: template("mikrotik/icmp.expected.json", 0),
            session_tcp: template("bng/session-pairs.expected.json", 0),
            session_udp: template("bng/session-pairs.expected.json", 3),
            session_icmp: template("bng/session-pairs.expected.json", 4),
        }
    }
}

/// Fictional addresses (documentation and shared ranges only).
fn translation_public(g: &mut Rng, v6: bool) -> String {
    if v6 {
        format!("2001:db8:100::{}", 1 + g.below(3))
    } else {
        format!("203.0.113.{}", 1 + g.below(6))
    }
}

fn session_public(g: &mut Rng, v6: bool) -> String {
    if v6 {
        format!("2001:db8:200::{}", 1 + g.below(2))
    } else {
        format!("203.0.113.{}", 101 + g.below(4))
    }
}

fn block_public(g: &mut Rng, v6: bool) -> String {
    if v6 {
        "2001:db8::140".to_owned()
    } else {
        format!("203.0.113.{}", 140 + g.below(2))
    }
}

fn private_of(subscriber: u64, v6: bool) -> String {
    if v6 {
        format!("fd00::{:x}", 0x100 + subscriber)
    } else {
        format!("100.64.{}.{}", subscriber / 200, subscriber % 200 + 1)
    }
}

fn destination_of(g: &mut Rng, v6: bool) -> String {
    if v6 {
        format!("2001:db8:ffff::{}", 1 + g.below(40))
    } else {
        format!("198.51.100.{}", 1 + g.below(40))
    }
}

/// The parts of an event every generated record sets the same way.
fn common_fields(e: &mut CanonicalEvent, g: &mut Rng, tenant: &str, device: u64, v6: bool) {
    e.tenant_id = tenant.to_owned();
    e.device_id = format!("router-{device}");
    e.device_hostname = format!("rtr-{device}");
    e.ip_family = (if v6 { IpFamily::Ipv6 } else { IpFamily::Ipv4 }) as i32;
    let subscriber = g.below(400);
    let private = private_of(subscriber, v6);
    e.private_ip.clone_from(&private);
    e.source_ip = private;
    if g.chance(75) {
        e.subscriber_ref = format!("user-{subscriber:03}");
        e.subscriber_ref_source = (if e.event_type == EventType::NatTranslation as i32 {
            SubscriberRefSource::PppoeInterface
        } else {
            SubscriberRefSource::BngUsername
        }) as i32;
    } else {
        e.subscriber_ref.clear();
        e.subscriber_ref_source = SubscriberRefSource::None as i32;
    }
}

fn icmp_v6(e: &mut CanonicalEvent) {
    e.protocol = ICMPV6;
    e.protocol_number = Some(58);
    if e.icmp_type.is_some() {
        e.icmp_type = Some(128);
    }
}

/// One NAT translation in the hour from T0: hot addresses and ports, IPv6 one time in five, late one time in 33.
fn translation(t: &Templates, g: &mut Rng, tenant: &str) -> CanonicalEvent {
    const HOT_PORTS: [u32; 8] = [1024, 1025, 1100, 1101, 2048, 3000, 4500, 4501];
    let v6 = g.chance(20);
    let protocol = match g.below(100) {
        0..=54 => TCP,
        55..=89 => UDP,
        _ => ICMP,
    };
    let mut e = match protocol {
        TCP => t.tcp.clone(),
        UDP => t.udp.clone(),
        _ => t.icmp.clone(),
    };
    let device = 1 + g.below(3);
    common_fields(&mut e, g, tenant, device, v6);
    e.public_ip = translation_public(g, v6);
    e.destination_ip = destination_of(g, v6);
    if protocol == ICMP {
        if v6 {
            icmp_v6(&mut e);
        }
    } else {
        let port = if g.chance(50) {
            g.pick(&HOT_PORTS)
        } else {
            1024 + u32::try_from(g.below(160)).expect("port")
        };
        e.public_port = Some(port);
        e.private_port = Some(10_000 + u32::try_from(g.below(50_000)).expect("port"));
        e.source_port = e.private_port;
        e.destination_port = Some(g.pick(&[53, 80, 123, 443, 8080]));
    }
    let time = T0 * NS + g.int(3_600 * NS);
    let receive = if g.chance(3) {
        time + (15 * 60 + g.int(25 * 60)) * NS
    } else {
        time + g.int(3 * NS)
    };
    e.event_time_utc = at(time);
    e.receive_time_utc = at(receive);
    e.raw_message = format!(
        "gen {} {}:{:?} -> {}:{:?} via {}:{:?} at {time}",
        e.protocol,
        e.private_ip,
        e.private_port,
        e.destination_ip,
        e.destination_port,
        e.public_ip,
        e.public_port
    );
    if g.chance(3) {
        e.validation_flags.push(ADMISSION_FLAG);
    }
    e
}

/// A generated session or port block, with what is true of it.
#[derive(Clone)]
struct Truth {
    records: Vec<CanonicalEvent>,
    start_ns: i64,
    end_ns: i64,
    /// Both halves written, timed and unflagged, no duplicate.
    whole: bool,
    block: Option<(u32, u32)>,
}

/// A `CREATE` and a `DELETE` of `base` from `start` to `end`, written when the session closes or as it happens; one
/// time in 14 the `DELETE` is lost, one in 14 the `CREATE`; one in 25 a record is written twice; one in 100 a record
/// has no session time; one in 50 a record is flagged.
fn lifecycle(
    g: &mut Rng,
    base: &CanonicalEvent,
    start: i64,
    end: i64,
    block: Option<(u32, u32)>,
) -> Truth {
    let at_close = block.is_none() && g.chance(50);
    let record = |g: &mut Rng, create: bool| {
        let mut e = base.clone();
        if create {
            e.nat_event_action = NatEventAction::Create as i32;
            e.vendor_event_code = "SADD".to_owned();
            e.session_start_utc = at(start);
            e.session_end_utc = None;
        } else {
            e.nat_event_action = NatEventAction::Delete as i32;
            e.vendor_event_code = "SDEL".to_owned();
            e.session_start_utc = None;
            e.session_end_utc = at(end);
        }
        let written = (if at_close || !create { end } else { start }) + g.int(3) * NS;
        e.event_time_utc = at(written);
        e.receive_time_utc = e.event_time_utc;
        e.raw_message = format!(
            "gen {} {} {}:{:?} via {}:{:?} {:?} {start} {end}",
            e.vendor_event_code,
            e.protocol,
            e.private_ip,
            e.private_port,
            e.public_ip,
            e.public_port,
            e.public_port_start
        );
        e
    };
    let variant = g.below(100);
    let mut records = Vec::new();
    if variant >= 7 || variant.is_multiple_of(2) {
        records.push(record(g, true));
    }
    if variant >= 7 || variant % 2 == 1 {
        records.push(record(g, false));
    }
    let mut whole = variant >= 7;
    if g.chance(4) {
        let copy = records[0].clone();
        records.push(copy);
        whole = false;
    }
    if g.chance(1) {
        let last = records.len() - 1;
        records[last].session_start_utc = None;
        records[last].session_end_utc = None;
        whole = false;
    }
    for r in &mut records {
        if g.chance(2) {
            r.validation_flags.push(ADMISSION_FLAG);
            whole = false;
        }
    }
    Truth {
        records,
        start_ns: start,
        end_ns: end,
        whole,
        block,
    }
}

/// Session lengths: mostly minutes, some up to two hours, a few up to five hours (beyond twice a one-hour maximum).
fn length(g: &mut Rng) -> i64 {
    match g.below(100) {
        0..=59 => g.int(10 * 60),
        60..=84 => 10 * 60 + g.int(40 * 60),
        85..=94 => 3_600 + g.int(3_600),
        _ => 2 * 3_600 + g.int(3 * 3_600),
    }
}

fn session(t: &Templates, g: &mut Rng, tenant: &str, again: Option<&Truth>) -> Truth {
    let start = match again {
        // The same key used again after it ended (a later session of the same tuple).
        Some(previous) => previous.end_ns / NS + 1 + g.int(1_800),
        None => T0 - 3 * 3_600 + g.int(4 * 3_600),
    };
    let end = start + length(g);
    if let Some(previous) = again {
        let mut base = previous.records[0].clone();
        base.validation_flags.retain(|f| *f != ADMISSION_FLAG);
        return lifecycle(g, &base, start * NS, end * NS, None);
    }
    let v6 = g.chance(20);
    let protocol = match g.below(100) {
        0..=49 => TCP,
        50..=84 => UDP,
        _ => ICMP,
    };
    let mut e = match protocol {
        TCP => t.session_tcp.clone(),
        UDP => t.session_udp.clone(),
        _ => t.session_icmp.clone(),
    };
    let device = 4 + g.below(2);
    common_fields(&mut e, g, tenant, device, v6);
    e.public_ip = session_public(g, v6);
    e.destination_ip = destination_of(g, v6);
    if protocol == ICMP {
        if v6 {
            icmp_v6(&mut e);
        }
        e.extensions
            .insert("bng.icmp_inside_id".to_owned(), g.below(65_536).to_string());
        e.extensions.insert(
            "bng.icmp_outside_id".to_owned(),
            g.below(65_536).to_string(),
        );
    } else {
        e.public_port = Some(2_000 + u32::try_from(g.below(80)).expect("port"));
        e.private_port = Some(10_000 + u32::try_from(g.below(50_000)).expect("port"));
        e.source_port = e.private_port;
        e.destination_port = Some(g.pick(&[53, 80, 443, 993, 8443]));
    }
    lifecycle(g, &e, start * NS, end * NS, None)
}

/// A 64-port block (ADR 0016): no protocol three times in five, released after 10 minutes to 3 hours.
fn port_block(t: &Templates, g: &mut Rng, tenant: &str) -> Truth {
    let v6 = g.chance(20);
    let mut e = t.session_tcp.clone();
    e.event_type = EventType::NatPortBlock as i32;
    let device = 4 + g.below(2);
    common_fields(&mut e, g, tenant, device, v6);
    e.public_ip = block_public(g, v6);
    e.public_port = None;
    e.private_port = None;
    e.source_port = None;
    e.destination_ip = String::new();
    e.destination_port = None;
    let first = 1_024 + 64 * u32::try_from(g.below(40)).expect("block");
    e.public_port_start = Some(first);
    e.public_port_end = Some(first + 63);
    (e.protocol, e.protocol_number) = match g.below(5) {
        0 => (TCP, Some(6)),
        1 => (UDP, Some(17)),
        _ => (Protocol::Unspecified as i32, None),
    };
    let start = T0 - 3 * 3_600 + g.int(4 * 3_600);
    let end = start + 600 + g.int(3 * 3_600 - 600);
    lifecycle(g, &e, start * NS, end * NS, Some((first, first + 63)))
}

/// Gives each event its place in a stream: a position, an event id and an archive reference.
fn place(events: &mut [CanonicalEvent], stream: &str) {
    for (position, e) in (0u64..).zip(events.iter_mut()) {
        e.ingest_ref = Some(IngestRef {
            stream: stream.to_owned(),
            position,
        });
        e.event_id = format!("{stream}@{position}");
        e.raw_archive_ref = format!("gen/{stream}.log:{position}");
    }
}

/// Writes events in arrival order, as a writer receives them.
fn write(db: &TestDb, writer: &str, mut events: Vec<CanonicalEvent>, registered: bool) {
    events.sort_by_key(|e| nanos(e.receive_time_utc.as_ref()));
    db.write_with(writer, events, registered, |c| {
        c.max_batch_events = ROW_GROUP_ROWS;
        c.data_page_rows = PAGE_ROWS;
    });
}

struct Generated {
    truths: Vec<Truth>,
    /// Pairs of identical lines stored as separate events.
    repeats: Vec<(String, String)>,
}

/// One writer's share: translations (some repeated as identical lines), sessions (some on a key used again) and port
/// blocks, placed in the writer's stream.
fn batch(
    t: &Templates,
    g: &mut Rng,
    tenant: &str,
    stream: &str,
    (translations, sessions, blocks): (usize, usize, usize),
    generated: &mut Generated,
) -> Vec<CanonicalEvent> {
    let mut events = Vec::new();
    let mut repeated = Vec::new();
    for _ in 0..translations {
        let e = translation(t, g, tenant);
        if g.chance(2) {
            repeated.push(events.len());
            events.push(e.clone());
        }
        events.push(e);
    }
    let mut truths: Vec<Truth> = Vec::new();
    // The latest session of each key, so a key used again starts after its latest session ended: two sessions of
    // one key never overlap, as on a real NAT.
    let mut latest: Vec<usize> = Vec::new();
    for _ in 0..sessions {
        let slot = (g.chance(10) && !latest.is_empty())
            .then(|| usize::try_from(g.below(latest.len() as u64)).expect("index"));
        let again = slot.map(|i| truths[latest[i]].clone());
        match slot {
            Some(i) => latest[i] = truths.len(),
            None => latest.push(truths.len()),
        }
        truths.push(session(t, g, tenant, again.as_ref()));
    }
    for _ in 0..blocks {
        truths.push(port_block(t, g, tenant));
    }
    let first_record = events.len();
    for truth in &truths {
        events.extend(truth.records.iter().cloned());
    }
    place(&mut events, stream);
    for i in repeated {
        generated
            .repeats
            .push((events[i].event_id.clone(), events[i + 1].event_id.clone()));
    }
    let mut next = first_record;
    for mut truth in truths {
        let n = truth.records.len();
        truth.records = events[next..next + n].to_vec();
        next += n;
        generated.truths.push(truth);
    }
    events
}

// ------------------------------------------------------------------------------------------------------------------
// The tests.

const TENANTS: [&str; 2] = ["tenant-a", "tenant-b"];

fn seed() -> u64 {
    std::env::var("ISP_ORACLE_SEED").map_or(SEED, |s| s.parse().expect("ISP_ORACLE_SEED"))
}

/// The generated dataset in the catalog and on disk, with files search must not use: a quarantined segment of each
/// event type, an uncatalogued writer, a superseded writer's files, and the self-test tenant.
fn generated_db(t: &Templates, g: &mut Rng) -> (TestDb, Generated) {
    let db = TestDb::new("oracle");
    db.tenants(&["tenant-a", "tenant-b", "_selftest"]);
    let mut generated = Generated {
        truths: Vec::new(),
        repeats: Vec::new(),
    };
    for tenant in TENANTS {
        for writer in ["w1", "w2"] {
            let events = batch(
                t,
                g,
                tenant,
                &format!("gen-{tenant}-{writer}"),
                (4_000, 600, 100),
                &mut generated,
            );
            write(&db, writer, events, true);
        }
    }
    let mut others = Generated {
        truths: Vec::new(),
        repeats: Vec::new(),
    };
    let few = (500, 60, 15);
    let selftest = batch(t, g, "_selftest", "gen-selftest", few, &mut others);
    write(&db, "w1", selftest, true);
    let uncatalogued = batch(t, g, "tenant-a", "gen-uncatalogued", few, &mut others);
    write(&db, "w7", uncatalogued, false);
    let superseded = batch(t, g, "tenant-b", "gen-superseded", few, &mut others);
    write(&db, "w8", superseded, false);
    let root = db.root();
    let mut files = Vec::new();
    collect(&root, &mut files);
    for path in files {
        let name = path
            .file_name()
            .expect("name")
            .to_string_lossy()
            .into_owned();
        if name.contains("-w8-") {
            let relative = path.strip_prefix(&root).expect("under the root").to_owned();
            let target = root.join(".superseded/run-oracle").join(relative);
            fs::create_dir_all(target.parent().expect("parent")).expect("superseded dir");
            fs::rename(&path, &target).expect("move aside");
        }
    }
    let quarantined = db
        .admin()
        .execute(
            "UPDATE isp_catalog.segments SET status = 'quarantined', status_reason = 'checksum_mismatch',
                 status_changed_at = now()
             WHERE segment_id IN (
                 SELECT DISTINCT ON (event_type) segment_id FROM isp_catalog.segments
                 WHERE tenant_id = 'tenant-b' AND writer_id = 'w2' AND NOT is_late
                 ORDER BY event_type, row_count DESC)",
            &[],
        )
        .expect("quarantine");
    assert_eq!(quarantined, 3, "one segment of each event type");
    (db, generated)
}

fn collect(dir: &Path, out: &mut Vec<PathBuf>) {
    for entry in fs::read_dir(dir).expect("read dir") {
        let path = entry.expect("entry").path();
        if path.is_dir() {
            collect(&path, out);
        } else {
            out.push(path);
        }
    }
}

fn pick_tolerance(g: &mut Rng) -> Option<u32> {
    match g.below(20) {
        0..=3 => None,
        4..=6 => Some(0),
        7..=9 => Some(1),
        10..=12 => Some(5),
        13..=16 => Some(60),
        17..=18 => Some(300),
        _ => Some(3_600),
    }
}

fn tenants_for(g: &mut Rng, tenant: &str) -> Vec<&'static str> {
    let own = if tenant == "tenant-a" {
        "tenant-a"
    } else {
        "tenant-b"
    };
    if g.chance(70) {
        vec![own]
    } else {
        vec!["tenant-a", "tenant-b"]
    }
}

/// Filters taken from the event's own fields one time in four, so the event still matches.
fn own_filters(g: &mut Rng, e: &CanonicalEvent) -> Filters {
    let mut f = Filters::default();
    if !g.chance(25) {
        return f;
    }
    let ports = e.protocol == TCP || e.protocol == UDP;
    match g.below(6) {
        0 if !e.subscriber_ref.is_empty() => f.subscriber_ref = Some(e.subscriber_ref.clone()),
        1 => f.device_id = Some(e.device_id.clone()),
        2 => f.private_ip = ip_of(&e.private_ip),
        3 if ports => f.private_port = port_of(e.private_port),
        4 if !e.destination_ip.is_empty() => f.destination_ip = ip_of(&e.destination_ip),
        5 if ports && e.destination_port.is_some() => {
            f.destination_port = port_of(e.destination_port);
        }
        _ => f.device_id = Some(e.device_id.clone()),
    }
    f
}

/// Filters taken from some other stored event, so they match now and then.
fn other_filters(g: &mut Rng, stored: &[Stored], protocol: i32) -> Filters {
    let mut f = Filters::default();
    if g.chance(60) {
        return f;
    }
    let e = &stored[usize::try_from(g.below(stored.len() as u64)).expect("index")].event;
    let ports = protocol == TCP || protocol == UDP;
    match g.below(5) {
        0 if !e.subscriber_ref.is_empty() => f.subscriber_ref = Some(e.subscriber_ref.clone()),
        1 => f.private_ip = ip_of(&e.private_ip),
        2 if !e.destination_ip.is_empty() => f.destination_ip = ip_of(&e.destination_ip),
        3 if ports && e.destination_port.is_some() => {
            f.destination_port = port_of(e.destination_port)
        }
        _ => f.device_id = Some(e.device_id.clone()),
    }
    f
}

fn ports_around(g: &mut Rng, port: Option<u32>) -> Option<(u16, u16)> {
    let p = port_of(port)?;
    Some(match g.below(10) {
        0..=5 => (p, p),
        6..=8 => (
            p.saturating_sub(u16::try_from(g.below(40)).expect("small")),
            p.saturating_add(u16::try_from(g.below(40)).expect("small")),
        ),
        _ => (0, u16::MAX),
    })
}

/// The address as asked: one IPv4 lookup in eight asks for its IPv4-mapped IPv6 form.
fn asked_ip(g: &mut Rng, ip: IpAddr) -> IpAddr {
    match ip {
        IpAddr::V4(v4) if g.chance(12) => IpAddr::V6(v4.to_ipv6_mapped()),
        other => other,
    }
}

#[test]
#[ignore = "needs PostgreSQL: make test-integration"]
fn every_lookup_on_a_generated_dataset_equals_the_brute_force_scan() {
    let seed = seed();
    let mut g = Rng(seed);
    let t = Templates::load();
    let (db, generated) = generated_db(&t, &mut g);
    let stored = scan(&db);
    let index = Index::new(&stored);
    let class_of = |id: &str| index.by_id.get(id).map(|s| s.class);
    let mut reader = db.reader();
    let short = SearchLimits {
        max_session_seconds: 3_600,
        ..SearchLimits::default()
    };
    let long = SearchLimits::default();
    let (search_short, search_long) = (searcher(&db, short), searcher(&db, long));
    let mut run = Run {
        seed,
        index: &index,
        tally: Tally::default(),
    };
    let translations: Vec<&Stored> = stored
        .iter()
        .filter(|s| s.event.event_type == EventType::NatTranslation as i32)
        .collect();
    assert!(
        translations.len() > 16_000,
        "{} translations",
        translations.len()
    );

    // 1. Each sampled event is found by its own lookup, unless search must leave it out.
    let mut own = BTreeMap::<&str, u64>::new();
    for _ in 0..300 {
        let s = translations[usize::try_from(g.below(translations.len() as u64)).expect("index")];
        let e = &s.event;
        let tolerance = pick_tolerance(&mut g);
        let span = i64::from(tolerance.unwrap_or(60)) * NS;
        let time = s.time_ns - span + g.int(2 * span + 1);
        let q = lookup(
            &tenants_for(&mut g, &e.tenant_id),
            asked_ip(&mut g, s.public.expect("address")),
            ports_around(&mut g, e.public_port),
            e.protocol,
            time,
            tolerance,
            own_filters(&mut g, e),
        );
        let answer = run.check(&search_short, &short, &mut reader, &q, "own lookup");
        let found = answer.rows.iter().any(|r| r.row_id == e.event_id);
        let outcome = match (s.class, s.flagged) {
            (Class::Searchable, false) => {
                assert!(
                    found,
                    "seed {seed}: {} not found by its own lookup {q:?}",
                    e.event_id
                );
                "found"
            }
            (Class::Searchable, true) => "flagged, left out",
            _ => "in a file search must not use, left out",
        };
        if outcome != "found" {
            assert!(!found, "seed {seed}: {} returned ({outcome})", e.event_id);
        }
        *own.entry(outcome).or_default() += 1;
    }

    // 2. The window never widens: an event exactly on a bound is found, one nanosecond outside it is not.
    let mut bounds = 0;
    for _ in 0..60 {
        let s = translations[usize::try_from(g.below(translations.len() as u64)).expect("index")];
        if s.class != Class::Searchable || s.flagged {
            continue;
        }
        let e = &s.event;
        let tolerance = g.pick(&[0, 1, 60]);
        let span = i64::from(tolerance) * NS;
        for (time, inside) in [
            (s.time_ns + span, true),
            (s.time_ns - span, true),
            (s.time_ns + span + 1, false),
            (s.time_ns - span - 1, false),
        ] {
            let q = lookup(
                &[e.tenant_id.as_str()],
                s.public.expect("address"),
                port_of(e.public_port).map(|p| (p, p)),
                e.protocol,
                time,
                Some(tolerance),
                Filters::default(),
            );
            let answer = run.check(&search_short, &short, &mut reader, &q, "bound");
            let found = answer.rows.iter().any(|r| r.row_id == e.event_id);
            assert_eq!(
                found, inside,
                "seed {seed}: {} at a bound, {q:?}",
                e.event_id
            );
            assert!(
                answer
                    .rows
                    .iter()
                    .all(|r| (answer.from_ns..=answer.to_ns).contains(&r.event_time_ns))
            );
        }
        bounds += 1;
    }

    // 3. Repeated identical lines stay separate events: one lookup returns both.
    let mut repeats = 0;
    for (first, second) in generated.repeats.iter().take(60) {
        let (a, b) = (index.by_id[first.as_str()], index.by_id[second.as_str()]);
        assert_eq!(a.event.raw_message, b.event.raw_message, "identical lines");
        if a.class != Class::Searchable || a.flagged {
            continue;
        }
        let e = &a.event;
        let q = lookup(
            &[e.tenant_id.as_str()],
            a.public.expect("address"),
            port_of(e.public_port).map(|p| (p, p)),
            e.protocol,
            a.time_ns,
            Some(0),
            Filters::default(),
        );
        let answer = run.check(&search_short, &short, &mut reader, &q, "repeated line");
        let ids: Vec<&str> = answer.rows.iter().map(|r| r.row_id.as_str()).collect();
        assert!(
            ids.contains(&first.as_str()) && ids.contains(&second.as_str()),
            "seed {seed}: {ids:?}"
        );
        repeats += 1;
    }

    // 4. Random lookups: addresses in and out of the data, any protocol, ports, times, tolerances and filters.
    let addresses: Vec<IpAddr> = (1..=6)
        .map(|i| format!("203.0.113.{i}"))
        .chain((101..=104).map(|i| format!("203.0.113.{i}")))
        .chain(
            [
                "203.0.113.140",
                "203.0.113.141",
                "203.0.113.250",
                "2001:db8:100::1",
                "2001:db8:100::3",
            ]
            .map(str::to_owned),
        )
        .chain(["2001:db8:200::2", "2001:db8::140", "2001:db8:999::1"].map(str::to_owned))
        .map(|a| a.parse().expect("address"))
        .collect();
    for _ in 0..250 {
        let ip = g.pick(&addresses);
        let protocol = match (ip, g.below(10)) {
            (IpAddr::V4(_), 0) => ICMP,
            (IpAddr::V6(_), 0) => ICMPV6,
            (_, 1..=5) => TCP,
            _ => UDP,
        };
        let ports = (protocol == TCP || protocol == UDP).then(|| {
            let from = u16::try_from(1_000 + g.below(3_700)).expect("port");
            (from, from + u16::try_from(g.below(200)).expect("small"))
        });
        let time = (T0 - 4 * 3_600) * NS + g.int(6 * 3_600 * NS);
        let tenant = g.pick(&TENANTS);
        let q = lookup(
            &tenants_for(&mut g, tenant),
            asked_ip(&mut g, ip),
            ports,
            protocol,
            time,
            pick_tolerance(&mut g),
            other_filters(&mut g, &stored, protocol),
        );
        run.check(&search_short, &short, &mut reader, &q, "random lookup");
    }

    // 5. Sessions and port blocks are found at an instant inside them, with both ends, when no longer than the
    //    maximum session length; the long-maximum search finds the longer ones too.
    let mut by_length = BTreeMap::<&str, u64>::new();
    for truth in generated.truths.iter().filter(|t| t.whole) {
        let r = &truth.records[0];
        if truth
            .records
            .iter()
            .any(|r| class_of(&r.event_id) != Some(Class::Searchable))
        {
            continue;
        }
        let length = (truth.end_ns - truth.start_ns) / NS;
        let (search, limits, label) = if length <= 3_600 {
            (&search_short, &short, "within the one-hour maximum")
        } else if g.chance(30) {
            (&search_long, &long, "longer, with the 24-hour maximum")
        } else {
            continue;
        };
        if by_length.get(label).is_some_and(|n| *n >= 150) {
            continue;
        }
        let ports = match truth.block {
            Some((first, last)) => {
                let p = u16::try_from(
                    first + u32::try_from(g.below(u64::from(last - first + 1))).expect("small"),
                )
                .expect("port");
                Some((p, p))
            }
            None => port_of(r.public_port).map(|p| (p, p)),
        };
        let protocol = if r.protocol == Protocol::Unspecified as i32 {
            g.pick(&[TCP, UDP])
        } else {
            r.protocol
        };
        let time = truth.start_ns + g.int(truth.end_ns - truth.start_ns + 1);
        let q = lookup(
            &[r.tenant_id.as_str()],
            r.public_ip.parse().expect("address"),
            ports,
            protocol,
            time,
            Some(g.pick(&[0, 60])),
            Filters::default(),
        );
        let answer = run.check(search, limits, &mut reader, &q, label);
        let list = if truth.block.is_some() {
            &answer.port_blocks
        } else {
            &answer.sessions
        };
        let ids: Vec<&str> = truth.records.iter().map(|r| r.event_id.as_str()).collect();
        let found = list.iter().find(|s| {
            s.create_ids
                .iter()
                .chain(&s.delete_ids)
                .any(|id| ids.contains(&id.as_str()))
        });
        let found =
            found.unwrap_or_else(|| panic!("seed {seed}: {ids:?} not found at {time} ({label})"));
        assert_eq!(
            (found.start_ns, found.end_ns),
            (Some(truth.start_ns), Some(truth.end_ns)),
            "seed {seed}: {ids:?} ({label})"
        );
        *by_length.entry(label).or_default() += 1;
    }

    // 6. The self-test tenant cannot be asked for, alone or with another tenant: the lookup is refused.
    let selftest = translations
        .iter()
        .find(|s| s.class == Class::SelfTest)
        .expect("self-test rows");
    for tenants in [&["_selftest"][..], &["tenant-a", "_selftest"]] {
        let e = &selftest.event;
        let q = lookup(
            tenants,
            selftest.public.expect("address"),
            port_of(e.public_port).map(|p| (p, p)),
            e.protocol,
            selftest.time_ns,
            Some(60),
            Filters::default(),
        );
        assert!(
            matches!(
                search_short.exact(&mut reader, &q),
                Err(SearchError::Prune(PruneError::Invalid(_)))
            ),
            "seed {seed}: a lookup naming the self-test tenant must be refused: {q:?}"
        );
    }

    // 7. With the long maximum: random lookups again.
    for _ in 0..80 {
        let s = translations[usize::try_from(g.below(translations.len() as u64)).expect("index")];
        let ip = g.pick(&addresses);
        let protocol = if g.chance(50) { TCP } else { UDP };
        let from = u16::try_from(1_000 + g.below(3_700)).expect("port");
        let q = lookup(
            &tenants_for(&mut g, &s.event.tenant_id),
            ip,
            Some((from, from + u16::try_from(g.below(300)).expect("small"))),
            protocol,
            (T0 - 3_600) * NS + g.int(3 * 3_600 * NS),
            pick_tolerance(&mut g),
            Filters::default(),
        );
        run.check(
            &search_long,
            &long,
            &mut reader,
            &q,
            "random lookup, 24-hour maximum",
        );
    }

    let t = &run.tally;
    eprintln!(
        "oracle, seed {seed}: {} rows stored; {} lookups; {:?}; own lookups {own:?}; {bounds} bound checks; \
         {repeats} repeated lines; sessions by length {by_length:?}",
        stored.len(),
        t.lookups,
        t
    );
    // Every case this test is meant to cover was met.
    assert!(own["found"] > 200, "{own:?}");
    assert!(
        own.get("flagged, left out").is_some_and(|n| *n > 0) || t.excluded > 0,
        "{own:?}"
    );
    assert!(
        bounds >= 40 && repeats >= 20,
        "{bounds} bound checks, {repeats} repeats"
    );
    for class in [
        Class::Quarantined,
        Class::Uncatalogued,
        Class::Superseded,
        Class::SelfTest,
    ] {
        assert!(
            t.left_out.get(&class).is_some_and(|n| *n > 0),
            "no lookup met a row of class {class:?}: {:?}",
            t.left_out
        );
    }
    assert!(t.excluded > 0 && t.late_rows > 0, "{t:?}");
    assert!(t.sessions > 100 && t.port_blocks > 20, "{t:?}");
    assert!(
        t.unknown_starts > 0 && t.open_ends > 0 && t.duplicates_merged > 0,
        "{t:?}"
    );
    assert!(t.empty_answers > 0, "{t:?}");
    assert!(
        by_length.values().all(|n| *n > 10) && by_length.len() == 2,
        "{by_length:?}"
    );
}

#[test]
#[ignore = "needs PostgreSQL: make test-integration"]
fn every_golden_fixture_is_found_by_its_own_lookup_and_equals_the_brute_force_scan() {
    let db = TestDb::new("oracle_fixtures");
    db.tenants(&["tenant-fx"]);
    let mut events = Vec::new();
    for dir in ["mikrotik", "bng"] {
        let mut files: Vec<PathBuf> = fs::read_dir(fixtures_dir().join(dir))
            .expect("fixtures")
            .map(|e| e.expect("entry").path())
            .filter(|p| p.to_string_lossy().ends_with(".expected.json"))
            .collect();
        files.sort();
        for file in files {
            for mut e in fixture_events(&file) {
                e.tenant_id = "tenant-fx".to_owned();
                events.push(e);
            }
        }
    }
    assert_eq!(events.len(), 51, "41 MikroTik and 10 BNG events");
    events.sort_by_key(|e| nanos(e.receive_time_utc.as_ref()));
    db.write("w1", events, true);
    let stored = scan(&db);
    assert_eq!(stored.len(), 51);
    assert!(stored.iter().all(|s| s.class == Class::Searchable));
    let index = Index::new(&stored);
    let limits = SearchLimits::default();
    let search = searcher(&db, limits);
    let mut reader = db.reader();
    let mut run = Run {
        seed: 0,
        index: &index,
        tally: Tally::default(),
    };
    let mut found = 0;
    for s in &stored {
        let e = &s.event;
        let session = e.event_type != EventType::NatTranslation as i32;
        // A session record is looked up at its own session time, a translation at its event time.
        let time = if session {
            e.session_start_utc
                .as_ref()
                .or(e.session_end_utc.as_ref())
                .map_or(s.time_ns, |t| nanos(Some(t)))
        } else {
            s.time_ns
        };
        for tolerance in [0, 60] {
            let q = lookup(
                &["tenant-fx"],
                s.public.expect("address"),
                port_of(e.public_port).map(|p| (p, p)),
                e.protocol,
                time,
                Some(tolerance),
                Filters::default(),
            );
            let answer = run.check(&search, &limits, &mut reader, &q, "fixture");
            let hit = if session {
                answer.sessions.iter().any(|x| {
                    x.create_ids.contains(&e.event_id) || x.delete_ids.contains(&e.event_id)
                })
            } else {
                answer.rows.iter().any(|r| r.row_id == e.event_id)
            };
            assert!(
                hit || s.flagged,
                "{} not found by its own lookup {q:?}",
                e.event_id
            );
            found += usize::from(hit);
        }
    }
    // The three identical lines of identical-duplicates.log are three events, found together.
    let identical: Vec<&Stored> = stored
        .iter()
        .filter(|s| s.event.event_id.contains("identical-duplicates"))
        .collect();
    assert_eq!(identical.len(), 3);
    let e = &identical[0].event;
    let q = lookup(
        &["tenant-fx"],
        identical[0].public.expect("address"),
        port_of(e.public_port).map(|p| (p, p)),
        e.protocol,
        identical[0].time_ns,
        Some(0),
        Filters::default(),
    );
    let answer = run.check(&search, &limits, &mut reader, &q, "identical lines");
    let ids: Vec<&str> = answer.rows.iter().map(|r| r.row_id.as_str()).collect();
    for s in identical {
        assert!(ids.contains(&s.event.event_id.as_str()), "{ids:?}");
    }
    eprintln!(
        "oracle, fixtures: {found} own lookups found; {:?}",
        run.tally
    );
    assert!(found >= 2 * 51 - 2, "{found}");
}
