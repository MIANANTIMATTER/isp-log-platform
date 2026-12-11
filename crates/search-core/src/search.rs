//! The exact lookup (Phase 2 part 2.3a1, ADR 0030): one public IP, port and protocol at a time, with a tolerance,
//! in the tenants the caller is authorized for, answered from the catalog, the page index and the segments.
//!
//! 1. **The request is checked:** TCP or UDP, a tolerance up to the configured maximum (default ± 60 s), a row cap
//!    no larger than the service's. The window is exactly the time ± the tolerance; it is never widened.
//! 2. **Catalog pruning** (part 2.1a) lists the tenants' `nat_translation` segments that can hold the window, from
//!    one snapshot. Sessions and port blocks are matched in part 2.3b.
//! 3. **Each segment** is opened and checked (part 2.1b), its page index taken from the cache (part 2.2b2a), and
//!    its matching rows found (part 2.2b2b).
//! 4. **The output columns of those rows only** are read, page by page through the checked page locations (whole
//!    column chunks on a fallback), and each row is checked again against the lookup. A row the monitor-mode
//!    admission check flagged (`VALIDATION_FLAG_ADMISSION_WOULD_QUARANTINE`) is not returned, only counted.
//! 5. **The answer states** the window and tolerance, the catalog snapshot, segments considered and read, row
//!    groups and bytes read, whether the page index was missing or failed for any segment, and whether it is
//!    complete. When not, it says why: `timeout`, `row_cap`, `read_limit`, `segment_unavailable`. A cut-short
//!    answer is never complete, and an unavailable segment is listed, never skipped silently.
//!
//! There is no query engine: the owner decided on 11 Dec 2026 to read Parquet directly, as the lookup path does,
//! instead of DataFusion (ADR 0030). The row cap, the per-search read limit and systemd's `MemoryMax` bound what a
//! search holds. Each row carries its event id, `<ingest_stream>@<ingest_position>` (ADR 0008), as its stable row
//! id (owner, 11 Dec 2026).

use std::collections::HashMap;
use std::fmt;
use std::net::{IpAddr, Ipv6Addr};
use std::ops::Range;
use std::time::{Duration, Instant};

use arrow_array::{
    Array, FixedSizeBinaryArray, Int32Array, RecordBatch, StringArray, TimestampNanosecondArray,
    UInt16Array, UInt64Array,
};
use common::canonical::v1::{CanonicalEvent, ValidationFlag};
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReaderBuilder, RowSelectionPolicy,
};
use postgres::{Client, IsolationLevel};
use segment_writer::schema::{decode, to_nanos};

use crate::lookup::{
    Lookup, MERGE_GAP_BYTES, Prefetched, ReadWith, RowRef, lookup_segment, merge, plan_column,
    push_range, segment_metadata, selection, shared_file, stored_ip,
};
use crate::metrics::SearchMetrics;
use crate::page_index::{CacheLimits, OUTPUT_COLUMNS, PageIndexCache, PageIndexState};
use crate::prune::{PruneError, PruneRequest, Pruned, SegmentRef, prune_in};
use crate::segment_file::{DataRoot, Reason, SegmentFile, Unavailable, unavailable};
use crate::sessions::{SessionInterval, pair};

/// The event types an exact lookup searches. Sessions and port blocks are matched by their intervals in part 2.3b.
pub const EXACT_EVENT_TYPES: [&str; 1] = ["nat_translation"];
/// `canonical.v1.Protocol`: the protocols with ports.
pub const TCP: i32 = 1;
/// See [`TCP`].
pub const UDP: i32 = 2;
/// The tolerance no configuration may exceed (ADR 0030, item 6).
pub const HARD_MAX_TOLERANCE_SECONDS: u32 = 3_600;
/// The query timeout no configuration may exceed (ADR 0030, item 6).
pub const HARD_MAX_TIMEOUT: Duration = Duration::from_secs(120);
/// The event types matched as sessions (ADR 0016, ADR 0033): `CREATE` and `DELETE` records, paired at search time.
pub const SESSION_EVENT_TYPES: [&str; 1] = ["nat_session"];
/// The maximum session length when none is configured: 24 hours (owner, 11 Dec 2026).
pub const DEFAULT_MAX_SESSION_SECONDS: u32 = 86_400;
/// The maximum session length no configuration may exceed: 7 days (owner, 11 Dec 2026).
pub const HARD_MAX_SESSION_SECONDS: u32 = 7 * 86_400;
/// How far a session record's header time may lie from its session time: ADR 0033's 5-minute cross-check.
pub const SESSION_CLOCK_SLACK_SECONDS: u32 = 300;
/// `VALIDATION_FLAG_ADMISSION_WOULD_QUARANTINE` (9) in the segment's flag bitmask.
const ADMISSION_WOULD_QUARANTINE: u64 = 1 << 9;
const NANOS: i64 = 1_000_000_000;
const BATCH_ROWS: usize = 8_192;

/// The service's limits. The defaults are ADR 0030's proposals, to be set with the owner after part 2.10d.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SearchLimits {
    /// Tolerance when the request gives none.
    pub default_tolerance_seconds: u32,
    /// Largest tolerance a request may ask for; at most [`HARD_MAX_TOLERANCE_SECONDS`].
    pub max_tolerance_seconds: u32,
    /// Rows and sessions per answer, and session records read per search; a request may only ask for fewer.
    pub max_rows: u32,
    /// Bytes one search may read from segment files.
    pub max_read_bytes: u64,
    /// Time one search may take, checked between segments; at most [`HARD_MAX_TIMEOUT`].
    pub timeout: Duration,
    /// Segments one search may consider; more is refused as too wide, never cut short.
    pub max_segments: u32,
    /// The longest session the search reaches for (part 2.3b1): session records are read from the window widened
    /// by this and [`SESSION_CLOCK_SLACK_SECONDS`] on both sides; at most [`HARD_MAX_SESSION_SECONDS`].
    pub max_session_seconds: u32,
}

impl Default for SearchLimits {
    fn default() -> Self {
        Self {
            default_tolerance_seconds: 60,
            max_tolerance_seconds: HARD_MAX_TOLERANCE_SECONDS,
            max_rows: 100_000,
            max_read_bytes: 4 * 1024 * 1024 * 1024,
            timeout: Duration::from_secs(30),
            max_segments: 10_000,
            max_session_seconds: DEFAULT_MAX_SESSION_SECONDS,
        }
    }
}

impl SearchLimits {
    /// Checks the limits themselves.
    ///
    /// # Errors
    /// What is out of bounds.
    pub fn validate(&self) -> Result<(), String> {
        if self.max_tolerance_seconds > HARD_MAX_TOLERANCE_SECONDS {
            return Err(format!(
                "max_tolerance_seconds is above {HARD_MAX_TOLERANCE_SECONDS}"
            ));
        }
        if self.default_tolerance_seconds > self.max_tolerance_seconds {
            return Err("default_tolerance_seconds is above max_tolerance_seconds".to_owned());
        }
        if self.timeout.is_zero() || self.timeout > HARD_MAX_TIMEOUT {
            return Err(format!(
                "timeout must be above 0 and at most {} s",
                HARD_MAX_TIMEOUT.as_secs()
            ));
        }
        if self.max_session_seconds == 0 || self.max_session_seconds > HARD_MAX_SESSION_SECONDS {
            return Err(format!(
                "max_session_seconds must be above 0 and at most {HARD_MAX_SESSION_SECONDS}"
            ));
        }
        if self.max_rows == 0 || self.max_segments == 0 || self.max_read_bytes == 0 {
            return Err("max_rows, max_segments and max_read_bytes must be above 0".to_owned());
        }
        Ok(())
    }
}

/// One exact lookup, as `isp-api` sends it after authorizing the tenants.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExactLookup {
    /// Tenants the caller is authorized for.
    pub tenants: Vec<String>,
    /// Public IP.
    pub public_ip: IpAddr,
    /// Public port.
    pub public_port: u16,
    /// [`TCP`] or [`UDP`].
    pub protocol: i32,
    /// The time asked about, in nanoseconds since the epoch.
    pub time_ns: i64,
    /// ± seconds; the service's default when absent.
    pub tolerance_seconds: Option<u32>,
    /// Rows wanted, at most the service's cap; the cap when absent.
    pub max_rows: Option<u32>,
}

/// Why an answer is not complete.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Incomplete {
    /// The search ran out of time.
    Timeout,
    /// More rows match than the row cap.
    RowCap,
    /// The search reached its read limit.
    ReadLimit,
    /// A segment that may hold matches could not be read.
    SegmentUnavailable,
}

impl Incomplete {
    /// Its name in answers and metrics.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Timeout => "timeout",
            Self::RowCap => "row_cap",
            Self::ReadLimit => "read_limit",
            Self::SegmentUnavailable => "segment_unavailable",
        }
    }
}

/// One row of an answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResultRow {
    /// The stable row id: the event id, `<ingest_stream>@<ingest_position>`.
    pub row_id: String,
    /// The tenant of the segment it came from.
    pub tenant_id: String,
    /// Event time, nanoseconds since the epoch.
    pub event_time_ns: i64,
    /// The router: its inventory id.
    pub device_id: String,
    /// The router's hostname.
    pub device_hostname: String,
    /// The subscriber, such as the PPPoE user, when the device logs one.
    pub subscriber_ref: Option<String>,
    /// Private side.
    pub private_ip: Option<IpAddr>,
    /// Private port.
    pub private_port: Option<u16>,
    /// Public side.
    pub public_ip: Option<IpAddr>,
    /// Public port.
    pub public_port: Option<u16>,
    /// Destination.
    pub destination_ip: Option<IpAddr>,
    /// Destination port.
    pub destination_port: Option<u16>,
    /// `canonical.v1.Protocol`.
    pub protocol: i32,
    /// `canonical.v1.EventType`.
    pub event_type: i32,
    /// Where the raw line is in the archive.
    pub raw_archive_ref: Option<String>,
}

/// One session of an answer: its `CREATE` and `DELETE` records paired by `sessions::pair` (part 2.3b1).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionResult {
    /// The tenant.
    pub tenant_id: String,
    /// The device that logged it.
    pub device_id: String,
    /// The device's hostname.
    pub device_hostname: String,
    /// The subscriber reference (the BNG username), when logged.
    pub subscriber_ref: Option<String>,
    /// The private (inside) address.
    pub private_ip: Option<IpAddr>,
    /// The private port.
    pub private_port: Option<u16>,
    /// The public (translated) address.
    pub public_ip: Option<IpAddr>,
    /// The public port.
    pub public_port: Option<u16>,
    /// The destination address.
    pub destination_ip: Option<IpAddr>,
    /// The destination port.
    pub destination_port: Option<u16>,
    /// `canonical.v1.Protocol`.
    pub protocol: i32,
    /// Session start; `None` when no `CREATE` was read: unknown, and matched as unbounded.
    pub start_ns: Option<i64>,
    /// Session end; `None` when no `DELETE` was read: never treated as ended (ADR 0016).
    pub end_ns: Option<i64>,
    /// Row ids of its `CREATE` records; more than one only for exact duplicates.
    pub create_ids: Vec<String>,
    /// Row ids of its `DELETE` records; more than one only for exact duplicates.
    pub delete_ids: Vec<String>,
    /// The raw archive references of those records, `CREATE`s first.
    pub raw_archive_refs: Vec<String>,
}

/// The answer to one search.
#[derive(Debug, Clone, PartialEq)]
pub struct SearchAnswer {
    /// The window searched, inclusive: the time ± the tolerance, exactly.
    pub from_ns: i64,
    /// See `from_ns`.
    pub to_ns: i64,
    /// The tolerance used.
    pub tolerance_seconds: u32,
    /// The catalog snapshot the segments came from, in microseconds since the epoch. Data registered later may exist.
    pub snapshot_micros: i64,
    /// Segments the catalog listed.
    pub segments_considered: u64,
    /// Segments opened and searched.
    pub segments_read: u64,
    /// Row groups read.
    pub row_groups_read: u64,
    /// Bytes read from segment files.
    pub bytes_read: u64,
    /// Matching rows, by event time, then row id.
    pub rows: Vec<ResultRow>,
    /// Sessions active at some instant of the window, by start (unknown first), then first row id.
    pub sessions: Vec<SessionResult>,
    /// Session records were read from this window: the window widened on both sides by the maximum session length
    /// and the clock slack. Sessions are matched against `from_ns` to `to_ns` only.
    pub session_read_from_ns: i64,
    /// See `session_read_from_ns`.
    pub session_read_to_ns: i64,
    /// The maximum session length used.
    pub max_session_seconds: u32,
    /// Session records read and paired.
    pub session_records: u64,
    /// Whether every segment was searched and every match returned.
    pub complete: bool,
    /// Why not, when not complete; sorted, each reason once.
    pub incomplete: Vec<Incomplete>,
    /// Segments that could not be read, with the reason.
    pub unavailable: Vec<Unavailable>,
    /// Whether any segment was read with row-group statistics because its page index was missing or failed its
    /// checks: slower, still correct, not a cut-short.
    pub index_fallback: bool,
    /// Matching rows not returned because the admission check flagged them (ADR 0018).
    pub excluded_rows: u64,
    /// Seconds the search took.
    pub seconds: f64,
}

impl SearchAnswer {
    fn cut(&mut self, reason: Incomplete) {
        if !self.incomplete.contains(&reason) {
            self.incomplete.push(reason);
            self.incomplete.sort_unstable();
        }
        self.complete = false;
    }
}

/// A search that was refused or could not start.
#[derive(Debug)]
pub enum SearchError {
    /// The request is invalid; nothing was read.
    Invalid(String),
    /// Catalog pruning refused the request or failed.
    Prune(PruneError),
}

impl fmt::Display for SearchError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Invalid(why) => write!(f, "invalid request: {why}"),
            Self::Prune(e) => write!(f, "{e}"),
        }
    }
}

impl std::error::Error for SearchError {}

/// The window and caps of a checked request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Window {
    /// From, inclusive.
    pub from_ns: i64,
    /// To, inclusive.
    pub to_ns: i64,
    /// Tolerance used.
    pub tolerance_seconds: u32,
    /// Rows to return at most.
    pub max_rows: u32,
}

/// The search side of `isp-search`: the data root, the page-index cache, the metrics and the limits. Shared by
/// every request.
pub struct Searcher {
    root: DataRoot,
    cache: PageIndexCache,
    metrics: SearchMetrics,
    limits: SearchLimits,
}

impl Searcher {
    /// A searcher over `root`.
    ///
    /// # Errors
    /// The limits are out of bounds.
    pub fn new(
        root: DataRoot,
        cache: CacheLimits,
        limits: SearchLimits,
    ) -> Result<Self, SearchError> {
        limits.validate().map_err(SearchError::Invalid)?;
        Ok(Self {
            root,
            cache: PageIndexCache::new(cache),
            metrics: SearchMetrics::default(),
            limits,
        })
    }

    /// The metrics.
    #[must_use]
    pub const fn metrics(&self) -> &SearchMetrics {
        &self.metrics
    }

    /// The page-index cache.
    #[must_use]
    pub const fn cache(&self) -> &PageIndexCache {
        &self.cache
    }

    /// The limits.
    #[must_use]
    pub const fn limits(&self) -> &SearchLimits {
        &self.limits
    }

    /// Checks a request and gives its exact window and caps, without touching the catalog or the disk.
    ///
    /// # Errors
    /// `Invalid` with the reason.
    pub fn window(&self, request: &ExactLookup) -> Result<Window, SearchError> {
        let invalid = |why: &str| Err(SearchError::Invalid(why.to_owned()));
        if request.protocol != TCP && request.protocol != UDP {
            return invalid("protocol must be TCP or UDP");
        }
        let tolerance = request
            .tolerance_seconds
            .unwrap_or(self.limits.default_tolerance_seconds);
        if tolerance > self.limits.max_tolerance_seconds {
            return Err(SearchError::Invalid(format!(
                "tolerance is above the maximum of {} s",
                self.limits.max_tolerance_seconds
            )));
        }
        let max_rows = request.max_rows.unwrap_or(self.limits.max_rows);
        if max_rows == 0 || max_rows > self.limits.max_rows {
            return Err(SearchError::Invalid(format!(
                "max_rows must be from 1 to {}",
                self.limits.max_rows
            )));
        }
        let span = i64::from(tolerance) * NANOS;
        let (Some(from_ns), Some(to_ns)) = (
            request.time_ns.checked_sub(span),
            request.time_ns.checked_add(span),
        ) else {
            return invalid("time out of range");
        };
        Ok(Window {
            from_ns,
            to_ns,
            tolerance_seconds: tolerance,
            max_rows,
        })
    }

    /// Runs an exact lookup: translation rows in the window, and sessions active at some instant of it.
    ///
    /// # Errors
    /// `Invalid` or `Prune` before anything is read. Problems with segments are in the answer, not errors.
    pub fn exact(
        &self,
        client: &mut Client,
        request: &ExactLookup,
    ) -> Result<SearchAnswer, SearchError> {
        let started = Instant::now();
        let window = self.window(request)?;
        let deadline = started + self.limits.timeout;
        let ip = stored_ip(request.public_ip);
        let reach =
            i64::from(self.limits.max_session_seconds + SESSION_CLOCK_SLACK_SECONDS) * NANOS;
        let (session_from, session_to) = (
            window.from_ns.saturating_sub(reach),
            window.to_ns.saturating_add(reach),
        );
        let (pruned, session_segments) = self.prune_both(
            client,
            &request.tenants,
            &window,
            ip,
            (session_from, session_to),
        )?;
        self.metrics.record_search();
        let lookup = Lookup {
            public_ip: ip,
            ports: (request.public_port, request.public_port),
            protocol: request.protocol,
            from_ns: window.from_ns,
            to_ns: window.to_ns,
        };
        let mut answer = SearchAnswer {
            from_ns: window.from_ns,
            to_ns: window.to_ns,
            tolerance_seconds: window.tolerance_seconds,
            snapshot_micros: pruned.snapshot_micros,
            segments_considered: (pruned.segments.len() + session_segments.len()) as u64,
            segments_read: 0,
            row_groups_read: 0,
            bytes_read: 0,
            rows: Vec::new(),
            sessions: Vec::new(),
            session_read_from_ns: session_from,
            session_read_to_ns: session_to,
            max_session_seconds: self.limits.max_session_seconds,
            session_records: 0,
            complete: true,
            incomplete: Vec::new(),
            unavailable: Vec::new(),
            index_fallback: false,
            excluded_rows: 0,
            seconds: 0.0,
        };
        let cap = window.max_rows as usize;
        let mut stopped = false;
        'segments: for segment in &pruned.segments {
            if self.out_of_budget(&mut answer, deadline) {
                stopped = true;
                break;
            }
            let found = match self.search_segment(segment, &lookup) {
                Ok(found) => found,
                Err(e) => {
                    self.unavailable(&mut answer, e);
                    continue;
                }
            };
            answer.add(&found.cost);
            for row in found.items {
                if answer.rows.len() >= cap {
                    answer.cut(Incomplete::RowCap);
                    stopped = true;
                    break 'segments;
                }
                answer.rows.push(row);
            }
        }
        if !stopped {
            let session_lookup = Lookup {
                from_ns: session_from,
                to_ns: session_to,
                ..lookup
            };
            let records = self.session_records(
                &session_segments,
                &session_lookup,
                &mut answer,
                deadline,
                cap,
            );
            self.match_sessions(&records, &window, &mut answer, cap);
        }
        answer
            .rows
            .sort_by(|a, b| (a.event_time_ns, &a.row_id).cmp(&(b.event_time_ns, &b.row_id)));
        answer.seconds = started.elapsed().as_secs_f64();
        Ok(answer)
    }

    /// Prunes translation segments for the window and session segments for the wider session window, in one
    /// catalog snapshot; together they must stay within the segment limit.
    fn prune_both(
        &self,
        client: &mut Client,
        tenants: &[String],
        window: &Window,
        ip: [u8; 16],
        (session_from, session_to): (i64, i64),
    ) -> Result<(Pruned, Vec<SegmentRef>), SearchError> {
        let db = |e: postgres::Error| SearchError::Prune(PruneError::Database(e));
        let request = |types: &[&str], from_ns, to_ns| PruneRequest {
            tenants: tenants.to_vec(),
            event_types: types.iter().map(|t| (*t).to_owned()).collect(),
            from_ns,
            to_ns,
            max_segments: self.limits.max_segments,
            public_ip: Some(ip),
        };
        let mut tx = client
            .build_transaction()
            .isolation_level(IsolationLevel::RepeatableRead)
            .read_only(true)
            .start()
            .map_err(db)?;
        let exact = prune_in(
            &mut tx,
            &request(&EXACT_EVENT_TYPES, window.from_ns, window.to_ns),
        )
        .map_err(SearchError::Prune)?;
        let sessions = prune_in(
            &mut tx,
            &request(&SESSION_EVENT_TYPES, session_from, session_to),
        )
        .map_err(SearchError::Prune)?;
        tx.commit().map_err(db)?;
        if exact.segments.len() + sessions.segments.len() > self.limits.max_segments as usize {
            return Err(SearchError::Prune(PruneError::TooManySegments {
                limit: self.limits.max_segments,
            }));
        }
        Ok((exact, sessions.segments))
    }

    /// Cuts the answer short when the time or the read limit is spent.
    fn out_of_budget(&self, answer: &mut SearchAnswer, deadline: Instant) -> bool {
        if Instant::now() >= deadline {
            answer.cut(Incomplete::Timeout);
            return true;
        }
        if answer.bytes_read >= self.limits.max_read_bytes {
            answer.cut(Incomplete::ReadLimit);
            return true;
        }
        false
    }

    fn unavailable(&self, answer: &mut SearchAnswer, e: Unavailable) {
        self.metrics.record_unavailable(&e.reason);
        answer.unavailable.push(e);
        answer.cut(Incomplete::SegmentUnavailable);
    }

    /// Reads every session record that matches the lookup in the session window, whole, up to `cap` records.
    fn session_records(
        &self,
        segments: &[SegmentRef],
        lookup: &Lookup,
        answer: &mut SearchAnswer,
        deadline: Instant,
        cap: usize,
    ) -> Vec<CanonicalEvent> {
        let mut records = Vec::new();
        for segment in segments {
            if self.out_of_budget(answer, deadline) {
                break;
            }
            let found = match self.session_segment(segment, lookup) {
                Ok(found) => found,
                Err(e) => {
                    self.unavailable(answer, e);
                    continue;
                }
            };
            answer.add(&found.cost);
            if records.len() + found.items.len() > cap {
                answer.cut(Incomplete::RowCap);
                break;
            }
            records.extend(found.items);
        }
        answer.session_records = records.len() as u64;
        records
    }

    /// Pairs the records and keeps the sessions active at some instant of the window.
    fn match_sessions(
        &self,
        records: &[CanonicalEvent],
        window: &Window,
        answer: &mut SearchAnswer,
        cap: usize,
    ) {
        let by_id: HashMap<&str, &CanonicalEvent> =
            records.iter().map(|e| (e.event_id.as_str(), e)).collect();
        for interval in pair(records).intervals {
            if !interval.active_during(window.from_ns, window.to_ns) {
                continue;
            }
            if answer.rows.len() + answer.sessions.len() >= cap {
                answer.cut(Incomplete::RowCap);
                break;
            }
            if let Some(session) = session_result(interval, &by_id) {
                answer.sessions.push(session);
            }
        }
        answer.sessions.sort_by(|a, b| {
            (
                a.start_ns,
                a.end_ns,
                a.create_ids.first(),
                a.delete_ids.first(),
            )
                .cmp(&(
                    b.start_ns,
                    b.end_ns,
                    b.create_ids.first(),
                    b.delete_ids.first(),
                ))
        });
    }

    fn search_segment(
        &self,
        segment: &SegmentRef,
        lookup: &Lookup,
    ) -> Result<SegmentFound<ResultRow>, Unavailable> {
        let file = self.root.open_segment(segment)?;
        let state = self.cache.get(&file)?;
        let found = lookup_segment(&file, &state, lookup)?;
        self.metrics.record_segment(&found);
        let mut out = SegmentFound::new(&found);
        if !found.rows.is_empty() {
            let read = read_output(&file, &state, &found.rows, lookup)
                .map_err(|reason| unavailable(segment, reason))?;
            out.cost.bytes_read += read.bytes;
            out.cost.excluded = read.excluded;
            out.items = read.items;
        }
        Ok(out)
    }

    fn session_segment(
        &self,
        segment: &SegmentRef,
        lookup: &Lookup,
    ) -> Result<SegmentFound<CanonicalEvent>, Unavailable> {
        let file = self.root.open_segment(segment)?;
        let state = self.cache.get(&file)?;
        let found = lookup_segment(&file, &state, lookup)?;
        self.metrics.record_segment(&found);
        let mut out = SegmentFound::new(&found);
        if !found.rows.is_empty() {
            let read = read_records(&file, &state, &found.rows, lookup)
                .map_err(|reason| unavailable(segment, reason))?;
            out.cost.bytes_read += read.bytes;
            out.cost.excluded = read.excluded;
            out.items = read.items;
        }
        Ok(out)
    }
}

/// One paired interval as an answer's session. `None` only if none of its records is at hand, which pairing never
/// gives.
fn session_result(
    interval: SessionInterval,
    by_id: &HashMap<&str, &CanonicalEvent>,
) -> Option<SessionResult> {
    let first = interval
        .create_ids
        .iter()
        .chain(&interval.delete_ids)
        .find_map(|id| by_id.get(id.as_str()))?;
    let ip = |text: &str| text.parse::<IpAddr>().ok();
    let port = |p: Option<u32>| p.and_then(|p| u16::try_from(p).ok());
    let raw_archive_refs = interval
        .create_ids
        .iter()
        .chain(&interval.delete_ids)
        .filter_map(|id| by_id.get(id.as_str()))
        .filter(|e| !e.raw_archive_ref.is_empty())
        .map(|e| e.raw_archive_ref.clone())
        .collect();
    Some(SessionResult {
        tenant_id: first.tenant_id.clone(),
        device_id: first.device_id.clone(),
        device_hostname: first.device_hostname.clone(),
        subscriber_ref: (!first.subscriber_ref.is_empty()).then(|| first.subscriber_ref.clone()),
        private_ip: ip(&first.private_ip),
        private_port: port(first.private_port),
        public_ip: ip(&first.public_ip),
        public_port: port(first.public_port),
        destination_ip: ip(&first.destination_ip),
        destination_port: port(first.destination_port),
        protocol: first.protocol,
        start_ns: interval.start_ns,
        end_ns: interval.end_ns,
        create_ids: interval.create_ids,
        delete_ids: interval.delete_ids,
        raw_archive_refs,
    })
}

impl SearchAnswer {
    fn add(&mut self, cost: &Cost) {
        self.segments_read += 1;
        self.row_groups_read += cost.row_groups_read;
        self.bytes_read += cost.bytes_read;
        self.index_fallback |= cost.fallback;
        self.excluded_rows += cost.excluded;
    }
}

/// What reading one segment cost.
struct Cost {
    row_groups_read: u64,
    bytes_read: u64,
    fallback: bool,
    excluded: u64,
}

/// What one segment gave: translation rows, or whole session records.
struct SegmentFound<T> {
    items: Vec<T>,
    cost: Cost,
}

impl<T> SegmentFound<T> {
    fn new(found: &crate::lookup::SegmentLookup) -> Self {
        Self {
            items: Vec::new(),
            cost: Cost {
                row_groups_read: found.cost.row_groups_read,
                bytes_read: found.cost.bytes_read,
                fallback: matches!(found.read_with, ReadWith::Statistics(_)),
                excluded: 0,
            },
        }
    }
}

/// What reading the matching rows gave.
struct Read<T> {
    items: Vec<T>,
    excluded: u64,
    bytes: u64,
}

/// The leaf columns with these names, in this order.
fn column_indexes(
    file: &SegmentFile,
    state: &PageIndexState,
    names: &[&str],
) -> Result<Vec<usize>, Reason> {
    let (metadata, _) = segment_metadata(file, state);
    let schema = metadata.file_metadata().schema_descr();
    names
        .iter()
        .map(|name| {
            schema
                .columns()
                .iter()
                .position(|column| column.path().string() == *name)
                .ok_or_else(|| Reason::BadFooter(format!("no column {name}")))
        })
        .collect()
}

/// Reads `rows` (in file order) of the given leaf columns, only the pages that hold them where their page locations
/// are known (whole column chunks otherwise), and gives each decoded batch to `each`. Every selected row must come
/// back. Returns the bytes read.
fn read_rows(
    file: &SegmentFile,
    state: &PageIndexState,
    rows: &[RowRef],
    columns: &[usize],
    mut each: impl FnMut(&RecordBatch) -> Result<(), Reason>,
) -> Result<u64, Reason> {
    let (metadata, _) = segment_metadata(file, state);
    let schema = metadata.file_metadata().schema_descr();
    let arrow = ArrowReaderMetadata::try_new(metadata.clone(), ArrowReaderOptions::new())
        .map_err(|e| Reason::BadFooter(e.to_string()))?;
    let projection = ProjectionMask::leaves(schema, columns.iter().copied());
    let (shared, file_length) = shared_file(file)?;
    let mut bytes = 0;
    let mut at = 0;
    while let Some(first) = rows.get(at) {
        let group = first.row_group;
        let end = rows[at..]
            .iter()
            .position(|r| r.row_group != group)
            .map_or(rows.len(), |n| at + n);
        let mut ranges: Vec<Range<usize>> = Vec::new();
        for r in &rows[at..end] {
            let row = usize::try_from(r.row).map_err(|_| Reason::BadData("row".to_owned()))?;
            push_range(&mut ranges, row..row + 1);
        }
        at = end;
        let total = usize::try_from(metadata.row_group(group).num_rows())
            .map_err(|_| Reason::BadFooter("negative row count".to_owned()))?;
        let mut planned = Vec::new();
        for c in columns {
            plan_column(&metadata, group, *c, total, &ranges, &mut planned)
                .map_err(|why| Reason::BadFooter(why.to_owned()))?;
        }
        let merged = merge(planned, MERGE_GAP_BYTES);
        let reader = Prefetched::read(&shared, file_length, &merged)?;
        bytes += merged.iter().map(|r| r.end - r.start).sum::<u64>();
        let unplanned = std::sync::Arc::clone(&reader.unplanned);
        let batches = ParquetRecordBatchReaderBuilder::new_with_metadata(reader, arrow.clone())
            .with_projection(projection.clone())
            .with_row_groups(vec![group])
            .with_row_selection(selection(&ranges, total))
            .with_row_selection_policy(RowSelectionPolicy::Selectors)
            .with_batch_size(BATCH_ROWS)
            .build()
            .map_err(|e| Reason::BadData(e.to_string()))?;
        let mut decoded = 0usize;
        for batch in batches {
            let batch = batch.map_err(|e| Reason::BadData(e.to_string()))?;
            decoded += batch.num_rows();
            each(&batch)?;
        }
        let selected: usize = ranges.iter().map(|r| r.end - r.start).sum();
        if decoded != selected {
            return Err(Reason::BadData(format!(
                "{decoded} rows decoded, {selected} selected"
            )));
        }
        bytes += unplanned.take().1;
    }
    Ok(bytes)
}

fn no_longer_matches() -> Reason {
    Reason::BadData("a matched row no longer matches when its output is read".to_owned())
}

/// Reads the output columns of `rows` and checks each row against the lookup again.
fn read_output(
    file: &SegmentFile,
    state: &PageIndexState,
    rows: &[RowRef],
    lookup: &Lookup,
) -> Result<Read<ResultRow>, Reason> {
    let columns = column_indexes(file, state, &OUTPUT_COLUMNS)?;
    let mut out = Read {
        items: Vec::with_capacity(rows.len()),
        excluded: 0,
        bytes: 0,
    };
    out.bytes = read_rows(file, state, rows, &columns, |batch| {
        let columns = OutputColumns::of(batch).map_err(Reason::BadData)?;
        for i in 0..batch.num_rows() {
            let row = columns.row(i, &file.segment.tenant_id);
            let same = lookup.matches(
                row.public_ip
                    .map(stored_ip)
                    .as_ref()
                    .map(<[u8; 16]>::as_slice),
                row.public_port,
                row.protocol,
                row.event_time_ns,
            );
            if !same {
                return Err(no_longer_matches());
            }
            if columns.flags.value(i) & ADMISSION_WOULD_QUARANTINE != 0 {
                out.excluded += 1;
            } else {
                out.items.push(row);
            }
        }
        Ok(())
    })?;
    Ok(out)
}

/// Reads `rows` whole, as canonical events, and checks each against the lookup again.
fn read_records(
    file: &SegmentFile,
    state: &PageIndexState,
    rows: &[RowRef],
    lookup: &Lookup,
) -> Result<Read<CanonicalEvent>, Reason> {
    let (metadata, _) = segment_metadata(file, state);
    let every: Vec<usize> = (0..metadata.file_metadata().schema_descr().num_columns()).collect();
    let mut out = Read {
        items: Vec::with_capacity(rows.len()),
        excluded: 0,
        bytes: 0,
    };
    out.bytes = read_rows(file, state, rows, &every, |batch| {
        for e in decode(batch).map_err(|e| Reason::BadData(e.to_string()))? {
            let ip = e.public_ip.parse::<IpAddr>().ok().map(stored_ip);
            let port = e.public_port.and_then(|p| u16::try_from(p).ok());
            let time = e.event_time_utc.as_ref().map(to_nanos);
            let same = time.is_some_and(|t| {
                lookup.matches(ip.as_ref().map(<[u8; 16]>::as_slice), port, e.protocol, t)
            });
            if !same {
                return Err(no_longer_matches());
            }
            if e.validation_flags
                .contains(&(ValidationFlag::AdmissionWouldQuarantine as i32))
            {
                out.excluded += 1;
            } else {
                out.items.push(e);
            }
        }
        Ok(())
    })?;
    Ok(out)
}

/// The output columns of a batch, by name and type.
struct OutputColumns<'a> {
    time: &'a TimestampNanosecondArray,
    device_id: &'a StringArray,
    device_hostname: &'a StringArray,
    subscriber: &'a StringArray,
    private_ip: &'a FixedSizeBinaryArray,
    private_port: &'a UInt16Array,
    public_ip: &'a FixedSizeBinaryArray,
    public_port: &'a UInt16Array,
    destination_ip: &'a FixedSizeBinaryArray,
    destination_port: &'a UInt16Array,
    protocol: &'a Int32Array,
    event_type: &'a Int32Array,
    raw_archive_ref: &'a StringArray,
    stream: &'a StringArray,
    position: &'a UInt64Array,
    flags: &'a UInt64Array,
}

impl<'a> OutputColumns<'a> {
    fn of(batch: &'a RecordBatch) -> Result<Self, String> {
        fn get<'b, T: 'static>(batch: &'b RecordBatch, name: &str) -> Result<&'b T, String> {
            batch
                .column_by_name(name)
                .and_then(|c| c.as_any().downcast_ref::<T>())
                .ok_or_else(|| format!("column {name} missing or of another type"))
        }
        Ok(Self {
            time: get(batch, "event_time_utc")?,
            device_id: get(batch, "device_id")?,
            device_hostname: get(batch, "device_hostname")?,
            subscriber: get(batch, "subscriber_ref")?,
            private_ip: get(batch, "private_ip")?,
            private_port: get(batch, "private_port")?,
            public_ip: get(batch, "public_ip")?,
            public_port: get(batch, "public_port")?,
            destination_ip: get(batch, "destination_ip")?,
            destination_port: get(batch, "destination_port")?,
            protocol: get(batch, "protocol")?,
            event_type: get(batch, "event_type")?,
            raw_archive_ref: get(batch, "raw_archive_ref")?,
            stream: get(batch, "ingest_stream")?,
            position: get(batch, "ingest_position")?,
            flags: get(batch, "validation_flags")?,
        })
    }

    fn row(&self, i: usize, tenant: &str) -> ResultRow {
        let text = |a: &StringArray| (!a.is_null(i)).then(|| a.value(i).to_owned());
        let ip =
            |a: &FixedSizeBinaryArray| (!a.is_null(i)).then(|| decode_ip(a.value(i))).flatten();
        let port = |a: &UInt16Array| (!a.is_null(i)).then(|| a.value(i));
        ResultRow {
            row_id: format!("{}@{}", self.stream.value(i), self.position.value(i)),
            tenant_id: tenant.to_owned(),
            event_time_ns: self.time.value(i),
            device_id: self.device_id.value(i).to_owned(),
            device_hostname: self.device_hostname.value(i).to_owned(),
            subscriber_ref: text(self.subscriber),
            private_ip: ip(self.private_ip),
            private_port: port(self.private_port),
            public_ip: ip(self.public_ip),
            public_port: port(self.public_port),
            destination_ip: ip(self.destination_ip),
            destination_port: port(self.destination_port),
            protocol: self.protocol.value(i),
            event_type: self.event_type.value(i),
            raw_archive_ref: text(self.raw_archive_ref),
        }
    }
}

/// Stored bytes back to an address: IPv4 mapped into IPv6 is IPv4, since the contract never stores mapped IPv6
/// (as the segment writer decodes it).
fn decode_ip(bytes: &[u8]) -> Option<IpAddr> {
    let octets: [u8; 16] = bytes.try_into().ok()?;
    let v6 = Ipv6Addr::from(octets);
    Some(v6.to_ipv4_mapped().map_or(IpAddr::V6(v6), IpAddr::V4))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stored_addresses_decode_back() {
        for text in ["192.0.2.1", "2001:db8::7"] {
            let ip: IpAddr = text
                .parse()
                .unwrap_or(IpAddr::V4(std::net::Ipv4Addr::UNSPECIFIED));
            assert_eq!(decode_ip(&stored_ip(ip)), Some(ip));
        }
        assert_eq!(decode_ip(&[1, 2, 3]), None);
    }

    #[test]
    fn limits_are_checked() {
        assert!(SearchLimits::default().validate().is_ok());
        for bad in [
            SearchLimits {
                max_tolerance_seconds: HARD_MAX_TOLERANCE_SECONDS + 1,
                ..SearchLimits::default()
            },
            SearchLimits {
                default_tolerance_seconds: 120,
                max_tolerance_seconds: 60,
                ..SearchLimits::default()
            },
            SearchLimits {
                timeout: HARD_MAX_TIMEOUT + Duration::from_secs(1),
                ..SearchLimits::default()
            },
            SearchLimits {
                timeout: Duration::ZERO,
                ..SearchLimits::default()
            },
            SearchLimits {
                max_rows: 0,
                ..SearchLimits::default()
            },
        ] {
            assert!(bad.validate().is_err(), "{bad:?}");
        }
    }

    #[test]
    fn reasons_have_names() {
        let names: Vec<_> = [
            Incomplete::Timeout,
            Incomplete::RowCap,
            Incomplete::ReadLimit,
            Incomplete::SegmentUnavailable,
        ]
        .iter()
        .map(|r| r.name())
        .collect();
        assert_eq!(
            names,
            ["timeout", "row_cap", "read_limit", "segment_unavailable"]
        );
    }
}
