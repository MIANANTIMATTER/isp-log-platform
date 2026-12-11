//! The exact lookup (Phase 2 part 2.3a1, ADR 0030): one public IP, port and protocol at a time, with a tolerance,
//! in the tenants the caller is authorized for, answered from the catalog, the page index and the segments.
//!
//! 1. **The request is checked:** TCP or UDP with a public port or an inclusive port range, or ICMP or ICMPv6 with
//!    none; IPv4 or IPv6; a tolerance up to the configured maximum (default ± 60 s); a row cap no larger than the
//!    service's; and the filters. The window is exactly the time ± the tolerance; it is never widened.
//! 2. **Catalog pruning** (part 2.1a) lists the tenants' `nat_translation` segments that can hold the window, and
//!    the `nat_session` and `nat_port_block` segments of the wider session window (part 2.3b), from one snapshot.
//! 3. **Each segment** is opened and checked (part 2.1b), its page index taken from the cache (part 2.2b2a), and
//!    its matching rows found (part 2.2b2b). A segment the scrub found changed is not opened at all: it is
//!    unavailable with `checksum_differs` until `isp-search` restarts (part 2.3b3, ADR 0030 owner decision 5).
//! 4. **The output columns of those rows only** are read, page by page through the checked page locations (whole
//!    column chunks on a fallback), and each row is checked again against the lookup. A row the monitor-mode
//!    admission check flagged (`VALIDATION_FLAG_ADMISSION_WOULD_QUARANTINE`) is not returned, only counted.
//! 5. **Sessions and port blocks** (part 2.3b, ADR 0016): their `CREATE` and `DELETE` records are read from the window
//!    widened by the maximum session length, paired, and kept when active at some instant of the window. A port
//!    block matches when the asked port or range overlaps the block; it may log no protocol, and then matches every
//!    protocol with ports. ICMP has no ports, so it matches no port block.
//! 6. **Filters** (part 2.3b2: destination, subscriber such as the PPPoE user, private IP and port, router) apply to
//!    rows, sessions and port blocks alike. A record that does not log a filtered field does not match it.
//! 7. **The answer states** the window and tolerance, the catalog snapshot, segments considered and read, row
//!    groups and bytes read, whether the page index was missing or failed for any segment, and whether it is
//!    complete. When not, it says why: `timeout`, `row_cap`, `read_limit`, `segment_unavailable`. A cut-short
//!    answer is never complete, and an unavailable segment is listed, never skipped silently.
//!
//! There is no query engine: the owner decided on 11 Dec 2026 to read Parquet directly, as the lookup path does,
//! instead of DataFusion (ADR 0030). The row cap, the per-search read limit and systemd's `MemoryMax` bound what a
//! search holds. Each row carries its event id, `<ingest_stream>@<ingest_position>` (ADR 0008), as its stable row
//! id (owner, 11 Dec 2026).

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::net::{IpAddr, Ipv6Addr};
use std::ops::Range;
use std::sync::{PoisonError, RwLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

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
use crate::scrub::{ScrubLimits, ScrubPass, scrub_pass};
use crate::segment_file::{DataRoot, Reason, SegmentFile, Unavailable, unavailable};
use crate::sessions::{SessionInterval, pair};

/// The event types an exact lookup reads rows from. Sessions and port blocks are matched by their intervals.
pub const EXACT_EVENT_TYPES: [&str; 1] = ["nat_translation"];
/// `canonical.v1.Protocol`: the protocols with ports.
pub const TCP: i32 = 1;
/// See [`TCP`].
pub const UDP: i32 = 2;
/// `canonical.v1.Protocol`: the protocols without ports (part 2.3b2).
pub const ICMP: i32 = 3;
/// See [`ICMP`].
pub const ICMPV6: i32 = 4;
/// The event types matched as port blocks (ADR 0016): allocation and release records, paired at search time.
pub const PORT_BLOCK_EVENT_TYPES: [&str; 1] = ["nat_port_block"];
/// The longest subscriber reference or router id a filter may give: the schema's text limit.
pub const MAX_FILTER_TEXT_BYTES: usize = 256;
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
    /// Public IP, IPv4 or IPv6.
    pub public_ip: IpAddr,
    /// Public ports, inclusive: `(p, p)` for one port. Required for TCP and UDP, absent for ICMP and ICMPv6.
    pub public_ports: Option<(u16, u16)>,
    /// [`TCP`], [`UDP`], [`ICMP`] or [`ICMPV6`].
    pub protocol: i32,
    /// The time asked about, in nanoseconds since the epoch.
    pub time_ns: i64,
    /// ± seconds; the service's default when absent.
    pub tolerance_seconds: Option<u32>,
    /// Rows wanted, at most the service's cap; the cap when absent.
    pub max_rows: Option<u32>,
    /// Filters on what is found; none by default.
    pub filters: Filters,
}

/// Filters on the rows, sessions and port blocks a lookup finds (part 2.3b2). Every filter given must hold; a record
/// that does not log the field does not match it, so a destination filter leaves no port block (blocks log none).
/// Values are compared exactly: text byte for byte, addresses after IPv4-mapped IPv6 is made IPv4.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Filters {
    /// Destination address.
    pub destination_ip: Option<IpAddr>,
    /// Destination port.
    pub destination_port: Option<u16>,
    /// The subscriber reference, such as the PPPoE user name.
    pub subscriber_ref: Option<String>,
    /// Private (inside) address.
    pub private_ip: Option<IpAddr>,
    /// Private port.
    pub private_port: Option<u16>,
    /// The router: its inventory id.
    pub device_id: Option<String>,
}

/// The values a filter looks at, of one row, session or port block.
#[derive(Debug, Clone, Copy)]
struct Fields<'a> {
    destination_ip: Option<IpAddr>,
    destination_port: Option<u16>,
    subscriber_ref: Option<&'a str>,
    private_ip: Option<IpAddr>,
    private_port: Option<u16>,
    device_id: &'a str,
}

impl Filters {
    /// Checks the filters of a request for `protocol`. The reasons never repeat a value.
    ///
    /// # Errors
    /// What is wrong.
    pub fn validate(&self, protocol: i32) -> Result<(), String> {
        let ports_without = protocol == ICMP || protocol == ICMPV6;
        if ports_without && (self.private_port.is_some() || self.destination_port.is_some()) {
            return Err("ICMP has no ports to filter on".to_owned());
        }
        for (name, text) in [
            ("subscriber_ref", &self.subscriber_ref),
            ("device_id", &self.device_id),
        ] {
            if text
                .as_ref()
                .is_some_and(|t| t.is_empty() || t.len() > MAX_FILTER_TEXT_BYTES)
            {
                return Err(format!(
                    "{name} must be from 1 to {MAX_FILTER_TEXT_BYTES} bytes"
                ));
            }
        }
        Ok(())
    }

    fn pass(&self, v: &Fields<'_>) -> bool {
        let ip = |want: Option<IpAddr>, got: Option<IpAddr>| {
            want.is_none_or(|w| got.map(|g| g.to_canonical()) == Some(w.to_canonical()))
        };
        let same = |want: Option<u16>, got: Option<u16>| want.is_none_or(|w| got == Some(w));
        ip(self.destination_ip, v.destination_ip)
            && same(self.destination_port, v.destination_port)
            && ip(self.private_ip, v.private_ip)
            && same(self.private_port, v.private_port)
            && self
                .subscriber_ref
                .as_deref()
                .is_none_or(|w| v.subscriber_ref == Some(w))
            && self.device_id.as_deref().is_none_or(|w| v.device_id == w)
    }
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
    /// Every reason, in metrics order.
    pub const ALL: [Self; 4] = [
        Self::Timeout,
        Self::RowCap,
        Self::ReadLimit,
        Self::SegmentUnavailable,
    ];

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

/// One session or port block of an answer: its `CREATE` and `DELETE` records paired by `sessions::pair` (parts
/// 2.3b1 and 2.3b2).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionResult {
    /// The tenant.
    pub tenant_id: String,
    /// The device that logged it.
    pub device_id: String,
    /// The device's hostname.
    pub device_hostname: String,
    /// The subscriber reference (the BNG username), when logged: the first of its records that has one.
    pub subscriber_ref: Option<String>,
    /// The private (inside) address.
    pub private_ip: Option<IpAddr>,
    /// The private port.
    pub private_port: Option<u16>,
    /// The public (translated) address.
    pub public_ip: Option<IpAddr>,
    /// The public port; none for a port block or ICMP.
    pub public_port: Option<u16>,
    /// A port block's first port.
    pub public_port_start: Option<u16>,
    /// A port block's last port.
    pub public_port_end: Option<u16>,
    /// The destination address.
    pub destination_ip: Option<IpAddr>,
    /// The destination port.
    pub destination_port: Option<u16>,
    /// `canonical.v1.Protocol`; 0 for a port block that logs none.
    pub protocol: i32,
    /// A vendor's ICMP query ids (`(extension key, value)`, sorted), which tell ICMP sessions apart.
    pub query_ids: Vec<(String, String)>,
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
    /// Port blocks active at some instant of the window, sorted as the sessions (part 2.3b2). None for ICMP.
    pub port_blocks: Vec<SessionResult>,
    /// Port-block records read and paired: those of the address whose block holds an asked port.
    pub port_block_records: u64,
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

/// The search side of `isp-search`: the data root, the page-index cache, the metrics, the limits and the segments
/// the scrub found changed. Shared by every request.
pub struct Searcher {
    root: DataRoot,
    cache: PageIndexCache,
    metrics: SearchMetrics,
    limits: SearchLimits,
    /// Segment ids whose whole file no longer matches the catalog's SHA-256, found by the scrub. Never read again
    /// by this process (ADR 0030, owner decision 5); held in memory only, as `isp-search` cannot write the catalog.
    changed: RwLock<HashSet<String>>,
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
            changed: RwLock::new(HashSet::new()),
        })
    }

    /// Stops reading a segment whose contents the scrub found changed. Returns whether it is new.
    pub fn mark_changed(&self, segment_id: &str) -> bool {
        let mut changed = self.changed.write().unwrap_or_else(PoisonError::into_inner);
        let new = changed.insert(segment_id.to_owned());
        self.metrics.set_segments_changed(changed.len() as u64);
        new
    }

    /// Whether the scrub found this segment changed.
    #[must_use]
    pub fn is_changed(&self, segment_id: &str) -> bool {
        self.changed
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .contains(segment_id)
    }

    /// Runs one scrub pass over the data root (part 2.2b3) as `client`, marks every segment it finds changed at
    /// once, calls `newly_changed` for each one not marked before (so the service can log it then), and records the
    /// pass in the metrics.
    ///
    /// # Errors
    /// The catalog query failed.
    pub fn scrub(
        &self,
        client: &mut Client,
        resume_after: Option<&str>,
        limits: &ScrubLimits,
        stop: &dyn Fn() -> bool,
        newly_changed: &dyn Fn(&SegmentRef),
    ) -> Result<ScrubPass, postgres::Error> {
        let pass = scrub_pass(client, &self.root, resume_after, limits, stop, &|segment| {
            if self.mark_changed(&segment.segment_id) {
                newly_changed(segment);
            }
        })?;
        let ended = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| i64::try_from(d.as_secs()).unwrap_or(i64::MAX));
        self.metrics.record_scrub(&pass, ended);
        Ok(pass)
    }

    /// Refuses a segment the scrub found changed, before anything is opened.
    fn refuse_changed(&self, segment: &SegmentRef) -> Result<(), Unavailable> {
        if self.is_changed(&segment.segment_id) {
            Err(unavailable(segment, Reason::ChecksumDiffers))
        } else {
            Ok(())
        }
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
        match (request.protocol, request.public_ports) {
            (TCP | UDP, None) => return invalid("TCP and UDP need a public port or port range"),
            (TCP | UDP, Some((from, to))) if from > to => {
                return invalid("the port range is empty");
            }
            (ICMP | ICMPV6, Some(_)) => return invalid("ICMP has no ports"),
            (TCP | UDP | ICMP | ICMPV6, _) => {}
            _ => return invalid("protocol must be TCP, UDP, ICMP or ICMPv6"),
        }
        request
            .filters
            .validate(request.protocol)
            .map_err(SearchError::Invalid)?;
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

    /// Runs an exact lookup: translation rows in the window, and sessions and port blocks active at some instant of
    /// it, all passing the filters.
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
        let with_blocks = request.protocol == TCP || request.protocol == UDP;
        let (pruned, session_segments, block_segments) = self
            .prune_all(
                client,
                &request.tenants,
                &window,
                ip,
                (session_from, session_to),
                with_blocks,
            )
            .inspect_err(|e| {
                if matches!(e, SearchError::Prune(PruneError::TooManySegments { .. })) {
                    self.metrics.record_too_many_segments();
                }
            })?;
        self.metrics.record_search();
        let lookup = Lookup {
            public_ip: ip,
            ports: request.public_ports,
            protocol: request.protocol,
            or_unspecified_protocol: false,
            from_ns: window.from_ns,
            to_ns: window.to_ns,
        };
        let mut answer = SearchAnswer {
            from_ns: window.from_ns,
            to_ns: window.to_ns,
            tolerance_seconds: window.tolerance_seconds,
            snapshot_micros: pruned.snapshot_micros,
            segments_considered: (pruned.segments.len()
                + session_segments.len()
                + block_segments.len()) as u64,
            segments_read: 0,
            row_groups_read: 0,
            bytes_read: 0,
            rows: Vec::new(),
            sessions: Vec::new(),
            session_read_from_ns: session_from,
            session_read_to_ns: session_to,
            max_session_seconds: self.limits.max_session_seconds,
            session_records: 0,
            port_blocks: Vec::new(),
            port_block_records: 0,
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
            let found = match self.search_segment(segment, &lookup, &request.filters) {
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
        let session_lookup = Lookup {
            from_ns: session_from,
            to_ns: session_to,
            ..lookup
        };
        if !stopped {
            let records = self.records(
                &session_segments,
                &session_lookup,
                |_| true,
                &mut answer,
                deadline,
                cap,
            );
            answer.session_records = records.len() as u64;
            answer.sessions =
                self.match_intervals(&records, &window, &request.filters, &mut answer, cap);
        }
        if !stopped && with_blocks {
            // A block record has no public port and may have no protocol: the port is tested on its block.
            let block_lookup = Lookup {
                ports: None,
                or_unspecified_protocol: true,
                ..session_lookup
            };
            let asked = request.public_ports.unwrap_or((0, u16::MAX));
            let records = self.records(
                &block_segments,
                &block_lookup,
                |e| block_holds(e, asked),
                &mut answer,
                deadline,
                cap,
            );
            answer.port_block_records = records.len() as u64;
            answer.port_blocks =
                self.match_intervals(&records, &window, &request.filters, &mut answer, cap);
        }
        answer
            .rows
            .sort_by(|a, b| (a.event_time_ns, &a.row_id).cmp(&(b.event_time_ns, &b.row_id)));
        answer.seconds = started.elapsed().as_secs_f64();
        self.metrics.record_answer(&answer);
        Ok(answer)
    }

    /// Prunes translation segments for the window, and session and (for TCP and UDP) port-block segments for the
    /// wider session window, in one catalog snapshot; together they must stay within the segment limit.
    fn prune_all(
        &self,
        client: &mut Client,
        tenants: &[String],
        window: &Window,
        ip: [u8; 16],
        (session_from, session_to): (i64, i64),
        with_blocks: bool,
    ) -> Result<(Pruned, Vec<SegmentRef>, Vec<SegmentRef>), SearchError> {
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
        let blocks = if with_blocks {
            prune_in(
                &mut tx,
                &request(&PORT_BLOCK_EVENT_TYPES, session_from, session_to),
            )
            .map_err(SearchError::Prune)?
            .segments
        } else {
            Vec::new()
        };
        tx.commit().map_err(db)?;
        if exact.segments.len() + sessions.segments.len() + blocks.len()
            > self.limits.max_segments as usize
        {
            return Err(SearchError::Prune(PruneError::TooManySegments {
                limit: self.limits.max_segments,
            }));
        }
        Ok((exact, sessions.segments, blocks))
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

    /// Reads every record that matches the lookup and `keep` in the session window, whole, up to `cap` records.
    fn records(
        &self,
        segments: &[SegmentRef],
        lookup: &Lookup,
        keep: impl Fn(&CanonicalEvent) -> bool + Copy,
        answer: &mut SearchAnswer,
        deadline: Instant,
        cap: usize,
    ) -> Vec<CanonicalEvent> {
        let mut records = Vec::new();
        for segment in segments {
            if self.out_of_budget(answer, deadline) {
                break;
            }
            let found = match self.record_segment(segment, lookup, keep) {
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
        records
    }

    /// Pairs the records and keeps the intervals active at some instant of the window that pass the filters, within
    /// the row cap (rows, sessions and port blocks together), sorted by start (unknown first), end, then first ids.
    fn match_intervals(
        &self,
        records: &[CanonicalEvent],
        window: &Window,
        filters: &Filters,
        answer: &mut SearchAnswer,
        cap: usize,
    ) -> Vec<SessionResult> {
        let by_id: HashMap<&str, &CanonicalEvent> =
            records.iter().map(|e| (e.event_id.as_str(), e)).collect();
        let mut out = Vec::new();
        for interval in pair(records).intervals {
            if !interval.active_during(window.from_ns, window.to_ns) {
                continue;
            }
            let Some(found) = session_result(interval, &by_id) else {
                continue;
            };
            if !filters.pass(&found.fields()) {
                continue;
            }
            if answer.rows.len() + answer.sessions.len() + answer.port_blocks.len() + out.len()
                >= cap
            {
                answer.cut(Incomplete::RowCap);
                break;
            }
            out.push(found);
        }
        out.sort_by(|a, b| {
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
        out
    }

    fn search_segment(
        &self,
        segment: &SegmentRef,
        lookup: &Lookup,
        filters: &Filters,
    ) -> Result<SegmentFound<ResultRow>, Unavailable> {
        self.refuse_changed(segment)?;
        let file = self.root.open_segment(segment)?;
        let state = self.cache.get(&file)?;
        let found = lookup_segment(&file, &state, lookup)?;
        self.metrics.record_segment(&found);
        let mut out = SegmentFound::new(&found);
        if !found.rows.is_empty() {
            let read = read_output(&file, &state, &found.rows, lookup, filters)
                .map_err(|reason| unavailable(segment, reason))?;
            out.cost.bytes_read += read.bytes;
            out.cost.excluded = read.excluded;
            out.items = read.items;
        }
        Ok(out)
    }

    fn record_segment(
        &self,
        segment: &SegmentRef,
        lookup: &Lookup,
        keep: impl Fn(&CanonicalEvent) -> bool,
    ) -> Result<SegmentFound<CanonicalEvent>, Unavailable> {
        self.refuse_changed(segment)?;
        let file = self.root.open_segment(segment)?;
        let state = self.cache.get(&file)?;
        let found = lookup_segment(&file, &state, lookup)?;
        self.metrics.record_segment(&found);
        let mut out = SegmentFound::new(&found);
        if !found.rows.is_empty() {
            let read = read_records(&file, &state, &found.rows, lookup, keep)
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
    let records: Vec<&CanonicalEvent> = interval
        .create_ids
        .iter()
        .chain(&interval.delete_ids)
        .filter_map(|id| by_id.get(id.as_str()).copied())
        .collect();
    let raw_archive_refs = records
        .iter()
        .filter(|e| !e.raw_archive_ref.is_empty())
        .map(|e| e.raw_archive_ref.clone())
        .collect();
    let subscriber_ref = records
        .iter()
        .find(|e| !e.subscriber_ref.is_empty())
        .map(|e| e.subscriber_ref.clone());
    Some(SessionResult {
        tenant_id: first.tenant_id.clone(),
        device_id: first.device_id.clone(),
        device_hostname: first.device_hostname.clone(),
        subscriber_ref,
        private_ip: ip(&first.private_ip),
        private_port: port(first.private_port),
        public_ip: ip(&first.public_ip),
        public_port: port(first.public_port),
        public_port_start: port(first.public_port_start),
        public_port_end: port(first.public_port_end),
        destination_ip: ip(&first.destination_ip),
        destination_port: port(first.destination_port),
        protocol: first.protocol,
        query_ids: interval.key.query_ids.clone(),
        start_ns: interval.start_ns,
        end_ns: interval.end_ns,
        create_ids: interval.create_ids,
        delete_ids: interval.delete_ids,
        raw_archive_refs,
    })
}

/// Whether a port-block record's block holds a port of `asked` (inclusive). A record missing a bound is kept: an
/// unknown bound is unbounded, as for session times.
fn block_holds(e: &CanonicalEvent, (from, to): (u16, u16)) -> bool {
    e.public_port_start
        .is_none_or(|start| start <= u32::from(to))
        && e.public_port_end.is_none_or(|end| end >= u32::from(from))
}

impl ResultRow {
    fn fields(&self) -> Fields<'_> {
        Fields {
            destination_ip: self.destination_ip,
            destination_port: self.destination_port,
            subscriber_ref: self.subscriber_ref.as_deref(),
            private_ip: self.private_ip,
            private_port: self.private_port,
            device_id: &self.device_id,
        }
    }
}

impl SessionResult {
    fn fields(&self) -> Fields<'_> {
        Fields {
            destination_ip: self.destination_ip,
            destination_port: self.destination_port,
            subscriber_ref: self.subscriber_ref.as_deref(),
            private_ip: self.private_ip,
            private_port: self.private_port,
            device_id: &self.device_id,
        }
    }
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

/// Reads the output columns of `rows`, checks each row against the lookup again, and keeps those the filters pass.
fn read_output(
    file: &SegmentFile,
    state: &PageIndexState,
    rows: &[RowRef],
    lookup: &Lookup,
    filters: &Filters,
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
            if !filters.pass(&row.fields()) {
                continue;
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

/// Reads `rows` whole, as canonical events, checks each against the lookup again, and keeps those `keep` passes.
fn read_records(
    file: &SegmentFile,
    state: &PageIndexState,
    rows: &[RowRef],
    lookup: &Lookup,
    keep: impl Fn(&CanonicalEvent) -> bool,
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
            if !keep(&e) {
                continue;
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
#[allow(clippy::expect_used)]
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

    fn searcher() -> Searcher {
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
        Searcher::new(
            DataRoot::open(dir, crate::DEFAULT_MAX_FOOTER_BYTES).expect("root"),
            CacheLimits::default(),
            SearchLimits::default(),
        )
        .expect("searcher")
    }

    fn request(protocol: i32, ports: Option<(u16, u16)>) -> ExactLookup {
        ExactLookup {
            tenants: vec!["tenant-a".to_owned()],
            public_ip: "2001:db8::7".parse().expect("address"),
            public_ports: ports,
            protocol,
            time_ns: 1_795_029_600 * NANOS,
            tolerance_seconds: None,
            max_rows: None,
            filters: Filters::default(),
        }
    }

    #[test]
    fn ports_protocols_and_filters_are_checked() {
        let search = searcher();
        for good in [
            request(TCP, Some((1024, 1024))),
            request(UDP, Some((0, u16::MAX))),
            request(ICMP, None),
            request(ICMPV6, None),
            ExactLookup {
                filters: Filters {
                    destination_ip: Some("192.0.2.1".parse().expect("address")),
                    destination_port: Some(443),
                    subscriber_ref: Some("user.Example01".to_owned()),
                    private_ip: Some("10.0.0.1".parse().expect("address")),
                    private_port: Some(40_000),
                    device_id: Some("bng-1".to_owned()),
                },
                ..request(TCP, Some((1, 2)))
            },
        ] {
            assert!(search.window(&good).is_ok(), "{good:?}");
        }
        let long = "x".repeat(MAX_FILTER_TEXT_BYTES + 1);
        for (bad, why) in [
            (request(TCP, None), "TCP and UDP need"),
            (request(UDP, Some((2, 1))), "port range is empty"),
            (request(ICMP, Some((1, 1))), "ICMP has no ports"),
            (request(0, None), "protocol must be"),
            (request(5, Some((1, 1))), "protocol must be"),
            (
                ExactLookup {
                    filters: Filters {
                        private_port: Some(1),
                        ..Filters::default()
                    },
                    ..request(ICMP, None)
                },
                "ICMP has no ports to filter on",
            ),
            (
                ExactLookup {
                    filters: Filters {
                        subscriber_ref: Some(String::new()),
                        ..Filters::default()
                    },
                    ..request(TCP, Some((1, 1)))
                },
                "subscriber_ref must be",
            ),
            (
                ExactLookup {
                    filters: Filters {
                        device_id: Some(long.clone()),
                        ..Filters::default()
                    },
                    ..request(TCP, Some((1, 1)))
                },
                "device_id must be",
            ),
        ] {
            let got = search.window(&bad);
            assert!(
                matches!(&got, Err(SearchError::Invalid(text)) if text.contains(why)),
                "{bad:?}: {got:?}"
            );
        }
    }

    #[test]
    fn filters_compare_exactly_and_need_the_field() {
        let fields = Fields {
            destination_ip: Some("192.0.2.1".parse().expect("address")),
            destination_port: Some(443),
            subscriber_ref: Some("user.Example01"),
            private_ip: Some("10.0.0.1".parse().expect("address")),
            private_port: Some(40_000),
            device_id: "bng-1",
        };
        assert!(Filters::default().pass(&fields));
        let mapped = Filters {
            destination_ip: Some("::ffff:192.0.2.1".parse().expect("address")),
            ..Filters::default()
        };
        assert!(mapped.pass(&fields), "IPv4-mapped IPv6 is the IPv4 address");
        for no in [
            Filters {
                destination_port: Some(80),
                ..Filters::default()
            },
            Filters {
                subscriber_ref: Some("USER.Example01".to_owned()),
                ..Filters::default()
            },
            Filters {
                private_ip: Some("10.0.0.2".parse().expect("address")),
                ..Filters::default()
            },
            Filters {
                device_id: Some("bng-2".to_owned()),
                ..Filters::default()
            },
        ] {
            assert!(!no.pass(&fields), "{no:?}");
        }
        let unlogged = Fields {
            destination_ip: None,
            destination_port: None,
            subscriber_ref: None,
            ..fields
        };
        for need in [
            Filters {
                destination_ip: Some("192.0.2.1".parse().expect("address")),
                ..Filters::default()
            },
            Filters {
                subscriber_ref: Some("user.Example01".to_owned()),
                ..Filters::default()
            },
        ] {
            assert!(!need.pass(&unlogged), "{need:?}");
        }
    }

    #[test]
    fn a_block_holds_the_ports_it_overlaps() {
        let mut e = CanonicalEvent {
            public_port_start: Some(1024),
            public_port_end: Some(2047),
            ..CanonicalEvent::default()
        };
        assert!(block_holds(&e, (1024, 1024)));
        assert!(block_holds(&e, (2047, 2047)));
        assert!(block_holds(&e, (2000, 3000)));
        assert!(!block_holds(&e, (2048, 2048)));
        assert!(!block_holds(&e, (0, 1023)));
        e.public_port_end = None;
        assert!(
            block_holds(&e, (60_000, 60_000)),
            "an unknown bound is unbounded"
        );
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
