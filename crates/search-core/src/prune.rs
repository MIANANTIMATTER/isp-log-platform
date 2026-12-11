//! Catalog pruning (Phase 2 part 2.1a, ADR 0030 item 4).
//!
//! A segment is returned when its event-time bounds overlap the requested window, both ends inclusive. Every
//! segment's events span less than its window, and windows are at most 15 minutes (catalog: `window_minutes IN
//! (1, 5, 15)`; migration 13: span < window). So a segment that ends at or after `from` starts after
//! `from - 15 min`, and the query bounds the index on `event_time_min_ns` from both sides. That keeps the scan to
//! the segments near the window, however long the retention is, and never drops one that overlaps.

use std::fmt;

use postgres::types::{FromSql, Type};
use postgres::{Client, GenericClient, IsolationLevel};

/// The longest event-time window a segment can have, in nanoseconds.
pub const LONGEST_WINDOW_NS: i64 = 15 * 60 * 1_000_000_000;
/// Most tenants in one request.
pub const MAX_TENANTS: usize = 64;
/// Most event types in one request.
pub const MAX_EVENT_TYPES: usize = 16;
/// The largest `max_segments` a caller may ask for.
pub const MAX_SEGMENTS: u32 = 1_000_000;

/// The pruning query. Read only through the searchable view (published segments, never the self-test tenant).
/// `$3` is `from - LONGEST_WINDOW_NS`: implied by the overlap and the span constraint, it bounds the index scan.
/// The columns of a [`SegmentRef`], in the order [`segment_ref`] reads them.
macro_rules! segment_columns {
    () => {
        "segment_id::text, tenant_id, event_type, relative_path, schema_version,
        segment_format_version, extract(epoch FROM window_start)::bigint, window_minutes, is_late,
        event_time_min_ns, event_time_max_ns, size_bytes, row_count, row_groups, sha256, codec,
        page_index_offset, page_index_length, page_index_sha256"
    };
}
pub(crate) use segment_columns;

const PRUNE_SQL: &str = concat!(
    "SELECT ",
    segment_columns!(),
    "
    FROM isp_catalog.searchable_segments
    WHERE tenant_id = ANY($1) AND event_type = ANY($2)
      AND event_time_min_ns >= $3 AND event_time_min_ns <= $4
      AND event_time_max_ns >= $5
      AND ($7::bytea IS NULL OR NOT EXISTS (
            SELECT 1 FROM isp_catalog.searchable_segment_ip_ranges AS r
            WHERE r.segment_id = searchable_segments.segment_id AND r.ip_column = 'public_ip'
              AND ($7::bytea < r.min_ip OR $7::bytea > r.max_ip)))
    ORDER BY event_time_min_ns, relative_path
    LIMIT $6"
);

/// What to prune for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PruneRequest {
    /// Tenants the caller is authorized for. `isp-api` decides this; pruning only filters by it.
    pub tenants: Vec<String>,
    /// Event types, as the catalog names them, for example `nat_translation`.
    pub event_types: Vec<String>,
    /// First nanosecond of the window, UTC, inclusive.
    pub from_ns: i64,
    /// Last nanosecond of the window, UTC, inclusive.
    pub to_ns: i64,
    /// More matching segments than this is an error, never a silently shorter list.
    pub max_segments: u32,
    /// When given (as stored: IPv6, or IPv4 mapped into IPv6), a segment whose catalogued `public_ip` range cannot
    /// hold it is left out (part 2.3b1). A segment with no such range is kept: no range is never "no match"
    /// (`docs/schema/catalog-v1.md`).
    pub public_ip: Option<[u8; 16]>,
}

/// One searchable segment, as the catalog describes it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SegmentRef {
    /// Catalog id.
    pub segment_id: String,
    /// Tenant.
    pub tenant_id: String,
    /// Event type.
    pub event_type: String,
    /// Path under the data root. Not yet checked against the disk (part 2.1b).
    pub relative_path: String,
    /// Canonical schema version of its rows.
    pub schema_version: i32,
    /// Segment format version.
    pub segment_format_version: i32,
    /// Start of its event-time window, seconds since the epoch.
    pub window_start_seconds: i64,
    /// Length of its window.
    pub window_minutes: i16,
    /// True for a segment of rows that arrived after their window closed.
    pub is_late: bool,
    /// Earliest event time in it.
    pub event_time_min_ns: i64,
    /// Latest event time in it.
    pub event_time_max_ns: i64,
    /// File size in bytes.
    pub size_bytes: i64,
    /// Rows in it.
    pub row_count: i64,
    /// Row groups in it.
    pub row_groups: i32,
    /// SHA-256 of the file.
    pub sha256: String,
    /// Compression codec.
    pub codec: String,
    /// The page-index region and its SHA-256 (ADR 0012, step 5); `None` for a segment written before part 2.2b,
    /// which is then read with row-group statistics only (owner, 10 Dec 2026, decision B).
    pub page_index: Option<PageIndexRef>,
}

/// Where a segment's page index is and what its bytes hash to, as the catalog recorded it at publication.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PageIndexRef {
    /// First byte of the region in the file.
    pub offset: i64,
    /// Length of the region in bytes.
    pub length: i64,
    /// SHA-256 of the region, lowercase hex.
    pub sha256: String,
}

/// The answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Pruned {
    /// The snapshot's time: the start of its transaction, in microseconds since the epoch. Everything registered
    /// before it is in the list (if it matches); a segment registered later may be missing.
    pub snapshot_micros: i64,
    /// Matching segments, by earliest event time, then path.
    pub segments: Vec<SegmentRef>,
}

/// Why pruning gave no list.
#[derive(Debug)]
pub enum PruneError {
    /// The request is not valid.
    Invalid(String),
    /// More segments match than the request allows. Narrow the window, or raise the limit.
    TooManySegments {
        /// The request's limit.
        limit: u32,
    },
    /// The catalog could not be read.
    Database(postgres::Error),
}

impl fmt::Display for PruneError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Invalid(message) => write!(f, "invalid request: {message}"),
            Self::TooManySegments { limit } => {
                write!(f, "more than {limit} segments match; narrow the window")
            }
            Self::Database(error) => write!(f, "catalog error: {error}"),
        }
    }
}

impl std::error::Error for PruneError {}

impl From<postgres::Error> for PruneError {
    fn from(error: postgres::Error) -> Self {
        Self::Database(error)
    }
}

/// The catalog's own rule for tenant ids (migration 1). The self-test tenant (`_selftest`) does not match it: it is
/// never searched through here.
fn valid_tenant(id: &str) -> bool {
    let bytes = id.as_bytes();
    (1..=63).contains(&bytes.len())
        && (bytes[0].is_ascii_lowercase() || bytes[0].is_ascii_digit())
        && bytes
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b"._-".contains(b))
}

/// The catalog's rule for event types: `^[a-z0-9_]{1,64}$`.
fn valid_event_type(name: &str) -> bool {
    (1..=64).contains(&name.len())
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
}

/// Checks a request without touching the catalog.
///
/// # Errors
/// `Invalid` with the reason.
pub fn validate(request: &PruneRequest) -> Result<(), PruneError> {
    let invalid = |message: String| Err(PruneError::Invalid(message));
    if request.tenants.is_empty() || request.tenants.len() > MAX_TENANTS {
        return invalid(format!("between 1 and {MAX_TENANTS} tenants are needed"));
    }
    if let Some(bad) = request.tenants.iter().find(|t| !valid_tenant(t)) {
        return invalid(format!("{bad:?} is not a searchable tenant id"));
    }
    if request.event_types.is_empty() || request.event_types.len() > MAX_EVENT_TYPES {
        return invalid(format!(
            "between 1 and {MAX_EVENT_TYPES} event types are needed"
        ));
    }
    if let Some(bad) = request.event_types.iter().find(|t| !valid_event_type(t)) {
        return invalid(format!("{bad:?} is not an event type"));
    }
    if request.from_ns > request.to_ns {
        return invalid("the window ends before it starts".to_owned());
    }
    if request.max_segments == 0 || request.max_segments > MAX_SEGMENTS {
        return invalid(format!("max_segments must be between 1 and {MAX_SEGMENTS}"));
    }
    Ok(())
}

/// Prunes in a read-only snapshot of its own.
///
/// # Errors
/// `Invalid` before any query, `TooManySegments`, or `Database`.
pub fn prune(client: &mut Client, request: &PruneRequest) -> Result<Pruned, PruneError> {
    validate(request)?;
    let mut tx = client
        .build_transaction()
        .isolation_level(IsolationLevel::RepeatableRead)
        .read_only(true)
        .start()?;
    let pruned = prune_in(&mut tx, request)?;
    tx.commit()?;
    Ok(pruned)
}

/// Prunes inside the caller's transaction. In a `REPEATABLE READ` transaction, several calls see one snapshot, so a
/// segment registered meanwhile is in none of them.
///
/// # Errors
/// `Invalid` before any query, `TooManySegments`, or `Database`.
pub fn prune_in(
    client: &mut impl GenericClient,
    request: &PruneRequest,
) -> Result<Pruned, PruneError> {
    validate(request)?;
    let snapshot_micros: i64 = client
        .query_one(
            "SELECT (extract(epoch FROM transaction_timestamp()) * 1000000)::bigint",
            &[],
        )?
        .get(0);
    let lower = request.from_ns.saturating_sub(LONGEST_WINDOW_NS);
    let limit = i64::from(request.max_segments) + 1;
    let rows = client.query(
        PRUNE_SQL,
        &[
            &request.tenants,
            &request.event_types,
            &lower,
            &request.to_ns,
            &request.from_ns,
            &limit,
            &request.public_ip.as_ref().map(<[u8; 16]>::as_slice),
        ],
    )?;
    if rows.len() > request.max_segments as usize {
        return Err(PruneError::TooManySegments {
            limit: request.max_segments,
        });
    }
    let segments = rows.iter().map(segment_ref).collect();
    Ok(Pruned {
        snapshot_micros,
        segments,
    })
}

/// A catalog row selected with [`segment_columns`].
pub(crate) fn segment_ref(row: &postgres::Row) -> SegmentRef {
    SegmentRef {
        segment_id: row.get(0),
        tenant_id: row.get(1),
        event_type: row.get(2),
        relative_path: row.get(3),
        schema_version: row.get(4),
        segment_format_version: row.get(5),
        window_start_seconds: row.get(6),
        window_minutes: row.get(7),
        is_late: row.get(8),
        event_time_min_ns: row.get(9),
        event_time_max_ns: row.get(10),
        size_bytes: row.get(11),
        row_count: row.get(12),
        row_groups: row.get(13),
        sha256: row.get(14),
        codec: row.get(15),
        page_index: match (row.get(16), row.get(17), row.get(18)) {
            (Some(offset), Some(length), Some(sha256)) => Some(PageIndexRef {
                offset,
                length,
                sha256,
            }),
            // The catalog keeps all three or none (migration 14).
            _ => None,
        },
    }
}

/// The plan of the pruning query for a request, as `EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)` gives it. For tests and
/// diagnostics: it runs the query.
///
/// # Errors
/// `Invalid` before any query, or `Database`.
pub fn explain(
    client: &mut impl GenericClient,
    request: &PruneRequest,
) -> Result<String, PruneError> {
    validate(request)?;
    let lower = request.from_ns.saturating_sub(LONGEST_WINDOW_NS);
    let limit = i64::from(request.max_segments) + 1;
    let row = client.query_one(
        &format!("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) {PRUNE_SQL}"),
        &[
            &request.tenants,
            &request.event_types,
            &lower,
            &request.to_ns,
            &request.from_ns,
            &limit,
            &request.public_ip.as_ref().map(<[u8; 16]>::as_slice),
        ],
    )?;
    let plan: PlanText = row.try_get(0)?;
    Ok(plan.0)
}

/// `EXPLAIN (FORMAT JSON)` answers with a `json` column, whose binary form is its UTF-8 text.
struct PlanText(String);

impl<'a> FromSql<'a> for PlanText {
    fn from_sql(_: &Type, raw: &'a [u8]) -> Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        Ok(Self(String::from_utf8(raw.to_vec())?))
    }

    fn accepts(ty: &Type) -> bool {
        *ty == Type::JSON || *ty == Type::TEXT
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;

    fn request() -> PruneRequest {
        PruneRequest {
            tenants: vec!["isp-demo".to_owned()],
            event_types: vec!["nat_translation".to_owned()],
            from_ns: 1_000,
            to_ns: 2_000,
            max_segments: 100,
            public_ip: None,
        }
    }

    #[test]
    fn a_good_request_passes() {
        assert!(validate(&request()).is_ok());
        let mut zero_length = request();
        zero_length.to_ns = zero_length.from_ns;
        assert!(
            validate(&zero_length).is_ok(),
            "a single instant is a valid window"
        );
    }

    type Change = Box<dyn Fn(&mut PruneRequest)>;

    #[test]
    fn bad_requests_are_refused_before_any_query() {
        let cases: Vec<(&str, Change)> = vec![
            ("no tenant", Box::new(|r| r.tenants.clear())),
            (
                "too many tenants",
                Box::new(|r| r.tenants = vec!["t".to_owned(); MAX_TENANTS + 1]),
            ),
            (
                "self-test tenant",
                Box::new(|r| r.tenants = vec!["_selftest".to_owned()]),
            ),
            (
                "upper case tenant",
                Box::new(|r| r.tenants = vec!["ISP".to_owned()]),
            ),
            (
                "SQL in a tenant",
                Box::new(|r| r.tenants = vec!["a' OR '1'='1".to_owned()]),
            ),
            (
                "empty tenant",
                Box::new(|r| r.tenants = vec![String::new()]),
            ),
            (
                "long tenant",
                Box::new(|r| r.tenants = vec!["a".repeat(64)]),
            ),
            ("no event type", Box::new(|r| r.event_types.clear())),
            (
                "bad event type",
                Box::new(|r| r.event_types = vec!["NAT".to_owned()]),
            ),
            (
                "too many event types",
                Box::new(|r| r.event_types = vec!["x".to_owned(); MAX_EVENT_TYPES + 1]),
            ),
            ("reversed window", Box::new(|r| r.to_ns = r.from_ns - 1)),
            ("no segments allowed", Box::new(|r| r.max_segments = 0)),
            (
                "over the hard cap",
                Box::new(|r| r.max_segments = MAX_SEGMENTS + 1),
            ),
        ];
        for (name, change) in cases {
            let mut r = request();
            change(&mut r);
            assert!(
                matches!(validate(&r), Err(PruneError::Invalid(_))),
                "{name} must be refused"
            );
        }
    }

    #[test]
    fn the_index_bound_never_overflows() {
        let mut r = request();
        r.from_ns = i64::MIN;
        r.to_ns = i64::MIN;
        assert!(validate(&r).is_ok());
        assert_eq!(r.from_ns.saturating_sub(LONGEST_WINDOW_NS), i64::MIN);
    }
}
