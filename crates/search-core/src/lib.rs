//! `search-core`: what `isp-search` (ADR 0030) needs below its request layer.
//!
//! - **Catalog pruning** (part 2.1a, `prune`): given tenants, event types and an event-time window, list the
//!   segments that can hold matching rows. The list comes only from `isp_catalog.searchable_segments`, so it never
//!   holds a quarantined, superseded, uncatalogued or self-test segment, and it comes from one read-only catalog
//!   snapshot whose time is reported. More matches than the caller allows are refused, never cut short silently.
//! - **Opening a segment** (part 2.1b, `segment_file`): the catalog's path, resolved by the kernel below the data
//!   root; the file's size and Parquet footer checked against the catalog row; its row groups with their rows and
//!   exact event-time ranges. A segment that fails is reported as unavailable, with the reason.
//! - **The page index** (part 2.2b2a, `page_index`, ADR 0012): a segment's page-index region read once, its
//!   SHA-256 checked against the catalog, only the four sort columns' entries decoded, and kept in a cache bounded
//!   in bytes. A segment without a checked page index is read with row-group statistics, and the reason is counted.
//! - **The lookup read path** (part 2.2b2b, `lookup`, ADR 0012): in one segment, row groups kept by the footer's
//!   statistics, pages by the checked page index (or whole row groups on a fallback), the planned reads merged and
//!   read before decoding, and every row decoded tested against the whole lookup. The answer is the matching rows'
//!   positions, with what the lookup cost.
//! - **Metrics and the scrub** (part 2.2b3, `metrics`, `scrub`, ADR 0012): counters of searches, segment reads by
//!   path and fallback reason, unavailable segments, the page-index cache and checksum failures, in the Step 1.10a
//!   text format; and passes of the whole-file SHA-256 check over every searchable segment, resumable and within
//!   limits. `isp-search` serves the one and runs the other on a timer (part 2.3b).
//! - **The exact lookup** (parts 2.3a1 to 2.3b2, `search`, ADR 0030): a public IPv4 or IPv6 address, a port or port
//!   range (none for ICMP) and a protocol at a time ± a tolerance, in the caller's tenants, with optional filters:
//!   the request checked, the catalog pruned, each segment's matching rows found and only their output columns
//!   read, and the sessions and port blocks active in the window; the answer states its window, what was read, and
//!   whether and why it is incomplete.
//! - **Session and port-block intervals** (Part B2 and part 2.3b2, `sessions`, ADR 0033): `NAT_SESSION` and
//!   `NAT_PORT_BLOCK` `CREATE` and `DELETE` records paired by their full key in session-time order; an unknown start
//!   or end is unbounded, never guessed.
#![deny(unsafe_code, clippy::unwrap_used, clippy::expect_used, clippy::panic)]

pub mod lookup;
pub mod metrics;
pub mod page_index;
pub mod prune;
pub mod scrub;
pub mod search;
pub mod segment_file;
pub mod sessions;

pub use lookup::{
    Lookup, LookupCost, MERGE_GAP_BYTES, ReadWith, RowRef, SegmentLookup, lookup_segment, stored_ip,
};
pub use metrics::SearchMetrics;
pub use page_index::{
    CacheLimits, CacheStats, Fallback, OUTPUT_COLUMNS, PageIndexCache, PageIndexState, SORT_COLUMNS,
};
pub use prune::{
    LONGEST_WINDOW_NS, MAX_EVENT_TYPES, MAX_SEGMENTS, MAX_TENANTS, PageIndexRef, PruneError,
    PruneRequest, Pruned, SegmentRef, explain, prune, prune_in,
};
pub use scrub::{MAX_LISTED_FAILURES, ScrubFailure, ScrubLimits, ScrubPass, scrub_pass};
pub use search::{
    DEFAULT_MAX_SESSION_SECONDS, EXACT_EVENT_TYPES, ExactLookup, Filters, HARD_MAX_SESSION_SECONDS,
    HARD_MAX_TIMEOUT, HARD_MAX_TOLERANCE_SECONDS, ICMP, ICMPV6, Incomplete, MAX_FILTER_TEXT_BYTES,
    PORT_BLOCK_EVENT_TYPES, ResultRow, SESSION_CLOCK_SLACK_SECONDS, SESSION_EVENT_TYPES,
    SearchAnswer, SearchError, SearchLimits, Searcher, SessionResult, TCP, UDP, Window,
};
pub use segment_file::{
    DEFAULT_MAX_FOOTER_BYTES, DataRoot, Reason, RowGroupInfo, SegmentFile, Unavailable,
    check_relative_path,
};
pub use sessions::{Paired, SessionInterval, SessionKey, pair};
