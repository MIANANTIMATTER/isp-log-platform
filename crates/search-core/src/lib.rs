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
//! - **Session intervals** (Part B2, `sessions`, ADR 0033): `NAT_SESSION` `CREATE` and `DELETE` records paired by
//!   their full tuple in session-time order; an unknown start or end is unbounded, never guessed.
#![deny(unsafe_code, clippy::unwrap_used, clippy::expect_used, clippy::panic)]

pub mod lookup;
pub mod page_index;
pub mod prune;
pub mod segment_file;
pub mod sessions;

pub use lookup::{
    Lookup, LookupCost, MERGE_GAP_BYTES, ReadWith, RowRef, SegmentLookup, lookup_segment, stored_ip,
};
pub use page_index::{
    CacheLimits, CacheStats, Fallback, PageIndexCache, PageIndexState, SORT_COLUMNS,
};
pub use prune::{
    LONGEST_WINDOW_NS, MAX_EVENT_TYPES, MAX_SEGMENTS, MAX_TENANTS, PageIndexRef, PruneError,
    PruneRequest, Pruned, SegmentRef, explain, prune, prune_in,
};
pub use segment_file::{
    DEFAULT_MAX_FOOTER_BYTES, DataRoot, Reason, RowGroupInfo, SegmentFile, Unavailable,
    check_relative_path,
};
pub use sessions::{Paired, SessionInterval, SessionKey, pair};
