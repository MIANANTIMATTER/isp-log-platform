//! `search-core`: what `isp-search` (ADR 0030) needs below its request layer.
//!
//! Part 2.1a is **catalog pruning**: given tenants, event types and an event-time window, list the segments that can
//! hold matching rows. The list comes only from `isp_catalog.searchable_segments`, so it never holds a quarantined,
//! superseded, uncatalogued or self-test segment, and it comes from one read-only catalog snapshot whose time is
//! reported. More matches than the caller allows are refused, never cut short silently.
#![deny(unsafe_code, clippy::unwrap_used, clippy::expect_used, clippy::panic)]

pub mod prune;

pub use prune::{
    LONGEST_WINDOW_NS, MAX_EVENT_TYPES, MAX_SEGMENTS, MAX_TENANTS, PruneError, PruneRequest,
    Pruned, SegmentRef, explain, prune, prune_in,
};
