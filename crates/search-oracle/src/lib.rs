//! `search-oracle`: **development only**, never packaged (Phase 2 part 2.3c, ADR 0030). Every exact lookup must
//! equal what a brute-force scan of the same stored data finds.
//!
//! - [`model`]: the scan reads every Parquet file under a data root whole, with Arrow's plain reader (no catalog
//!   pruning, no page index, no row selection), and decides from the catalog alone whether search may use a file.
//!   The expected answer is computed from ADR 0016, ADR 0030 and ADR 0033 with code that shares nothing with
//!   `search-core`'s read path; only `search-core`'s request and answer types are used.
//! - [`compare`]: an answer against the expected one, with differences by kind, so a report on a real sample can
//!   give counts only.
//! - [`wire`]: `isp-search`'s JSON, written and read independently of `search-service`.
//! - [`plan`]: lookups planned from stored data: each sampled row and record by its own lookup, the window's bounds
//!   to the nanosecond, repeated identical lines, and random lookups.
//!
//! Used by `search-core`'s oracle tests (generated data and the golden fixtures) and by `isp-search-oracle`, which the
//! pipeline suite runs inside its containers against `isp-search`'s socket.
#![deny(unsafe_code)]
#![warn(missing_docs)]

pub mod compare;
pub mod model;
pub mod plan;
pub mod wire;

pub use compare::{Answer, Difference, Kind, Limits, Tally, compare};
pub use model::{
    ADMISSION_FLAG, CLOCK_SLACK_SECONDS, Catalog, Class, Entry, Expected, ICMP, ICMPV6, Index, NS,
    SELF_TEST_TENANT, Scan, Stored, TCP, UDP, canonical, expect, nanos, parse_catalog, port_of,
    row_of, scan, sort_sessions,
};
pub use plan::{Assumed, Outcomes, Purpose, Rng, Sizes, plan};
pub use wire::{parse_answer, request_body};
