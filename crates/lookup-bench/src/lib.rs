//! `isp-lookup-bench`: **development only** (Phase 2 part 2.2a, ADR 0012).
//!
//! Part 2.2a1 is the dataset: fictional MikroTik NAT lines in a production shape, parsed by the real parser and
//! written by the real segment writer with its production settings, so the files, row groups and sort order are
//! exactly what production writes. Part 2.2a2a measures lookups on it with Parquet's row-group statistics and page
//! index, every answer checked against a full scan. Part 2.2a2b rewrites a copy with bloom filters and smaller data
//! pages, the rows and row groups unchanged, and measures the same lookups on it.
//!
//! It is never packaged, never built by `make build-static` and never run on a server, and it reads no real data.
#![deny(unsafe_code, clippy::unwrap_used, clippy::expect_used, clippy::panic)]

pub mod generate;
pub mod lookup;
pub mod model;
pub mod rewrite;

pub use generate::{Probe, Report, generate};
pub use lookup::{LookupOptions, LookupReport};
pub use model::{Draw, Model, Shape};
pub use rewrite::{RewriteOptions, RewriteReport, rewrite};
