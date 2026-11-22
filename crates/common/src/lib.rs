//! Canonical event contract shared by all Rust components.
//!
//! The types are generated from `proto/canonical/v1/event.proto` at build time. [`validation`]
//! holds the shared record rules documented in `docs/schema/canonical-v1.md`. This crate contains
//! no parsing logic and performs no I/O.

#![deny(unsafe_code, clippy::unwrap_used, clippy::expect_used, clippy::panic)]

/// Canonical schema, package `canonical`.
pub mod canonical {
    /// Canonical schema v1 (`canonical.v1`).
    #[allow(
        clippy::all,
        clippy::pedantic,
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::panic,
        missing_docs
    )]
    pub mod v1 {
        include!(concat!(env!("OUT_DIR"), "/canonical.v1.rs"));
        include!(concat!(env!("OUT_DIR"), "/canonical.v1.serde.rs"));
    }
}

pub mod envelope;
pub mod validation;

/// Schema major version carried in every record (`schema_version`).
pub const SCHEMA_VERSION: u32 = 1;
