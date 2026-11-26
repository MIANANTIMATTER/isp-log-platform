//! The PostgreSQL metadata catalog (ADR 0006, ADR 0017).
//!
//! The catalog decides what is searchable. It holds segment metadata only, never log events. A
//! segment is registered after it is durably published. Reconciliation finds every disagreement
//! between disk and catalog and never deletes evidence.

#![deny(unsafe_code, clippy::unwrap_used, clippy::expect_used, clippy::panic)]

pub mod checkpoint;
pub mod cli;
pub mod config;
pub mod inventory_sync;
pub mod migrate;
pub mod quarantine;
pub mod reconcile;
pub mod register;

use std::fmt;

use sha2::{Digest, Sha256};

pub use checkpoint::{CommitOutcome, PartitionProgress, commit_checkpoint, load_progress};
pub use config::CatalogConfig;
pub use inventory_sync::{SyncReport, sync_inventory};
pub use migrate::{MigrationReport, migrate};
pub use reconcile::{ReconcileOptions, ReconcileReport, reconcile};
pub use register::{CatalogSink, Published, RegisterOutcome, register_batch};

/// A catalog failure.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CatalogError {
    /// Invalid arguments.
    Usage(String),
    /// Invalid or unsafe configuration.
    Config(String),
    /// Database failure.
    Database(String),
    /// File-system failure.
    Io(String),
    /// A segment or migration failed a consistency check.
    Invalid(String),
    /// The action was refused to protect evidence.
    Refused(String),
}

impl CatalogError {
    /// Process exit code.
    #[must_use]
    pub fn exit_code(&self) -> u8 {
        match self {
            Self::Database(_) | Self::Io(_) => 1,
            Self::Usage(_) | Self::Config(_) => 2,
            Self::Refused(_) => 4,
            Self::Invalid(_) => 5,
        }
    }
}

impl fmt::Display for CatalogError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Usage(m)
            | Self::Config(m)
            | Self::Database(m)
            | Self::Io(m)
            | Self::Invalid(m)
            | Self::Refused(m) => f.write_str(m),
        }
    }
}

impl std::error::Error for CatalogError {}

impl From<postgres::Error> for CatalogError {
    fn from(e: postgres::Error) -> Self {
        // The server's DETAIL field can quote row values, so only the code and message are kept.
        Self::Database(e.as_db_error().map_or_else(
            || format!("database error: {e}"),
            |d| format!("database error {}: {}", d.code().code(), d.message()),
        ))
    }
}

pub(crate) fn sha256_hex(data: &[u8]) -> String {
    let mut hex = String::with_capacity(64);
    for byte in Sha256::digest(data) {
        hex.push_str(&format!("{byte:02x}"));
    }
    hex
}
