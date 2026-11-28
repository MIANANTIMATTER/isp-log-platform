//! The segment writer service and pipeline reconciliation (Step 1.9, ADR 0021).
//!
//! The service reads `normalized.events` and writes catalogued Parquet segments. Segments and the
//! consumer position commit in one PostgreSQL transaction, so a file is searchable only after that
//! commit and a crash replays exactly what was not committed.

#![deny(unsafe_code, clippy::unwrap_used, clippy::expect_used, clippy::panic)]

pub mod quarantine_replay;
pub mod quarantine_store;
pub mod reconcile;
pub mod reconcile_range;
pub mod service;
pub mod settings;
pub mod sweep;
pub mod verify_raw;

use std::fmt;

/// A service failure.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ServiceError {
    /// Invalid arguments or configuration.
    Config(String),
    /// Broker, database or file failure. The service resumes from its last checkpoint.
    Io(String),
    /// A reconciliation or verification did not pass.
    Mismatch(String),
}

impl ServiceError {
    /// Process exit code.
    #[must_use]
    pub fn exit_code(&self) -> u8 {
        match self {
            Self::Io(_) => 1,
            Self::Config(_) => 2,
            Self::Mismatch(_) => 4,
        }
    }
}

impl fmt::Display for ServiceError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Config(m) | Self::Io(m) | Self::Mismatch(m) => f.write_str(m),
        }
    }
}

impl std::error::Error for ServiceError {}

impl From<rdkafka::error::KafkaError> for ServiceError {
    fn from(e: rdkafka::error::KafkaError) -> Self {
        Self::Io(format!("kafka: {e}"))
    }
}

impl From<kafka_io::KafkaIoError> for ServiceError {
    fn from(e: kafka_io::KafkaIoError) -> Self {
        match e {
            kafka_io::KafkaIoError::Usage(m) | kafka_io::KafkaIoError::Config(m) => Self::Config(m),
            other => Self::Io(other.to_string()),
        }
    }
}

impl From<catalog::CatalogError> for ServiceError {
    fn from(e: catalog::CatalogError) -> Self {
        match e {
            catalog::CatalogError::Usage(m) | catalog::CatalogError::Config(m) => Self::Config(m),
            other => Self::Io(other.to_string()),
        }
    }
}

impl From<segment_writer::SegmentError> for ServiceError {
    fn from(e: segment_writer::SegmentError) -> Self {
        Self::Io(e.to_string())
    }
}
