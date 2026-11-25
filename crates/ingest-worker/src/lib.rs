//! The ingest worker (Step 1.9, ADR 0021).
//!
//! Reads `raw.syslog`, resolves identity again from the current inventory, runs admission and the
//! parser registry, and writes each record to `normalized.events` or `quarantine.events`. Output
//! and consumer offsets commit in one Kafka transaction.

#![deny(unsafe_code, clippy::unwrap_used, clippy::expect_used, clippy::panic)]

pub mod bench;
pub mod dedupe;
pub mod metrics;
pub mod process;
pub mod run;
pub mod settings;
pub mod watch;

use std::fmt;

/// A worker failure.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorkerError {
    /// Invalid arguments or configuration.
    Config(String),
    /// Broker or file failure. The worker reconnects and replays from its committed offsets.
    Io(String),
}

impl WorkerError {
    /// Process exit code.
    #[must_use]
    pub fn exit_code(&self) -> u8 {
        match self {
            Self::Io(_) => 1,
            Self::Config(_) => 2,
        }
    }
}

impl fmt::Display for WorkerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Config(m) | Self::Io(m) => f.write_str(m),
        }
    }
}

impl std::error::Error for WorkerError {}

impl From<rdkafka::error::KafkaError> for WorkerError {
    fn from(e: rdkafka::error::KafkaError) -> Self {
        Self::Io(format!("kafka: {e}"))
    }
}

impl From<kafka_io::KafkaIoError> for WorkerError {
    fn from(e: kafka_io::KafkaIoError) -> Self {
        match e {
            kafka_io::KafkaIoError::Usage(m) | kafka_io::KafkaIoError::Config(m) => Self::Config(m),
            other => Self::Io(other.to_string()),
        }
    }
}
