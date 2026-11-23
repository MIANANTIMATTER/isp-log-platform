//! The forward receiver (ADR 0020): takes batches from rsyslog over loopback HTTP, writes one
//! `IngestEnvelope` per line to `raw.syslog`, and answers `200` only after Kafka has every record.
//!
//! rsyslog keeps a batch in its queue until that answer, so a crash here loses nothing. A retried
//! line carries the same ingest id and is suppressed by id, never by content: two identical lines
//! have different ids and both stay.

#![deny(unsafe_code, clippy::unwrap_used, clippy::expect_used, clippy::panic)]

pub mod ack;
pub mod frame;
pub mod http;
pub mod metrics;
pub mod pipeline;
pub mod recent;
pub mod server;
pub mod settings;

use std::fmt;

/// A receiver failure.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ForwardError {
    /// Invalid command line or configuration.
    Config(String),
    /// A network, file or broker failure.
    Io(String),
}

impl ForwardError {
    /// The process exit code.
    #[must_use]
    pub fn exit_code(&self) -> u8 {
        match self {
            Self::Io(_) => 1,
            Self::Config(_) => 2,
        }
    }
}

impl fmt::Display for ForwardError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Config(m) | Self::Io(m) => f.write_str(m),
        }
    }
}

impl std::error::Error for ForwardError {}
