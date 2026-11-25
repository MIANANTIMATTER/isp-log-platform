//! `isp-monitor`: the platform's own monitoring (ADR 0022). There is no Prometheus, Alertmanager, Grafana or
//! exporter.
//!
//! Step 1.10b1 is the collector: it polls every service's `/metrics` and `/ready` and reads the host's disk
//! state itself, with every input bounded. Rules, history and email follow in 1.10b2 to 1.10b4.

#![deny(unsafe_code, clippy::unwrap_used, clippy::expect_used, clippy::panic)]

pub mod collector;
pub mod parse;
pub mod scrape;
pub mod settings;
pub mod store;

use std::fmt;

/// A monitor failure.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MonitorError {
    /// Invalid arguments or configuration.
    Config(String),
    /// A network or file failure.
    Io(String),
}

impl MonitorError {
    /// Process exit code.
    #[must_use]
    pub fn exit_code(&self) -> u8 {
        match self {
            Self::Io(_) => 1,
            Self::Config(_) => 2,
        }
    }
}

impl fmt::Display for MonitorError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Config(m) | Self::Io(m) => f.write_str(m),
        }
    }
}

impl std::error::Error for MonitorError {}

impl From<kafka_io::KafkaIoError> for MonitorError {
    fn from(e: kafka_io::KafkaIoError) -> Self {
        match e {
            kafka_io::KafkaIoError::Usage(m) | kafka_io::KafkaIoError::Config(m) => Self::Config(m),
            other => Self::Io(other.to_string()),
        }
    }
}
