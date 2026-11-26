//! `isp-monitor`: the platform's own monitoring (ADR 0022). There is no Prometheus, Alertmanager, Grafana or
//! exporter.
//!
//! - **Collector (1.10b1):** polls every service's `/metrics` and `/ready` and reads the host's disk state
//!   itself, with every input bounded.
//! - **Rules and checks (1.10b2a):** the rules file and the eight built-in checks, run after every poll.
//! - **Alert lifecycle (1.10b2b):** pending, firing, resolved, repeat, acknowledge, silence, inhibition and
//!   grouping.
//! - **Alert history (1.10b3a):** every transition and the open alerts in PostgreSQL.
//! - **Samples and summaries (1.10b3b).**
//! - **Email (1.10b4a):** grouped messages over SMTP to a relay on loopback.
//! - **Operator commands (1.10b4b1):** list, acknowledge and silence over a Unix socket; `/api/alerts`.
//! - **Rules reload (1.10b4b2)** and **systemd watchdog (1.10b4c).**

#![deny(unsafe_code, clippy::unwrap_used, clippy::expect_used, clippy::panic)]

pub mod alerts;
pub mod checks;
pub mod collector;
pub mod control;
pub mod history;
pub mod mail;
pub mod notify;
pub mod parse;
pub mod rules;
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
