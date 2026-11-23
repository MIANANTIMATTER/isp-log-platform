//! Kafka for the single-server platform (ADR 0003, ADR 0019): topic definitions, the durable
//! producer, partition keys, and replay of archive files into `raw.syslog`.

#![deny(unsafe_code, clippy::unwrap_used, clippy::expect_used, clippy::panic)]

pub mod archive_ref;
pub mod audit;
pub mod cli;
pub mod consumer;
pub mod key;
pub mod metadata;
pub mod metrics_http;
pub mod producer;
pub mod replay;
pub mod settings;
pub mod topics;

use std::fmt;

pub use key::{partition_key, stream_id};
pub use producer::{DeliveryCounts, DurableProducer};
pub use settings::KafkaSettings;
pub use topics::{TopicPlan, TopicState, TopicStatus, ensure_topics};

/// A Kafka tool failure.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KafkaIoError {
    /// Invalid arguments.
    Usage(String),
    /// Invalid or unsafe configuration.
    Config(String),
    /// Broker or file failure.
    Io(String),
    /// The producer's bounded queue stayed full.
    Backpressure(String),
    /// Records could not be confirmed as delivered.
    Delivery(String),
    /// What the broker holds does not match what was expected.
    Mismatch(String),
}

impl KafkaIoError {
    /// Process exit code.
    #[must_use]
    pub fn exit_code(&self) -> u8 {
        match self {
            Self::Io(_) | Self::Backpressure(_) | Self::Delivery(_) => 1,
            Self::Usage(_) | Self::Config(_) => 2,
            Self::Mismatch(_) => 4,
        }
    }
}

impl fmt::Display for KafkaIoError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Usage(m)
            | Self::Config(m)
            | Self::Io(m)
            | Self::Backpressure(m)
            | Self::Delivery(m)
            | Self::Mismatch(m) => f.write_str(m),
        }
    }
}

impl std::error::Error for KafkaIoError {}

impl From<rdkafka::error::KafkaError> for KafkaIoError {
    fn from(e: rdkafka::error::KafkaError) -> Self {
        Self::Io(format!("kafka: {e}"))
    }
}
