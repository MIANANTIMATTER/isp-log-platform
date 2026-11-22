//! Kafka settings from `platform.yaml`, after the file has passed its JSON Schema.

use std::collections::BTreeMap;
use std::net::IpAddr;
use std::path::Path;

use common::envelope::ENVELOPE_OVERHEAD_BYTES;
use inventory::PlatformSettings;
use serde::Deserialize;

use crate::KafkaIoError;

const MAX_CONFIG_BYTES: u64 = 1024 * 1024;
/// Largest producer batch. Records are small, so this only bounds memory and broker requests.
pub const MAX_BATCH_BYTES: u64 = 1024 * 1024;
/// Broker limit per batch, above `MAX_BATCH_BYTES` to leave room for protocol overhead.
pub const TOPIC_MAX_MESSAGE_BYTES: u64 = 2 * 1024 * 1024;
const GIB: u64 = 1024 * 1024 * 1024;

#[derive(Deserialize)]
struct PlatformDoc {
    ingest: IngestDoc,
    kafka: KafkaDoc,
}

#[derive(Deserialize)]
struct IngestDoc {
    max_message_bytes: usize,
}

#[derive(Deserialize)]
struct KafkaDoc {
    bootstrap_servers: Vec<String>,
    security: SecurityDoc,
    topics: TopicsDoc,
    partitions: i32,
    replication_factor: i32,
    min_insync_replicas: i32,
    retention_hours: u64,
    quarantine_retention_hours: u64,
    disk_budget_gib: u64,
    retention_shares: SharesDoc,
    flush_ms: Option<u64>,
    producer: ProducerDoc,
}

#[derive(Deserialize)]
struct SecurityDoc {
    protocol: String,
}

#[derive(Deserialize)]
struct TopicsDoc {
    raw: String,
    normalized: String,
    quarantine: String,
}

#[derive(Deserialize)]
struct SharesDoc {
    raw: u64,
    normalized: u64,
    quarantine: u64,
}

#[derive(Deserialize)]
struct ProducerDoc {
    max_in_flight_requests: u32,
    compression: String,
    linger_ms: u32,
    partitioner: String,
    queue_max_messages: u32,
    queue_max_kbytes: u32,
}

/// One topic's required configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopicSpec {
    /// Topic name.
    pub name: String,
    /// Partition count.
    pub partitions: i32,
    /// Replication factor.
    pub replication_factor: i32,
    /// Broker topic settings.
    pub configs: BTreeMap<&'static str, String>,
}

/// Validated Kafka settings.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KafkaSettings {
    /// `host:port` list.
    pub bootstrap: String,
    /// Raw topic.
    pub raw_topic: String,
    /// Normalized topic.
    pub normalized_topic: String,
    /// Quarantine topic.
    pub quarantine_topic: String,
    /// Partitions per topic.
    pub partitions: i32,
    /// Replication factor.
    pub replication_factor: i32,
    /// Minimum in-sync replicas.
    pub min_insync_replicas: i32,
    /// Retention of raw and normalized records.
    pub retention_hours: u64,
    /// Retention of quarantined records.
    pub quarantine_retention_hours: u64,
    /// Disk space Kafka may use across all topics.
    pub disk_budget_gib: u64,
    /// Share of the budget per topic: raw, normalized, quarantine.
    pub shares: [u64; 3],
    /// Broker flush interval. `None` leaves flushing to the operating system.
    pub flush_ms: Option<u64>,
    /// Requests in flight per connection.
    pub max_in_flight: u32,
    /// Producer compression.
    pub compression: String,
    /// Producer batching delay.
    pub linger_ms: u32,
    /// Key to partition mapping.
    pub partitioner: String,
    /// Bound on queued records.
    pub queue_max_messages: u32,
    /// Bound on queued memory.
    pub queue_max_kbytes: u32,
    /// `ingest.max_message_bytes`.
    pub max_message_bytes: usize,
}

fn is_loopback(server: &str) -> bool {
    let host = server.rsplit_once(':').map_or(server, |(host, _)| host);
    host == "localhost" || host.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback())
}

impl KafkaSettings {
    /// Loads and validates the settings.
    ///
    /// # Errors
    /// Fails on an invalid file, or on plaintext Kafka outside loopback.
    pub fn load(path: &Path) -> Result<Self, KafkaIoError> {
        PlatformSettings::load(path).map_err(|e| KafkaIoError::Config(e.to_string()))?;
        let size = std::fs::metadata(path)
            .map_err(|e| KafkaIoError::Config(format!("cannot read {}: {e}", path.display())))?
            .len();
        if size > MAX_CONFIG_BYTES {
            return Err(KafkaIoError::Config(format!(
                "{} is too large",
                path.display()
            )));
        }
        let text = std::fs::read_to_string(path)
            .map_err(|e| KafkaIoError::Config(format!("cannot read {}: {e}", path.display())))?;
        let doc: PlatformDoc = serde_yaml_ng::from_str(&text)
            .map_err(|e| KafkaIoError::Config(format!("invalid {}: {e}", path.display())))?;
        let k = doc.kafka;
        if !k.bootstrap_servers.iter().all(|s| is_loopback(s)) {
            return Err(KafkaIoError::Config(
                "Kafka must be on loopback: TLS is not implemented yet".to_owned(),
            ));
        }
        if k.security.protocol != "plaintext" {
            return Err(KafkaIoError::Config(
                "only plaintext on loopback is implemented".to_owned(),
            ));
        }
        let shares = [
            k.retention_shares.raw,
            k.retention_shares.normalized,
            k.retention_shares.quarantine,
        ];
        if shares.iter().sum::<u64>() != 100 {
            return Err(KafkaIoError::Config(
                "kafka.retention_shares must add up to 100".to_owned(),
            ));
        }
        Ok(Self {
            bootstrap: k.bootstrap_servers.join(","),
            raw_topic: k.topics.raw,
            normalized_topic: k.topics.normalized,
            quarantine_topic: k.topics.quarantine,
            partitions: k.partitions,
            replication_factor: k.replication_factor,
            min_insync_replicas: k.min_insync_replicas,
            retention_hours: k.retention_hours,
            quarantine_retention_hours: k.quarantine_retention_hours,
            disk_budget_gib: k.disk_budget_gib,
            shares,
            flush_ms: k.flush_ms,
            max_in_flight: k.producer.max_in_flight_requests,
            compression: k.producer.compression,
            linger_ms: k.producer.linger_ms,
            partitioner: k.producer.partitioner,
            queue_max_messages: k.producer.queue_max_messages,
            queue_max_kbytes: k.producer.queue_max_kbytes,
            max_message_bytes: doc.ingest.max_message_bytes,
        })
    }

    /// The largest record a producer may send: a normalized event holds the line plus its fields.
    #[must_use]
    pub fn max_record_bytes(&self) -> usize {
        self.max_message_bytes
            .saturating_mul(3)
            .saturating_add(ENVELOPE_OVERHEAD_BYTES * 16)
    }

    fn spec(&self, name: &str, share: u64, hours: u64) -> TopicSpec {
        let partitions = u64::try_from(self.partitions.max(1)).unwrap_or(1);
        let bytes = self.disk_budget_gib.saturating_mul(GIB) / 100 * share / partitions;
        let mut configs = BTreeMap::from([
            ("cleanup.policy", "delete".to_owned()),
            ("compression.type", "producer".to_owned()),
            ("max.message.bytes", TOPIC_MAX_MESSAGE_BYTES.to_string()),
            ("min.insync.replicas", self.min_insync_replicas.to_string()),
            ("retention.bytes", bytes.to_string()),
            ("retention.ms", (hours * 3_600_000).to_string()),
            ("unclean.leader.election.enable", "false".to_owned()),
        ]);
        if let Some(flush) = self.flush_ms {
            configs.insert("flush.ms", flush.to_string());
        }
        TopicSpec {
            name: name.to_owned(),
            partitions: self.partitions,
            replication_factor: self.replication_factor,
            configs,
        }
    }

    /// The required state of the three topics.
    #[must_use]
    pub fn topic_specs(&self) -> [TopicSpec; 3] {
        [
            self.spec(&self.raw_topic, self.shares[0], self.retention_hours),
            self.spec(&self.normalized_topic, self.shares[1], self.retention_hours),
            self.spec(
                &self.quarantine_topic,
                self.shares[2],
                self.quarantine_retention_hours,
            ),
        ]
    }
}
