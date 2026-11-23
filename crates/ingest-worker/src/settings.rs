//! Worker settings from `platform.yaml`, after the file has passed its JSON Schema.

use std::net::SocketAddr;
use std::path::Path;

use jiff::tz::TimeZone;
use kafka_io::KafkaSettings;
use parser_core::ParserLimits;
use serde::Deserialize;

use crate::WorkerError;

const MAX_CONFIG_BYTES: u64 = 1024 * 1024;

#[derive(Deserialize)]
struct Doc {
    ingest: IngestDoc,
    kafka: KafkaDoc,
    worker: Option<WorkerDoc>,
}

#[derive(Deserialize)]
struct IngestDoc {
    max_message_bytes: usize,
    quarantine_payload_limit_bytes: usize,
    allowed_lateness_seconds: i64,
}

#[derive(Deserialize)]
struct KafkaDoc {
    consumer: ConsumerDoc,
}

#[derive(Deserialize)]
struct ConsumerDoc {
    group_id: String,
}

#[derive(Deserialize)]
struct WorkerDoc {
    instance_id: String,
    metrics_listen: String,
    threads: usize,
    max_batch_records: usize,
    max_batch_bytes: usize,
    batch_linger_ms: u64,
    recent_ids: usize,
    seed_records_per_partition: i64,
    transaction_timeout_ms: u32,
    archive_timezone: String,
    inventory_reload_seconds: u64,
}

/// Validated worker settings.
#[derive(Debug, Clone)]
pub struct WorkerSettings {
    /// Kafka connection and topics.
    pub kafka: KafkaSettings,
    /// Consumer group.
    pub group_id: String,
    /// Stable id of this worker. It fences an older process with the same id.
    pub instance_id: String,
    /// Loopback metrics address.
    pub metrics_listen: SocketAddr,
    /// Parser threads.
    pub threads: usize,
    /// Most records in one transaction.
    pub max_batch_records: usize,
    /// Most record bytes in one transaction.
    pub max_batch_bytes: usize,
    /// Longest wait to fill a batch.
    pub batch_linger_ms: u64,
    /// Accepted ingest ids remembered.
    pub recent_ids: usize,
    /// Records read back per partition at start to restore that memory.
    pub seed_records_per_partition: i64,
    /// Kafka transaction timeout.
    pub transaction_timeout_ms: u32,
    /// Timezone of the rsyslog archive's directory names.
    pub archive_zone: TimeZone,
    /// How often the inventory file is checked.
    pub inventory_reload_seconds: u64,
    /// Parser limits.
    pub limits: ParserLimits,
}

impl WorkerSettings {
    /// Loads and validates the settings.
    ///
    /// # Errors
    /// Fails on an invalid file or a missing `worker` section.
    pub fn load(path: &Path) -> Result<Self, WorkerError> {
        let kafka = KafkaSettings::load(path)?;
        let unreadable =
            |e: std::io::Error| WorkerError::Config(format!("cannot read {}: {e}", path.display()));
        if std::fs::metadata(path).map_err(unreadable)?.len() > MAX_CONFIG_BYTES {
            return Err(WorkerError::Config(format!(
                "{} is too large",
                path.display()
            )));
        }
        let text = std::fs::read_to_string(path).map_err(unreadable)?;
        let doc: Doc = serde_yaml_ng::from_str(&text)
            .map_err(|e| WorkerError::Config(format!("invalid {}: {e}", path.display())))?;
        let w = doc.worker.ok_or_else(|| {
            WorkerError::Config(format!("{} has no worker section", path.display()))
        })?;
        let metrics_listen: SocketAddr = w
            .metrics_listen
            .parse()
            .map_err(|e| WorkerError::Config(format!("invalid worker.metrics_listen: {e}")))?;
        if !metrics_listen.ip().is_loopback() {
            return Err(WorkerError::Config(
                "worker.metrics_listen must be loopback".to_owned(),
            ));
        }
        let archive_zone = TimeZone::get(&w.archive_timezone)
            .map_err(|e| WorkerError::Config(format!("invalid worker.archive_timezone: {e}")))?;
        if w.threads == 0 || w.max_batch_records == 0 || w.max_batch_bytes == 0 {
            return Err(WorkerError::Config(
                "worker threads and batch limits must be positive".to_owned(),
            ));
        }
        Ok(Self {
            kafka,
            group_id: doc.kafka.consumer.group_id,
            instance_id: w.instance_id,
            metrics_listen,
            threads: w.threads,
            max_batch_records: w.max_batch_records,
            max_batch_bytes: w.max_batch_bytes,
            batch_linger_ms: w.batch_linger_ms,
            recent_ids: w.recent_ids,
            seed_records_per_partition: w.seed_records_per_partition,
            transaction_timeout_ms: w.transaction_timeout_ms,
            archive_zone,
            inventory_reload_seconds: w.inventory_reload_seconds,
            limits: ParserLimits {
                max_message_bytes: doc.ingest.max_message_bytes,
                quarantine_payload_limit_bytes: doc.ingest.quarantine_payload_limit_bytes,
                allowed_lateness_seconds: doc.ingest.allowed_lateness_seconds,
            },
        })
    }
}
