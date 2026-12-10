//! Service settings from `platform.yaml`, after the file has passed its JSON Schema.

use std::net::SocketAddr;
use std::path::{Path, PathBuf};

use kafka_io::KafkaSettings;
use segment_writer::SegmentConfig;
use serde::Deserialize;

use crate::ServiceError;

const MAX_CONFIG_BYTES: u64 = 1024 * 1024;
const MIB: u64 = 1024 * 1024;

#[derive(Deserialize)]
struct Doc {
    ingest: IngestDoc,
    queues: QueuesDoc,
    segments: SegmentsDoc,
    storage: StorageDoc,
    writer_service: Option<ServiceDoc>,
}

#[derive(Deserialize)]
struct IngestDoc {
    max_message_bytes: usize,
    allowed_lateness_seconds: i64,
    quarantine_payload_limit_bytes: usize,
}

#[derive(Deserialize)]
struct QueuesDoc {
    max_batch_events: usize,
    max_batch_bytes: usize,
}

#[derive(Deserialize)]
struct SegmentsDoc {
    window_minutes: u32,
    target_file_size_mib: u64,
    max_file_size_mib: u64,
    zstd_level: i32,
    writer_shards: u32,
    #[serde(default = "default_data_page_rows")]
    data_page_rows: usize,
}

fn default_data_page_rows() -> usize {
    segment_writer::writer::DEFAULT_DATA_PAGE_ROWS
}

#[derive(Deserialize)]
struct StorageDoc {
    data_root: PathBuf,
    min_free_space_percent: u64,
}

#[derive(Deserialize)]
struct ServiceDoc {
    consumer_group: String,
    metrics_listen: String,
    checkpoint_seconds: u64,
    max_buffered_bytes: usize,
    max_open_windows: usize,
}

/// Validated service settings for one shard.
#[derive(Debug, Clone)]
pub struct ServiceSettings {
    /// Kafka connection and topics.
    pub kafka: KafkaSettings,
    /// Consumer group, used as the checkpoint owner.
    pub group: String,
    /// This shard.
    pub shard: u32,
    /// Number of shards.
    pub shards: u32,
    /// Metrics address of this shard.
    pub metrics_listen: SocketAddr,
    /// How often open windows are published and committed.
    pub checkpoint_seconds: u64,
    /// Below this percentage of free disk, the service stops reading.
    pub min_free_space_percent: u64,
    /// Bytes kept in a quarantine record.
    pub quarantine_payload_limit_bytes: usize,
    /// Segment output.
    pub data_root: PathBuf,
    /// Writer configuration.
    pub segments: SegmentConfig,
}

impl ServiceSettings {
    /// Loads and validates the settings for `shard`.
    ///
    /// # Errors
    /// Fails on an invalid file, a missing section or a shard out of range.
    pub fn load(path: &Path, shard: u32) -> Result<Self, ServiceError> {
        let kafka = KafkaSettings::load(path)?;
        let unreadable = |e: std::io::Error| {
            ServiceError::Config(format!("cannot read {}: {e}", path.display()))
        };
        if std::fs::metadata(path).map_err(unreadable)?.len() > MAX_CONFIG_BYTES {
            return Err(ServiceError::Config(format!(
                "{} is too large",
                path.display()
            )));
        }
        let text = std::fs::read_to_string(path).map_err(unreadable)?;
        let doc: Doc = serde_yaml_ng::from_str(&text)
            .map_err(|e| ServiceError::Config(format!("invalid {}: {e}", path.display())))?;
        let s = doc.writer_service.ok_or_else(|| {
            ServiceError::Config(format!("{} has no writer_service section", path.display()))
        })?;
        let shards = doc.segments.writer_shards;
        if shards == 0 || shard >= shards {
            return Err(ServiceError::Config(format!(
                "shard {shard} is outside the {shards} configured shards"
            )));
        }
        if s.checkpoint_seconds == 0 {
            return Err(ServiceError::Config(
                "writer_service.checkpoint_seconds must be positive".to_owned(),
            ));
        }
        let mut metrics_listen: SocketAddr = s.metrics_listen.parse().map_err(|e| {
            ServiceError::Config(format!("invalid writer_service.metrics_listen: {e}"))
        })?;
        if !metrics_listen.ip().is_loopback() {
            return Err(ServiceError::Config(
                "writer_service.metrics_listen must be loopback".to_owned(),
            ));
        }
        let port = u16::try_from(u32::from(metrics_listen.port()) + shard)
            .map_err(|_| ServiceError::Config("metrics port is out of range".to_owned()))?;
        metrics_listen.set_port(port);

        let mut segments = SegmentConfig::new(doc.storage.data_root.clone());
        segments.writer_id = format!("w{shard}");
        segments.window_minutes = doc.segments.window_minutes;
        segments.target_file_bytes = doc.segments.target_file_size_mib * MIB;
        segments.max_file_bytes = doc.segments.max_file_size_mib * MIB;
        segments.zstd_level = doc.segments.zstd_level;
        segments.data_page_rows = doc.segments.data_page_rows;
        segments.max_batch_events = doc.queues.max_batch_events;
        segments.max_batch_bytes = doc.queues.max_batch_bytes;
        segments.max_buffered_bytes = s.max_buffered_bytes;
        segments.max_open_windows = s.max_open_windows;
        segments.allowed_lateness_seconds = doc.ingest.allowed_lateness_seconds;
        segments.max_message_bytes = doc.ingest.max_message_bytes;
        // The free-space check is the real limit here.
        segments.max_total_bytes = u64::MAX / 2;
        segments.checkpointed = true;

        Ok(Self {
            kafka,
            group: s.consumer_group,
            shard,
            shards,
            metrics_listen,
            checkpoint_seconds: s.checkpoint_seconds,
            min_free_space_percent: doc.storage.min_free_space_percent,
            quarantine_payload_limit_bytes: doc.ingest.quarantine_payload_limit_bytes,
            data_root: doc.storage.data_root,
            segments,
        })
    }

    /// The partitions this shard owns. Fixed, so a writer never has to hand over open files.
    #[must_use]
    pub fn partitions(&self) -> Vec<i32> {
        owned_partitions(self.kafka.partitions, self.shards, self.shard)
    }
}

/// The partitions of one shard.
#[must_use]
pub fn owned_partitions(partitions: i32, shards: u32, shard: u32) -> Vec<i32> {
    (0..partitions)
        .filter(|p| u32::try_from(*p).is_ok_and(|p| p % shards.max(1) == shard))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::owned_partitions;

    #[test]
    fn every_partition_has_exactly_one_shard() {
        let mut all: Vec<i32> = (0..4)
            .flat_map(|shard| owned_partitions(12, 4, shard))
            .collect();
        all.sort_unstable();
        assert_eq!(all, (0..12).collect::<Vec<i32>>());
        assert_eq!(owned_partitions(12, 4, 1), [1, 5, 9]);
    }
}
