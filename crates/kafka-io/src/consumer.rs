//! Reads a topic from start to its current end, for verification. It commits no offsets.

use std::time::{Duration, Instant};

use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::{ClientConfig, Message, Offset, TopicPartitionList};

use crate::KafkaIoError;
use crate::settings::{KafkaSettings, TOPIC_MAX_MESSAGE_BYTES};

const METADATA_TIMEOUT: Duration = Duration::from_secs(20);
const POLL: Duration = Duration::from_millis(200);
/// Give up if no record arrives for this long while records are still expected.
const STALL_TIMEOUT: Duration = Duration::from_secs(30);

/// Calls `visit(partition, offset, payload)` for every record now in `topic`.
///
/// # Errors
/// Fails on a broker error, a stall, or an error from `visit`.
pub fn read_topic(
    settings: &KafkaSettings,
    topic: &str,
    visit: impl FnMut(i32, i64, &[u8]) -> Result<(), KafkaIoError>,
) -> Result<u64, KafkaIoError> {
    read_range(settings, topic, None, visit)
}

/// Calls `visit` for at most the last `per_partition` records of each partition.
///
/// # Errors
/// Fails on a broker error, a stall, or an error from `visit`.
pub fn read_topic_tail(
    settings: &KafkaSettings,
    topic: &str,
    per_partition: i64,
    visit: impl FnMut(i32, i64, &[u8]) -> Result<(), KafkaIoError>,
) -> Result<u64, KafkaIoError> {
    read_range(settings, topic, Some(per_partition.max(0)), visit)
}

fn read_range(
    settings: &KafkaSettings,
    topic: &str,
    tail: Option<i64>,
    mut visit: impl FnMut(i32, i64, &[u8]) -> Result<(), KafkaIoError>,
) -> Result<u64, KafkaIoError> {
    let consumer: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", &settings.bootstrap)
        .set("group.id", "isp-kafka-verify")
        .set("enable.auto.commit", "false")
        .set("enable.auto.offset.store", "false")
        .set("isolation.level", "read_committed")
        .set("auto.offset.reset", "error")
        .set(
            "fetch.message.max.bytes",
            TOPIC_MAX_MESSAGE_BYTES.to_string(),
        )
        .create()?;
    let metadata = consumer.fetch_metadata(Some(topic), METADATA_TIMEOUT)?;
    let partitions: Vec<i32> = metadata
        .topics()
        .first()
        .filter(|t| t.error().is_none())
        .ok_or_else(|| KafkaIoError::Io(format!("topic {topic} does not exist")))?
        .partitions()
        .iter()
        .map(rdkafka::metadata::MetadataPartition::id)
        .collect();

    let mut assignment = TopicPartitionList::new();
    let mut pending: Vec<(i32, i64)> = Vec::new();
    let mut expected = 0u64;
    for partition in partitions {
        let (low, high) = consumer.fetch_watermarks(topic, partition, METADATA_TIMEOUT)?;
        let start = tail.map_or(low, |count| low.max(high.saturating_sub(count)));
        if high > start {
            assignment.add_partition_offset(topic, partition, Offset::Offset(start))?;
            pending.push((partition, high));
            expected += u64::try_from(high - start).unwrap_or(0);
        }
    }
    if pending.is_empty() {
        return Ok(0);
    }
    consumer.assign(&assignment)?;

    let mut seen = 0u64;
    let mut last_record = Instant::now();
    while !pending.is_empty() {
        let Some(result) = consumer.poll(POLL) else {
            if last_record.elapsed() > STALL_TIMEOUT {
                return Err(KafkaIoError::Io(format!(
                    "stalled after {seen} of {expected} records"
                )));
            }
            continue;
        };
        let message = result?;
        last_record = Instant::now();
        let (partition, offset) = (message.partition(), message.offset());
        if let Some(index) = pending.iter().position(|(p, _)| *p == partition) {
            let high = pending.get(index).map_or(0, |(_, h)| *h);
            if offset < high {
                visit(partition, offset, message.payload().unwrap_or_default())?;
                seen += 1;
            }
            if offset + 1 >= high {
                pending.swap_remove(index);
            }
        }
    }
    Ok(seen)
}
