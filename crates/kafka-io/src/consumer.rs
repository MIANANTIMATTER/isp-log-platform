//! Reads a topic from start to its current end, for verification. It commits no offsets.

use std::time::{Duration, Instant};

use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::error::KafkaError;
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

/// Calls `visit` for the records in each `(partition, start, end)` half-open range.
///
/// # Errors
/// Fails on a broker error, a stall, or an error from `visit`.
pub fn read_ranges(
    settings: &KafkaSettings,
    topic: &str,
    ranges: &[(i32, i64, i64)],
    visit: impl FnMut(i32, i64, &[u8]) -> Result<(), KafkaIoError>,
) -> Result<u64, KafkaIoError> {
    let consumer = verify_consumer(settings)?;
    let plan: Vec<(i32, i64, i64)> = ranges.iter().copied().filter(|(_, s, e)| e > s).collect();
    read_plan(&consumer, topic, &plan, visit)
}

fn verify_consumer(settings: &KafkaSettings) -> Result<BaseConsumer, KafkaIoError> {
    Ok(ClientConfig::new()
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
        // A transactional topic ends in a control record that is never delivered.
        .set("enable.partition.eof", "true")
        .create()?)
}

fn read_range(
    settings: &KafkaSettings,
    topic: &str,
    tail: Option<i64>,
    visit: impl FnMut(i32, i64, &[u8]) -> Result<(), KafkaIoError>,
) -> Result<u64, KafkaIoError> {
    let consumer = verify_consumer(settings)?;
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

    let mut plan = Vec::with_capacity(partitions.len());
    for partition in partitions {
        let (low, high) = consumer.fetch_watermarks(topic, partition, METADATA_TIMEOUT)?;
        let start = tail.map_or(low, |count| low.max(high.saturating_sub(count)));
        if high > start {
            plan.push((partition, start, high));
        }
    }
    read_plan(&consumer, topic, &plan, visit)
}

fn read_plan(
    consumer: &BaseConsumer,
    topic: &str,
    plan: &[(i32, i64, i64)],
    mut visit: impl FnMut(i32, i64, &[u8]) -> Result<(), KafkaIoError>,
) -> Result<u64, KafkaIoError> {
    let mut assignment = TopicPartitionList::new();
    let mut pending: Vec<(i32, i64)> = Vec::with_capacity(plan.len());
    let mut expected = 0u64;
    for (partition, start, end) in plan {
        assignment.add_partition_offset(topic, *partition, Offset::Offset(*start))?;
        pending.push((*partition, *end));
        expected += u64::try_from(end - start).unwrap_or(0);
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
        let message = match result {
            Ok(message) => message,
            Err(KafkaError::PartitionEOF(partition)) => {
                pending.retain(|(p, _)| *p != partition);
                continue;
            }
            Err(error) => return Err(error.into()),
        };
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
