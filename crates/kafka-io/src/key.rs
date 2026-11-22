//! Partition keys (D-32, ADR 0019) and stream identity (ADR 0008).

/// Buckets for records from an unknown sender, so a flood cannot fill one partition.
pub const UNKNOWN_KEY_BUCKETS: u32 = 12;

/// The partition key of a record.
///
/// A normal device uses its id, which keeps its records in order. A device with
/// `partitioning.key_buckets` above 1 spreads per line, because one router can carry most of the
/// traffic. Records are never merged or dropped by key: identity comes from the Kafka offset.
#[must_use]
pub fn partition_key(device_id: &str, key_buckets: u32, sequence: u64) -> String {
    if device_id.is_empty() {
        format!("unknown/{}", sequence % u64::from(UNKNOWN_KEY_BUCKETS))
    } else if key_buckets <= 1 {
        device_id.to_owned()
    } else {
        format!("{device_id}/{}", sequence % u64::from(key_buckets))
    }
}

/// The stream part of `event_id`. The topic id changes if a topic is recreated, so offsets that
/// restart at 0 can never collide with old events (ADR 0008).
#[must_use]
pub fn stream_id(topic: &str, topic_id: &str, partition: i32) -> String {
    format!("kafka:{topic}:{topic_id}/{partition}")
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;

    #[test]
    fn a_normal_device_keeps_one_key() {
        for sequence in [0, 1, 99] {
            assert_eq!(partition_key("dev-a", 1, sequence), "dev-a");
            assert_eq!(partition_key("dev-a", 0, sequence), "dev-a");
        }
    }

    #[test]
    fn a_hot_device_spreads_over_its_buckets() {
        let keys: BTreeSet<String> = (0..1000).map(|s| partition_key("dev-a", 96, s)).collect();
        assert_eq!(keys.len(), 96);
        assert!(keys.iter().all(|k| k.starts_with("dev-a/")));
    }

    #[test]
    fn unknown_senders_are_bounded() {
        let keys: BTreeSet<String> = (0..1000).map(|s| partition_key("", 1, s)).collect();
        assert_eq!(keys.len(), UNKNOWN_KEY_BUCKETS as usize);
    }

    #[test]
    fn a_recreated_topic_gets_a_new_stream() {
        let old = stream_id("raw.syslog", "11111111-1111-1111-1111-111111111111", 3);
        let new = stream_id("raw.syslog", "22222222-2222-2222-2222-222222222222", 3);
        assert_eq!(
            old,
            "kafka:raw.syslog:11111111-1111-1111-1111-111111111111/3"
        );
        assert_ne!(old, new);
    }
}
