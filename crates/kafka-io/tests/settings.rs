//! Kafka settings and topic definitions. These tests need no broker.

use std::fs;
use std::path::{Path, PathBuf};

use kafka_io::KafkaSettings;

fn example() -> String {
    fs::read_to_string(
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../configs/platform.example.yaml"),
    )
    .expect("example")
}

fn write(name: &str, text: &str) -> PathBuf {
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join("kafka-settings");
    fs::create_dir_all(&dir).expect("dir");
    let path = dir.join(name);
    fs::write(&path, text).expect("write");
    path
}

#[test]
fn the_example_defines_three_durable_topics() {
    let settings = KafkaSettings::load(&write("ok.yaml", &example())).expect("settings");
    let specs = settings.topic_specs();
    assert_eq!(
        specs.iter().map(|s| s.name.as_str()).collect::<Vec<_>>(),
        ["raw.syslog", "normalized.events", "quarantine.events"]
    );
    for spec in &specs {
        assert_eq!((spec.partitions, spec.replication_factor), (12, 1));
        assert_eq!(spec.configs["cleanup.policy"], "delete");
        assert_eq!(spec.configs["unclean.leader.election.enable"], "false");
        assert_eq!(spec.configs["min.insync.replicas"], "1");
        assert_eq!(spec.configs["flush.ms"], "1000");
        assert_eq!(spec.configs["compression.type"], "producer");
    }
    assert_eq!(specs[0].configs["retention.ms"], "86400000");
    assert_eq!(specs[2].configs["retention.ms"], "604800000");
}

#[test]
fn retention_never_exceeds_the_disk_budget() {
    let settings = KafkaSettings::load(&write("budget.yaml", &example())).expect("settings");
    let total: u64 = settings
        .topic_specs()
        .iter()
        .map(|s| {
            s.configs["retention.bytes"].parse::<u64>().expect("bytes")
                * u64::try_from(s.partitions).expect("partitions")
        })
        .sum();
    let budget = settings.disk_budget_gib * 1024 * 1024 * 1024;
    assert!(total <= budget);
    assert!(total > budget / 100 * 99, "the budget should be used");
}

#[test]
fn unsafe_settings_are_refused() {
    for (name, from, to) in [
        ("remote.yaml", "127.0.0.1:9092", "192.0.2.10:9092"),
        ("acks.yaml", "acks: all", "acks: \"1\""),
        (
            "idempotence.yaml",
            "enable_idempotence: true",
            "enable_idempotence: false",
        ),
        ("shares.yaml", "raw: 45", "raw: 46"),
        (
            "partitioner.yaml",
            "partitioner: murmur2_random",
            "partitioner: random",
        ),
        (
            "queue.yaml",
            "queue_max_messages: 200000",
            "queue_max_messages: 0",
        ),
        ("flush.yaml", "flush_ms: 1000 ", "flush_ms: 0 "),
    ] {
        let text = example();
        assert!(text.contains(from), "{from}");
        let path = write(name, &text.replacen(from, to, 1));
        assert!(
            KafkaSettings::load(&path).is_err(),
            "{name} must be refused"
        );
    }
}

#[test]
fn flushing_can_be_left_to_the_operating_system_only_explicitly() {
    let text = example().replacen("flush_ms: 1000 ", "flush_ms: null ", 1);
    let settings = KafkaSettings::load(&write("os-flush.yaml", &text)).expect("settings");
    assert_eq!(settings.flush_ms, None);
    assert!(!settings.topic_specs()[0].configs.contains_key("flush.ms"));
}
