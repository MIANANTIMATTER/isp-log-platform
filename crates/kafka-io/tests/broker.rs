//! Tests against a real single-node Kafka. Run with `make test-integration` (ADR 0015).
//! Every test uses its own topics and only synthetic or anonymized data.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use common::canonical::v1::IngestEnvelope;
use common::envelope::{ENVELOPE_VERSION, decode_envelope, encode_envelope};
use futures_executor::block_on;
use kafka_io::consumer::read_topic;
use kafka_io::metadata::topic_ids;
use kafka_io::replay::{replay, verify};
use kafka_io::{
    DurableProducer, KafkaIoError, KafkaSettings, TopicStatus, ensure_topics, partition_key,
    stream_id,
};
use pbjson_types::Timestamp;
use rdkafka::ClientConfig;
use rdkafka::admin::{AdminClient, AdminOptions};
use rdkafka::client::DefaultClientContext;

const BROKER: &str = "127.0.0.1:59092";
const WAIT: Duration = Duration::from_secs(30);

struct Fixture {
    dir: PathBuf,
    settings: KafkaSettings,
}

fn repo() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn settings_for(dir: &Path, prefix: &str, broker: &str) -> KafkaSettings {
    let example = fs::read_to_string(repo().join("configs/platform.example.yaml")).expect("read");
    let text = example
        .replacen("127.0.0.1:9092", broker, 1)
        .replacen("raw: raw.syslog", &format!("raw: {prefix}.raw"), 1)
        .replacen(
            "normalized: normalized.events",
            &format!("normalized: {prefix}.normalized"),
            1,
        )
        .replacen(
            "quarantine: quarantine.events",
            &format!("quarantine: {prefix}.quarantine"),
            1,
        )
        .replacen("partitions: 12", "partitions: 3", 1)
        .replacen("disk_budget_gib: 1000", "disk_budget_gib: 1", 1);
    let path = dir.join(format!("{prefix}-platform.yaml"));
    fs::write(&path, text).expect("write");
    KafkaSettings::load(&path).expect("settings")
}

impl Fixture {
    fn new(test: &str) -> Self {
        let prefix = format!("it-{test}-{}", std::process::id());
        let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join(&prefix);
        if dir.exists() {
            fs::remove_dir_all(&dir).expect("clean");
        }
        fs::create_dir_all(&dir).expect("dir");
        let settings = settings_for(&dir, &prefix, BROKER);
        wait_for_broker();
        let plan = ensure_topics(&settings, true).expect("topics");
        assert!(plan.is_clean(), "{}", plan.text());
        Self { dir, settings }
    }

    fn topics(&self) -> Vec<String> {
        vec![
            self.settings.raw_topic.clone(),
            self.settings.normalized_topic.clone(),
            self.settings.quarantine_topic.clone(),
        ]
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let topics = self.topics();
        let names: Vec<&str> = topics.iter().map(String::as_str).collect();
        let _ = block_on(admin().delete_topics(&names, &AdminOptions::new()));
        let _ = fs::remove_dir_all(&self.dir);
    }
}

fn admin() -> AdminClient<DefaultClientContext> {
    ClientConfig::new()
        .set("bootstrap.servers", BROKER)
        .create()
        .expect("admin")
}

fn wait_for_broker() {
    let deadline = Instant::now() + Duration::from_secs(90);
    loop {
        if topic_ids(BROKER, &["isp-readiness-probe".to_owned()]).is_ok() {
            return;
        }
        assert!(Instant::now() < deadline, "broker did not become ready");
        std::thread::sleep(Duration::from_millis(250));
    }
}

fn envelope(raw: &[u8], device: &str) -> Vec<u8> {
    encode_envelope(
        &IngestEnvelope {
            envelope_version: ENVELOPE_VERSION,
            receive_time_utc: Some(Timestamp {
                seconds: 1_795_029_601,
                nanos: 0,
            }),
            collector_id: "collector-test".to_owned(),
            source_address: "192.0.2.12".to_owned(),
            device_id: device.to_owned(),
            tenant_id: "tenant-example".to_owned(),
            raw_payload: raw.to_vec(),
            raw_length: raw.len() as u64,
            ingest_id: String::new(),
            replay_generation: 0,
            replay_of: String::new(),
        },
        8192,
    )
    .expect("encode")
}

fn run_compose(variable: &str) {
    let command = std::env::var(variable).unwrap_or_else(|_| panic!("{variable} is not set"));
    let status = Command::new("sh")
        .args(["-c", &command])
        .status()
        .expect("run");
    assert!(status.success(), "{variable} failed");
}

#[test]
#[ignore = "needs Kafka: make test-integration"]
fn topics_are_created_once_and_drift_is_only_reported() {
    let f = Fixture::new("topics");
    let first = ensure_topics(&f.settings, false).expect("report");
    assert!(first.is_clean(), "{}", first.text());
    assert!(first.topics.iter().all(|t| !t.created));
    assert_eq!(first.topics.len(), 3);
    let ids: BTreeSet<_> = first.topics.iter().map(|t| t.topic_id.clone()).collect();
    assert_eq!(ids.len(), 3, "each topic has its own id");

    let again = ensure_topics(&f.settings, true).expect("again");
    assert_eq!(
        again.topics[0].topic_id, first.topics[0].topic_id,
        "not recreated"
    );

    // A different configuration is reported and the live topic is left alone, even with --apply.
    let mut wanted = f.settings.clone();
    wanted.retention_hours = 48;
    wanted.partitions = 6;
    let drift = ensure_topics(&wanted, true).expect("drift");
    assert!(!drift.is_clean());
    let TopicStatus::Drift(fields) = &drift.topics[0].status else {
        unreachable!("{}", drift.text());
    };
    assert!(
        fields.iter().any(|x| x.starts_with("partitions 3")),
        "{fields:?}"
    );
    assert!(
        fields.iter().any(|x| x.starts_with("retention.ms")),
        "{fields:?}"
    );
    assert!(ensure_topics(&f.settings, false).expect("after").is_clean());

    let mut missing = f.settings.clone();
    missing.raw_topic = format!("{}-absent", f.settings.raw_topic);
    let plan = ensure_topics(&missing, false).expect("report only");
    assert_eq!(plan.topics[0].status, TopicStatus::Missing);
    assert!(
        !topic_ids(BROKER, std::slice::from_ref(&missing.raw_topic))
            .expect("ids")
            .contains_key(&missing.raw_topic),
        "report mode must not create a topic"
    );
}

#[test]
#[ignore = "needs Kafka: make test-integration"]
fn a_recreated_topic_gets_a_new_identity() {
    let f = Fixture::new("incarnation");
    let topic = f.settings.raw_topic.clone();
    let before = ensure_topics(&f.settings, false).expect("plan").topics[0]
        .topic_id
        .clone()
        .expect("id");
    block_on(admin().delete_topics(&[topic.as_str()], &AdminOptions::new())).expect("delete");
    let deadline = Instant::now() + WAIT;
    let after = loop {
        // Deletion is asynchronous, so retry until the broker accepts the new topic.
        if let Ok(plan) = ensure_topics(&f.settings, true)
            && let Some(id) = plan.topics[0].topic_id.clone()
            && id != before
        {
            break id;
        }
        assert!(Instant::now() < deadline, "topic was not recreated");
        std::thread::sleep(Duration::from_millis(250));
    };
    assert_ne!(stream_id(&topic, &before, 0), stream_id(&topic, &after, 0));
}

#[test]
#[ignore = "needs Kafka: make test-integration"]
fn every_record_arrives_once_with_per_key_order() {
    let f = Fixture::new("delivery");
    let producer = DurableProducer::new(&f.settings).expect("producer");
    const RECORDS: u64 = 5_000;
    for i in 0..RECORDS {
        let device = if i % 2 == 0 { "dev-even" } else { "dev-hot" };
        let buckets = if device == "dev-hot" { 96 } else { 1 };
        let raw = format!("{device} {i} line \u{7f}");
        producer
            .send(
                &f.settings.raw_topic,
                &partition_key(device, buckets, i),
                &envelope(raw.as_bytes(), device),
                WAIT,
            )
            .expect("send");
    }
    let counts = producer.flush(WAIT).expect("flush");
    assert_eq!((counts.acknowledged, counts.failed), (RECORDS, 0));

    let mut seen = BTreeSet::new();
    let mut even_partitions = BTreeSet::new();
    let mut hot_partitions = BTreeSet::new();
    let mut last_even = None;
    read_topic(
        &f.settings,
        &f.settings.raw_topic,
        |partition, _, payload| {
            let e = decode_envelope(payload, 8192).expect("envelope");
            let text = String::from_utf8(e.raw_payload).expect("utf8");
            let number: u64 = text
                .split(' ')
                .nth(1)
                .expect("number")
                .parse()
                .expect("number");
            assert!(seen.insert(number), "duplicate record {number}");
            if e.device_id == "dev-even" {
                even_partitions.insert(partition);
                assert!(last_even.is_none_or(|last| number > last), "out of order");
                last_even = Some(number);
            } else {
                hot_partitions.insert(partition);
            }
            Ok(())
        },
    )
    .expect("read");
    assert_eq!(seen.len() as u64, RECORDS);
    assert_eq!(
        even_partitions.len(),
        1,
        "a normal device stays on one partition"
    );
    assert!(hot_partitions.len() > 1, "a hot device spreads");
}

#[test]
#[ignore = "needs Kafka and restart commands: make test-integration"]
fn a_broker_crash_loses_no_acknowledged_record_and_adds_no_duplicate() {
    let f = Fixture::new("crash");
    let producer = Arc::new(DurableProducer::new(&f.settings).expect("producer"));
    let (stop, sent) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicU64::new(0)),
    );
    let writer = {
        let (producer, stop, sent, topic) = (
            producer.clone(),
            stop.clone(),
            sent.clone(),
            f.settings.raw_topic.clone(),
        );
        std::thread::spawn(move || {
            while !stop.load(Ordering::Relaxed) {
                let i = sent.load(Ordering::Relaxed);
                let raw = format!("crash {i}");
                producer
                    .send(
                        &topic,
                        &partition_key("dev-crash", 8, i),
                        &envelope(raw.as_bytes(), "dev-crash"),
                        Duration::from_secs(90),
                    )
                    .expect("send");
                sent.fetch_add(1, Ordering::Relaxed);
                if i % 200 == 0 {
                    std::thread::sleep(Duration::from_millis(5));
                }
            }
        })
    };
    while sent.load(Ordering::Relaxed) < 2_000 {
        std::thread::sleep(Duration::from_millis(10));
    }
    run_compose("ISP_TEST_KAFKA_KILL");
    let during = sent.load(Ordering::Relaxed);
    std::thread::sleep(Duration::from_secs(2));
    run_compose("ISP_TEST_KAFKA_START");
    wait_for_broker();
    let deadline = Instant::now() + Duration::from_secs(60);
    while sent.load(Ordering::Relaxed) < during + 2_000 {
        assert!(Instant::now() < deadline, "producing did not resume");
        std::thread::sleep(Duration::from_millis(20));
    }
    stop.store(true, Ordering::Relaxed);
    writer.join().expect("writer");
    let counts = producer
        .flush(Duration::from_secs(120))
        .expect("all confirmed");
    assert_eq!(counts.failed, 0);
    assert_eq!(counts.acknowledged, sent.load(Ordering::Relaxed));

    let mut seen: BTreeMap<u64, u32> = BTreeMap::new();
    read_topic(&f.settings, &f.settings.raw_topic, |_, _, payload| {
        let e = decode_envelope(payload, 8192).expect("envelope");
        let text = String::from_utf8(e.raw_payload).expect("utf8");
        let number = text
            .split(' ')
            .nth(1)
            .expect("number")
            .parse()
            .expect("number");
        *seen.entry(number).or_default() += 1;
        Ok(())
    })
    .expect("read");
    assert_eq!(seen.len() as u64, counts.acknowledged, "no record lost");
    assert!(seen.values().all(|c| *c == 1), "no record duplicated");
}

#[test]
#[ignore = "needs Kafka: make test-integration"]
fn a_full_queue_is_back_pressure_and_never_a_silent_drop() {
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join("it-backpressure");
    fs::create_dir_all(&dir).expect("dir");
    // Nothing listens on this port, so records can only pile up in the bounded queue.
    let mut settings = settings_for(&dir, "it-backpressure", "127.0.0.1:1");
    settings.queue_max_messages = 1_000;
    let producer = DurableProducer::new(&settings).expect("producer");
    let payload = envelope(b"queued", "dev-a");
    let mut accepted = 0u64;
    let refused = loop {
        match producer.send(&settings.raw_topic, "dev-a", &payload, Duration::ZERO) {
            Ok(()) => accepted += 1,
            Err(error) => break error,
        }
        assert!(accepted <= 1_000, "the queue must be bounded");
    };
    assert!(
        matches!(refused, KafkaIoError::Backpressure(_)),
        "{refused:?}"
    );
    assert_eq!(accepted, 1_000);
    let counts = producer.counts();
    assert_eq!(counts.enqueued, accepted);
    assert!(counts.backpressure_waits >= 1);
    assert!(
        producer.flush(Duration::from_secs(1)).is_err(),
        "unconfirmed records must be reported"
    );
    fs::remove_dir_all(&dir).expect("clean");
}

#[test]
#[ignore = "needs Kafka: make test-integration"]
fn an_oversized_record_is_refused_and_counted() {
    let f = Fixture::new("oversized");
    let producer = DurableProducer::new(&f.settings).expect("producer");
    let too_big = vec![b'x'; f.settings.max_record_bytes() + 1];
    let error = producer
        .send(&f.settings.raw_topic, "dev-a", &too_big, WAIT)
        .expect_err("refused");
    assert!(matches!(error, KafkaIoError::Delivery(_)));
    assert_eq!(producer.counts().failed, 1);
}

#[test]
#[ignore = "needs Kafka: make test-integration"]
fn replay_keeps_every_line_byte_for_byte() {
    let f = Fixture::new("replay");
    let minute = f.dir.join("archive/2026/11/19/00");
    fs::create_dir_all(&minute).expect("dir");
    let mut content = Vec::new();
    for name in ["udp-snat-basic", "repeated-message", "identical-duplicates"] {
        content.extend(
            fs::read(repo().join(format!("tests/fixtures/mikrotik/{name}.log"))).expect("fixture"),
        );
    }
    content.extend_from_slice(b"line with a bad byte \xff inside\n\x1a\n\n");
    fs::write(minute.join("20.log"), &content).expect("write");
    let archive = f.dir.join("archive");
    let inputs = vec![archive.clone()];

    let inventory = repo().join("configs/devices.example.yaml");
    let report = replay(
        &f.settings,
        &inventory,
        "tenant-example",
        &inputs,
        "Asia/Karachi",
    )
    .expect("replay");
    let lines = content.iter().filter(|b| **b == b'\n').count() as u64;
    assert_eq!(report.fingerprint.lines, lines);
    assert_eq!(report.delivery.acknowledged, lines);
    assert!(report.resolved > 0 && report.unresolved >= 3);
    let checked = verify(&f.settings, &inputs).expect("verify");
    assert!(checked.matches(), "{checked:?}");

    // One changed byte in the input must be detected.
    let mut changed = content.clone();
    changed[10] ^= 1;
    fs::write(minute.join("20.log"), &changed).expect("write");
    assert!(!verify(&f.settings, &inputs).expect("verify").matches());
}
