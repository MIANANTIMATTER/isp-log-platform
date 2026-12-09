//! Every golden event must survive Parquet exactly, including new event models.

use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};

use common::canonical::v1::{
    CanonicalEvent, ConnectionState, EventType, IngestRef, IpFamily, NatEventAction, NatType,
    Protocol, TcpFlag, TranslationDirection,
};
use pbjson_types::Timestamp;
use segment_writer::schema::{SEGMENT_FORMAT_VERSION, decode, encode, segment_schema};
use segment_writer::{SegmentConfig, SegmentWriter, list_manifests, read_events, verify_segment};
use serde::Deserialize;

#[derive(Deserialize)]
struct Expected {
    events: Vec<CanonicalEvent>,
}

fn fixture_events() -> Vec<CanonicalEvent> {
    fn walk(dir: &Path, out: &mut Vec<PathBuf>) {
        for entry in fs::read_dir(dir).expect("list") {
            let path = entry.expect("entry").path();
            if path.is_dir() {
                walk(&path, out);
            } else if path.to_string_lossy().ends_with(".expected.json") {
                out.push(path);
            }
        }
    }
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures");
    let mut files = Vec::new();
    walk(&root, &mut files);
    files.sort();
    files
        .iter()
        .flat_map(|f| {
            let text = fs::read_to_string(f).expect("read");
            serde_json::from_str::<Expected>(&text)
                .expect("parse")
                .events
        })
        .collect()
}

fn sandbox(name: &str) -> PathBuf {
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("roundtrip-{name}"));
    if dir.exists() {
        fs::remove_dir_all(&dir).expect("clean");
    }
    dir
}

fn lifecycle_event(block: bool) -> CanonicalEvent {
    let mut e = fixture_events().remove(0);
    e.event_type = if block {
        EventType::NatPortBlock
    } else {
        EventType::NatSession
    } as i32;
    e.nat_event_action = NatEventAction::Create as i32;
    e.session_id = Some("session-0001".into());
    e.session_start_utc = e.event_time_utc;
    e.session_end_utc = e.event_time_utc.map(|t| Timestamp {
        seconds: t.seconds + 60,
        nanos: 5,
    });
    e.vrf = "vrf-example".into();
    e.destination_ip.clear();
    e.destination_port = None;
    e.connection_state = ConnectionState::Unspecified as i32;
    e.packet_length = None;
    if block {
        e.protocol = Protocol::Unspecified as i32;
        e.protocol_number = None;
        e.source_port = None;
        e.private_port = None;
        e.public_port = None;
        e.public_port_start = Some(0);
        e.public_port_end = Some(65_535);
    }
    e
}

fn ipv6_event() -> CanonicalEvent {
    let mut e = fixture_events().remove(0);
    e.event_type = EventType::FirewallConnection as i32;
    e.ip_family = IpFamily::Ipv6 as i32;
    e.source_ip = "2001:db8::1".into();
    e.destination_ip = "2001:db8:ffff::2".into();
    e.nat_type = NatType::None as i32;
    e.translation_direction = TranslationDirection::Unspecified as i32;
    e.private_ip.clear();
    e.private_port = None;
    e.public_ip.clear();
    e.public_port = None;
    e.tcp_flags = vec![TcpFlag::Ack as i32, TcpFlag::Psh as i32];
    e.protocol = Protocol::Tcp as i32;
    e.protocol_number = Some(6);
    e.warnings = vec!["a warning".into()];
    e.parse_status = common::canonical::v1::ParseStatus::OkWithWarnings as i32;
    e.extensions = HashMap::from([("mikrotik.key".to_owned(), "value".to_owned())]);
    e.bytes = Some(u64::MAX);
    e.packets = Some(0);
    e.event_time_utc = e.event_time_utc.map(|t| Timestamp {
        seconds: t.seconds,
        nanos: 999_999_999,
    });
    e.ingest_ref = Some(IngestRef {
        stream: "kafka:raw.syslog:topic-id/3".into(),
        position: u64::MAX,
    });
    e.event_id = format!("kafka:raw.syslog:topic-id/3@{}", u64::MAX);
    e
}

#[test]
fn every_golden_event_survives_a_batch_exactly() {
    // 41 MikroTik and malformed events, 10 BNG session events (ADR 0033).
    let events = fixture_events();
    assert_eq!(events.len(), 51);
    let batch = encode(&events).expect("encode");
    assert_eq!(batch.num_rows(), 51);
    assert_eq!(decode(&batch).expect("decode"), events);
}

#[test]
fn other_event_models_survive_a_batch_exactly() {
    let events = vec![lifecycle_event(false), lifecycle_event(true), ipv6_event()];
    let batch = encode(&events).expect("encode");
    assert_eq!(decode(&batch).expect("decode"), events);
}

#[test]
fn every_golden_event_survives_parquet_exactly() {
    let dir = sandbox("parquet");
    let mut config = SegmentConfig::new(dir.clone());
    // The fixtures span weeks and include deliberately odd clocks; keep them all on time.
    config.allowed_lateness_seconds = 86_400;
    let mut events = fixture_events();
    let mut writer = SegmentWriter::new(config).expect("writer");
    for e in &events {
        writer.push(e.clone()).expect("push");
    }
    let summary = writer.finish().expect("finish");
    assert_eq!(summary.rows_written, 51);

    let mut read = Vec::new();
    let mut parsers = std::collections::BTreeSet::new();
    for path in list_manifests(&dir).expect("list") {
        let manifest = verify_segment(&path).expect("verify");
        assert_eq!(manifest.segment_format_version, SEGMENT_FORMAT_VERSION);
        assert_eq!(manifest.codec, "zstd");
        assert!(!manifest.parser_versions.is_empty());
        parsers.extend(manifest.parser_versions.clone());
        assert_eq!(manifest.sha256.len(), 64);
        read.extend(read_events(&path.with_file_name(&manifest.file)).expect("read"));
    }
    assert_eq!(
        parsers.into_iter().collect::<Vec<_>>(),
        ["bng-nat-session@0.1.0", "mikrotik-firewall-nat@0.2.0"]
    );
    let key = |e: &CanonicalEvent| e.event_id.clone();
    events.sort_by_key(key);
    read.sort_by_key(key);
    assert_eq!(read, events);
    fs::remove_dir_all(dir).expect("clean");
}

#[test]
fn the_column_layout_is_stable() {
    // A change here is a segment format change: it needs an ADR and a version bump.
    let schema = segment_schema().expect("schema");
    let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    assert_eq!(names.len(), 61);
    assert_eq!(names[0], "tenant_id");
    assert_eq!(names[2], "event_time_utc");
    assert!(!names.contains(&"event_id"), "event_id is derived");
    assert!(!names.contains(&"syslog_hostname"), "field 26 is retired");
    for ip in ["source_ip", "destination_ip", "private_ip", "public_ip"] {
        let field = schema.field_with_name(ip).expect("ip column");
        assert_eq!(
            field.data_type(),
            &arrow_schema::DataType::FixedSizeBinary(16)
        );
    }
}

#[test]
fn footer_ip_ranges_match_the_rows() {
    let dir = sandbox("ip-ranges");
    let mut config = SegmentConfig::new(dir.clone());
    config.allowed_lateness_seconds = 86_400;
    let mut writer = SegmentWriter::new(config).expect("writer");
    for e in fixture_events() {
        writer.push(e).expect("push");
    }
    writer.finish().expect("finish");
    let bytes = |text: &str| match text.parse::<std::net::IpAddr>().expect("ip") {
        std::net::IpAddr::V4(v4) => v4.to_ipv6_mapped().octets().to_vec(),
        std::net::IpAddr::V6(v6) => v6.octets().to_vec(),
    };
    for path in list_manifests(&dir).expect("list") {
        let manifest = verify_segment(&path).expect("verify");
        let parquet = path.with_file_name(&manifest.file);
        let events = read_events(&parquet).expect("read");
        let ranges = segment_writer::manifest::ip_ranges(&parquet).expect("ranges");
        assert_eq!(ranges.len(), 4);
        for range in ranges {
            let values: Vec<Vec<u8>> = events
                .iter()
                .map(|e| match range.column.as_str() {
                    "public_ip" => bytes(&e.public_ip),
                    "private_ip" => bytes(&e.private_ip),
                    "source_ip" => bytes(&e.source_ip),
                    _ => bytes(&e.destination_ip),
                })
                .collect();
            assert_eq!(
                &range.min,
                values.iter().min().expect("min"),
                "{}",
                range.column
            );
            assert_eq!(
                &range.max,
                values.iter().max().expect("max"),
                "{}",
                range.column
            );
        }
    }
    fs::remove_dir_all(dir).expect("clean");
}

#[test]
fn footer_receive_times_match_the_rows() {
    // ADR 0024: range reconciliation selects files by these bounds, so they must be exact.
    let dir = sandbox("receive-range");
    let mut config = SegmentConfig::new(dir.clone());
    config.allowed_lateness_seconds = 86_400;
    let mut writer = SegmentWriter::new(config).expect("writer");
    for e in fixture_events() {
        writer.push(e).expect("push");
    }
    writer.finish().expect("finish");
    let mut files = 0;
    for path in list_manifests(&dir).expect("list") {
        let manifest = verify_segment(&path).expect("verify");
        let parquet = path.with_file_name(&manifest.file);
        let times: Vec<i64> = read_events(&parquet)
            .expect("read")
            .iter()
            .map(|e| {
                segment_writer::schema::to_nanos(e.receive_time_utc.as_ref().expect("receive time"))
            })
            .collect();
        let range = segment_writer::manifest::receive_time_range(&parquet).expect("range");
        assert_eq!(
            range,
            Some((
                *times.iter().min().expect("min"),
                *times.iter().max().expect("max")
            ))
        );
        files += 1;
    }
    assert!(files > 0);
    fs::remove_dir_all(dir).expect("clean");
}

struct RecordingSink {
    seen: std::sync::Arc<std::sync::Mutex<Vec<String>>>,
    fail: bool,
}

impl segment_writer::PublishSink for RecordingSink {
    fn published(
        &mut self,
        manifest_path: &Path,
        manifest: &segment_writer::Manifest,
    ) -> Result<(), segment_writer::SegmentError> {
        // The segment must already be complete and verifiable when the sink hears about it.
        assert_eq!(&verify_segment(manifest_path).expect("verify"), manifest);
        self.seen.lock().expect("lock").push(manifest.file.clone());
        if self.fail {
            return Err(segment_writer::SegmentError::Catalog("down".to_owned()));
        }
        Ok(())
    }
}

#[test]
fn the_sink_hears_about_each_segment_after_it_is_published() {
    let dir = sandbox("sink");
    let mut config = SegmentConfig::new(dir.clone());
    config.allowed_lateness_seconds = 86_400;
    let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let sink = RecordingSink {
        seen: seen.clone(),
        fail: false,
    };
    let mut writer = SegmentWriter::new(config)
        .expect("writer")
        .with_sink(Box::new(sink));
    for e in fixture_events() {
        writer.push(e).expect("push");
    }
    let summary = writer.finish().expect("finish");
    assert_eq!(seen.lock().expect("lock").len() as u64, summary.segments);
    fs::remove_dir_all(dir).expect("clean");
}

#[test]
fn a_sink_failure_is_reported_and_the_segment_stays_on_disk() {
    let dir = sandbox("sink-fail");
    let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let sink = RecordingSink {
        seen: seen.clone(),
        fail: true,
    };
    let mut writer = SegmentWriter::new(SegmentConfig::new(dir.clone()))
        .expect("writer")
        .with_sink(Box::new(sink));
    writer.push(fixture_events().remove(0)).expect("push");
    let error = writer.finish().expect_err("must fail");
    assert_eq!(error.exit_code(), 6);
    let manifests = list_manifests(&dir).expect("list");
    assert_eq!(manifests.len(), 1);
    verify_segment(&manifests[0]).expect("still valid");
    fs::remove_dir_all(dir).expect("clean");
}
