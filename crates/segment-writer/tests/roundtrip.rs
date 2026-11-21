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
    let events = fixture_events();
    assert_eq!(events.len(), 41);
    let batch = encode(&events).expect("encode");
    assert_eq!(batch.num_rows(), 41);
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
    assert_eq!(summary.rows_written, 41);

    let mut read = Vec::new();
    for path in list_manifests(&dir).expect("list") {
        let manifest = verify_segment(&path).expect("verify");
        assert_eq!(manifest.segment_format_version, SEGMENT_FORMAT_VERSION);
        assert_eq!(manifest.codec, "zstd");
        assert_eq!(manifest.parser_versions, ["mikrotik-firewall-nat@0.2.0"]);
        assert_eq!(manifest.sha256.len(), 64);
        read.extend(read_events(&path.with_file_name(&manifest.file)).expect("read"));
    }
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
