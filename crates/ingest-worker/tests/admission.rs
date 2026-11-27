//! Every quarantine reason through the worker's real path: envelope, identity, admission, parser.
//! Driven by `tests/fixtures/admission/cases.yaml`. All names and addresses are fictional.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use common::canonical::v1::{CanonicalEvent, IngestEnvelope, QuarantineReason, QuarantineRecord};
use common::envelope::ENVELOPE_VERSION;
use common::validation::{ValidationLimits, validate_event, validate_quarantine};
use ingest_worker::dedupe::SeenIds;
use ingest_worker::process::{Engine, Output, Processed, RawRecord, process};
use ingest_worker::run::registry;
use inventory::{PlatformSettings, Snapshot, load_inventory};
use jiff::tz::TimeZone;
use kafka_io::archive_ref;
use parser_core::ParserLimits;
use parser_core::admission::{AdmissionLimits, AdmissionMode};
use pbjson_types::Timestamp;
use prost::Message;
use serde::Deserialize;

const MAX_MESSAGE: usize = 8192;
const STREAM: &str = "kafka:raw.syslog:00000000-0000-0000-0000-000000000000/0";
const ALL_REASONS: usize = 21;

#[derive(Deserialize)]
struct CaseFile {
    receive: String,
    good: String,
    cases: Vec<Case>,
}

#[derive(Deserialize)]
struct Case {
    id: String,
    source: String,
    receive: Option<String>,
    line: Option<String>,
    raw_hex: Option<String>,
    size: Option<usize>,
    #[serde(default)]
    replace: Vec<(String, String)>,
    reason: Option<String>,
    l5: Option<String>,
    #[allow(dead_code)]
    flags: Option<Vec<String>>,
}

fn fixtures() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/admission")
}

fn snapshot() -> Snapshot {
    let settings = PlatformSettings::offline(AdmissionLimits::default());
    Snapshot::new(load_inventory(&fixtures().join("devices.yaml"), &settings).expect("inventory"))
}

fn cases() -> CaseFile {
    let text = std::fs::read_to_string(fixtures().join("cases.yaml")).expect("cases");
    serde_yaml_ng::from_str(&text).expect("parse cases")
}

fn time(text: &str) -> Timestamp {
    let t: jiff::Timestamp = text.parse().expect("time");
    Timestamp {
        seconds: t.as_second(),
        nanos: t.subsec_nanosecond(),
    }
}

fn raw_bytes(case: &Case, good: &str) -> Vec<u8> {
    if let Some(hex) = &case.raw_hex {
        return (0..hex.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).expect("hex"))
            .collect();
    }
    if let Some(size) = case.size {
        return vec![b'x'; size];
    }
    let mut text = case.line.clone().unwrap_or_else(|| good.to_owned());
    for (from, to) in &case.replace {
        assert!(text.contains(from.as_str()), "{}: {from}", case.id);
        let count = if case.replace.len() > 1 {
            1
        } else {
            usize::MAX
        };
        text = text.replacen(from.as_str(), to, count);
    }
    text.into_bytes()
}

fn envelope(raw: &[u8], source: &str, receive: Timestamp) -> IngestEnvelope {
    IngestEnvelope {
        envelope_version: ENVELOPE_VERSION,
        receive_time_utc: Some(receive),
        collector_id: "collector-test".to_owned(),
        source_address: source.to_owned(),
        device_id: String::new(),
        tenant_id: String::new(),
        raw_payload: raw.get(..MAX_MESSAGE).unwrap_or(raw).to_vec(),
        raw_length: raw.len() as u64,
        ingest_id: format!("{:032x}", 1),
        replay_generation: 0,
        replay_of: String::new(),
    }
}

fn run_record(snap: &Snapshot, mode: AdmissionMode, payload: Vec<u8>) -> Processed {
    let registry = registry().expect("registry");
    let zone = TimeZone::get("Asia/Karachi").expect("zone");
    let engine = Engine {
        directory: snap,
        registry: &registry,
        limits: ParserLimits::default(),
        admission: AdmissionLimits {
            mode,
            late_window_seconds: 86_400,
        },
        archive_zone: &zone,
    };
    let record = RawRecord {
        partition: 0,
        offset: 42,
        payload,
        broker_time_ms: Some(1_795_029_601_000),
    };
    process(&engine, STREAM, &record)
}

fn reason_name(value: i32) -> &'static str {
    QuarantineReason::try_from(value)
        .expect("reason")
        .as_str_name()
        .trim_start_matches("QUARANTINE_REASON_")
}

fn decode_event(payload: &[u8]) -> CanonicalEvent {
    CanonicalEvent::decode(payload).expect("event")
}

fn decode_quarantine(payload: &[u8]) -> QuarantineRecord {
    QuarantineRecord::decode(payload).expect("quarantine record")
}

#[test]
fn every_reason_is_produced_through_the_worker_with_the_original_bytes() {
    let file = cases();
    let snap = snapshot();
    let validation = ValidationLimits::default();
    let mut seen = BTreeSet::new();
    let mut failures = Vec::new();
    for case in &file.cases {
        let raw = raw_bytes(case, &file.good);
        let receive = time(case.receive.as_deref().unwrap_or(&file.receive));
        for mode in [AdmissionMode::Enforce, AdmissionMode::Monitor] {
            let payload = envelope(&raw, &case.source, receive).encode_to_vec();
            let done = run_record(&snap, mode, payload);
            let expected = match (&case.reason, &case.l5, mode) {
                (Some(reason), _, _) => Some(reason.as_str()),
                (None, Some(reason), AdmissionMode::Enforce) => Some(reason.as_str()),
                _ => None,
            };
            match (&done.output, expected) {
                (Output::Quarantine(bytes, reason), Some(want)) => {
                    let record = decode_quarantine(bytes);
                    if reason_name(*reason) != want {
                        failures.push(format!("{}: got {}", case.id, reason_name(*reason)));
                    }
                    if let Err(error) = validate_quarantine(&record, &validation) {
                        failures.push(format!("{}: invalid record {error:?}", case.id));
                    }
                    if !raw.starts_with(&record.raw_payload)
                        || record.raw_length != raw.len() as u64
                    {
                        failures.push(format!("{}: evidence was not kept", case.id));
                    }
                    // ADR 0023: the forward's receipt id travels with the record.
                    if record.ingest_id != format!("{:032x}", 1) {
                        failures.push(format!("{}: ingest id {:?}", case.id, record.ingest_id));
                    }
                    seen.insert(want.to_owned());
                }
                (Output::Event(bytes), None) => {
                    let event = decode_event(bytes);
                    if let Err(error) = validate_event(&event, &validation) {
                        failures.push(format!("{}: invalid event {error:?}", case.id));
                    }
                    if event.raw_message.as_bytes() != raw {
                        failures.push(format!("{}: raw_message changed", case.id));
                    }
                }
                (Output::Event(_), Some(want)) => {
                    failures.push(format!("{}: accepted, wanted {want}", case.id));
                }
                (Output::Quarantine(_, reason), None) => {
                    failures.push(format!("{}: quarantined {}", case.id, reason_name(*reason)));
                }
            }
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
    assert_eq!(seen.len(), ALL_REASONS, "reasons covered: {seen:?}");
}

#[test]
fn the_envelope_device_is_only_a_routing_hint() {
    let file = cases();
    let snap = snapshot();
    let receive = time(&file.receive);
    // The envelope claims another device, but the sender address decides.
    let mut forged = envelope(file.good.as_bytes(), "192.0.2.12", receive);
    forged.device_id = "dev-adm-off".to_owned();
    forged.tenant_id = "tenant-forged".to_owned();
    let done = run_record(&snap, AdmissionMode::Enforce, forged.encode_to_vec());
    let Output::Event(bytes) = done.output else {
        panic!("expected an event");
    };
    let event = decode_event(&bytes);
    assert_eq!(event.device_id, "dev-adm-active");
    assert_ne!(event.tenant_id, "tenant-forged");
}

#[test]
fn undecodable_bytes_are_quarantined_and_kept() {
    let snap = snapshot();
    let garbage = vec![0xff_u8; 64];
    let done = run_record(&snap, AdmissionMode::Enforce, garbage.clone());
    let Output::Quarantine(bytes, reason) = done.output else {
        panic!("expected quarantine");
    };
    assert_eq!(reason_name(reason), "INVALID_ENVELOPE");
    assert_eq!(decode_quarantine(&bytes).raw_payload, garbage);
    assert_eq!(done.ingest_id, None);
}

#[test]
fn a_replay_has_its_own_receipt_key_so_it_is_never_dropped_as_its_originals_repeat() {
    // ADR 0023: the worker remembers every committed key. A replay of a quarantined line carries the same
    // ingest id with a generation, so its key differs from the original's, and a resent copy keeps its key.
    let file = cases();
    let snap = snapshot();
    let original = envelope(file.good.as_bytes(), "192.0.2.101", time(&file.receive));
    let mut replay = original.clone();
    replay.replay_generation = 1;
    replay.replay_of = "kafka:raw.syslog:topic-id/0@7".to_owned();
    let first = run_record(&snap, AdmissionMode::Enforce, original.encode_to_vec()).ingest_id;
    let second = run_record(&snap, AdmissionMode::Enforce, replay.encode_to_vec()).ingest_id;
    let resent = run_record(&snap, AdmissionMode::Enforce, replay.encode_to_vec()).ingest_id;
    assert_eq!(first, Some(1));
    assert!(second.is_some() && second != first, "{second:?}");
    assert_eq!(second, resent);
    let mut seen = SeenIds::new(10);
    if let Some(key) = first {
        seen.insert(key);
    }
    assert_eq!(seen.select(&[first, second]), [false, true]);
}

#[test]
fn a_frame_without_a_sender_keeps_its_line_and_id() {
    let file = cases();
    let snap = snapshot();
    let frame = envelope(file.good.as_bytes(), "", time(&file.receive));
    let done = run_record(&snap, AdmissionMode::Enforce, frame.encode_to_vec());
    assert_eq!(done.ingest_id, Some(1));
    let Output::Quarantine(bytes, reason) = done.output else {
        panic!("expected quarantine");
    };
    assert_eq!(reason_name(reason), "INVALID_ENVELOPE");
    assert_eq!(decode_quarantine(&bytes).raw_payload, file.good.as_bytes());
}

#[test]
fn rows_carry_a_reference_to_their_exact_archive_line() {
    let file = cases();
    let snap = snapshot();
    let receive = time(&file.receive);
    let done = run_record(
        &snap,
        AdmissionMode::Enforce,
        envelope(file.good.as_bytes(), "192.0.2.12", receive).encode_to_vec(),
    );
    let Output::Event(bytes) = done.output else {
        panic!("expected an event");
    };
    let event = decode_event(&bytes);
    assert_eq!(event.raw_message.as_bytes(), file.good.as_bytes());
    let reference = archive_ref::parse(&event.raw_archive_ref).expect("reference");
    assert_eq!(reference.file, "2026/11/19/00/20.log");
    assert_eq!(
        reference.sha256,
        archive_ref::line_hash(file.good.as_bytes())
    );
}

#[test]
fn identical_lines_with_different_ids_both_stay_and_a_retry_is_dropped() {
    let file = cases();
    let snap = snapshot();
    let receive = time(&file.receive);
    let with_id = |id: u128| {
        let mut e = envelope(file.good.as_bytes(), "192.0.2.12", receive);
        e.ingest_id = format!("{id:032x}");
        run_record(&snap, AdmissionMode::Enforce, e.encode_to_vec()).ingest_id
    };
    // Same bytes, ids 5 and 6, then a retried copy of id 5.
    let ids = [with_id(5), with_id(6), with_id(5)];
    let seen = SeenIds::new(10);
    assert_eq!(seen.select(&ids), [true, true, false]);
}
