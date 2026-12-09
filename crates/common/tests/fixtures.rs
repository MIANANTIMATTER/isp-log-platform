//! Loads every golden fixture (`tests/fixtures/**/*.expected.json`) into the generated canonical
//! types and applies the shared validation rules.
//!
//! Pairing of inputs and expected files and the "no silent drop" accounting are checked by
//! `scripts/check_fixtures.py`.

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};

use common::canonical::v1::{CanonicalEvent, QuarantineRecord};
use common::validation::{ValidationLimits, validate_event, validate_quarantine};
use prost::Message;
use serde::Deserialize;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Expected {
    events: Vec<CanonicalEvent>,
    quarantined: Vec<QuarantineRecord>,
}

fn fixtures_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures")
}

fn expected_files(dir: &Path, out: &mut Vec<PathBuf>) {
    for entry in fs::read_dir(dir).expect("read fixtures dir") {
        let path = entry.expect("dir entry").path();
        if path.is_dir() {
            expected_files(&path, out);
        } else if path.to_string_lossy().ends_with(".expected.json") {
            out.push(path);
        }
    }
}

#[test]
fn every_expected_fixture_loads_and_satisfies_schema_rules() {
    let limits = ValidationLimits::default();
    let mut files = Vec::new();
    expected_files(&fixtures_root(), &mut files);
    files.sort();
    assert!(
        files.len() >= 30,
        "expected at least 30 fixture files, found {}",
        files.len()
    );

    let mut failures = Vec::new();
    let (mut n_events, mut n_quarantined) = (0usize, 0usize);
    let mut reasons = BTreeSet::new();
    for path in &files {
        let rel = path
            .strip_prefix(fixtures_root())
            .unwrap_or(path)
            .display()
            .to_string();
        let text = fs::read_to_string(path).expect("read fixture");
        let expected: Expected = match serde_json::from_str(&text) {
            Ok(v) => v,
            Err(err) => {
                failures.push(format!("{rel}: not valid canonical proto3 JSON: {err}"));
                continue;
            }
        };
        for e in &expected.events {
            n_events += 1;
            if let Err(violations) = validate_event(e, &limits) {
                for v in violations {
                    failures.push(format!("{rel}: {}: {v}", e.event_id));
                }
            }
            let json = serde_json::to_string(e).expect("serialize");
            let back: CanonicalEvent = serde_json::from_str(&json).expect("re-parse");
            let bin = CanonicalEvent::decode(e.encode_to_vec().as_slice()).expect("decode");
            if &back != e || &bin != e {
                failures.push(format!("{rel}: {}: round trip changed it", e.event_id));
            }
        }
        for q in &expected.quarantined {
            n_quarantined += 1;
            reasons.insert(q.reason().as_str_name().to_string());
            if let Err(violations) = validate_quarantine(q, &limits) {
                for v in violations {
                    failures.push(format!("{rel}: {}: {v}", q.quarantine_id));
                }
            }
            let json = serde_json::to_string(q).expect("serialize");
            let back: QuarantineRecord = serde_json::from_str(&json).expect("re-parse");
            let bin = QuarantineRecord::decode(q.encode_to_vec().as_slice()).expect("decode");
            if &back != q || &bin != q {
                failures.push(format!("{rel}: {}: round trip changed it", q.quarantine_id));
            }
        }
    }
    println!(
        "{} fixture files: {n_events} events, {n_quarantined} quarantine records, {} reasons",
        files.len(),
        reasons.len()
    );
    // MikroTik and malformed: 41 events and 17 quarantined; BNG (ADR 0033): 10 and 14.
    assert_eq!(n_events, 51, "golden event count changed");
    assert_eq!(n_quarantined, 31, "golden quarantine count changed");
    assert!(
        failures.is_empty(),
        "fixture rule violations:\n{}",
        failures.join("\n")
    );
}

#[test]
fn unknown_json_fields_are_rejected() {
    let err = serde_json::from_str::<CanonicalEvent>(r#"{"tenant_id":"t","not_a_field":1}"#);
    assert!(err.is_err(), "unknown fields must not be silently ignored");
}
