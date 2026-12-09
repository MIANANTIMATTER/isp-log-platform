//! Every BNG golden fixture is reproduced exactly, through the real inventory loader and the example
//! inventory (`configs/devices.example.yaml`), so the hostname identity of ADR 0033 is part of the
//! test. `UPDATE_BNG_GOLDEN=1` writes the expected files instead; they are then reviewed by hand.

use std::path::{Path, PathBuf};

use common::canonical::v1::{CanonicalEvent, QuarantineRecord};
use common::validation::{ValidationLimits, validate_event, validate_quarantine};
use inventory::{PlatformSettings, Snapshot, load_inventory};
use parser_bng::BngParser;
use parser_core::admission::AdmissionLimits;
use parser_core::{IngestContext, ParseOutcome, ParserLimits, ParserRegistry, process_record};
use pbjson_types::Timestamp;
use serde::{Deserialize, Serialize};

#[derive(Deserialize, Serialize, Default)]
#[serde(deny_unknown_fields)]
struct Expected {
    events: Vec<CanonicalEvent>,
    quarantined: Vec<QuarantineRecord>,
}

#[derive(Deserialize)]
struct Manifest {
    fixtures: Vec<Fixture>,
}

#[derive(Deserialize)]
struct Fixture {
    id: String,
    input: String,
    expected: String,
    receive_time_utc: String,
    source_address: Option<String>,
}

fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn timestamp(text: &str) -> Timestamp {
    let t: jiff::Timestamp = text.parse().expect("timestamp");
    Timestamp {
        seconds: t.as_second(),
        nanos: 0,
    }
}

#[test]
fn bng_fixtures_are_reproduced_exactly() {
    let settings = PlatformSettings::offline(AdmissionLimits::default());
    let inventory = load_inventory(&root().join("configs/devices.example.yaml"), &settings)
        .expect("example inventory");
    let directory = Snapshot::new(inventory);
    let mut registry = ParserRegistry::new();
    registry.register(Box::new(BngParser)).expect("register");
    let limits = ParserLimits::default();
    let validation = ValidationLimits::default();
    let fixtures_root = root().join("tests/fixtures");
    let text = std::fs::read_to_string(fixtures_root.join("manifest.yaml")).expect("manifest");
    let manifest: Manifest = serde_yaml_ng::from_str(&text).expect("parse manifest");
    let update = std::env::var_os("UPDATE_BNG_GOLDEN").is_some();

    let fixtures: Vec<&Fixture> = manifest
        .fixtures
        .iter()
        .filter(|f| f.id.starts_with("bng/"))
        .collect();
    assert_eq!(fixtures.len(), 2);
    let (mut lines, mut events, mut quarantined) = (0, 0, 0);
    for fixture in fixtures {
        let data = std::fs::read(fixtures_root.join(&fixture.input)).expect("read input");
        let stream = format!("fixture:{}", fixture.input);
        let mut actual = Expected::default();
        let mut position = 0u64;
        let parts: Vec<&[u8]> = data.split(|b| *b == b'\n').collect();
        for raw in &parts[..parts.len() - 1] {
            lines += 1;
            let ingest = IngestContext {
                stream: &stream,
                position,
                receive_time_utc: timestamp(&fixture.receive_time_utc),
                source_address: fixture.source_address.as_deref().expect("source address"),
                collector_id: "collector-dev-01",
            };
            match process_record(raw, &ingest, &directory, &registry, &limits) {
                ParseOutcome::Event(e) => {
                    events += 1;
                    assert_eq!(validate_event(&e, &validation), Ok(()), "{}", fixture.id);
                    actual.events.push(*e);
                }
                ParseOutcome::Quarantine(q) => {
                    quarantined += 1;
                    assert_eq!(
                        validate_quarantine(&q, &validation),
                        Ok(()),
                        "{}",
                        fixture.id
                    );
                    actual.quarantined.push(*q);
                }
            }
            position += raw.len() as u64 + 1;
        }
        let path = fixtures_root.join(&fixture.expected);
        let rendered = serde_json::to_string_pretty(&actual).expect("json") + "\n";
        if update {
            std::fs::write(&path, &rendered).expect("write expected");
            continue;
        }
        let expected = std::fs::read_to_string(&path).expect("read expected");
        let want: Expected = serde_json::from_str(&expected).expect("expected JSON");
        assert!(
            want.events == actual.events && want.quarantined == actual.quarantined,
            "{} differs from {}; rerun with UPDATE_BNG_GOLDEN=1 and review the diff",
            fixture.id,
            fixture.expected
        );
    }
    assert_eq!((lines, events, quarantined), (24, 10, 14));
}
