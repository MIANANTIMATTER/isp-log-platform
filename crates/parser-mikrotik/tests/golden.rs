//! Every golden fixture must be reproduced exactly: same outcome, same fields, same reason.

mod support;

use common::canonical::v1::{CanonicalEvent, QuarantineRecord};
use common::validation::{ValidationLimits, validate_event, validate_quarantine};
use parser_core::{IngestContext, ParseOutcome, ParserLimits, process_record};
use serde::Deserialize;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Expected {
    events: Vec<CanonicalEvent>,
    quarantined: Vec<QuarantineRecord>,
}

/// Names the first differing JSON field, so a failure is readable.
fn first_difference(actual: &serde_json::Value, expected: &serde_json::Value) -> String {
    let (Some(a), Some(e)) = (actual.as_object(), expected.as_object()) else {
        return format!("actual {actual} expected {expected}");
    };
    for key in a.keys().chain(e.keys()) {
        if a.get(key) != e.get(key) {
            return format!("{key}: actual {:?} expected {:?}", a.get(key), e.get(key));
        }
    }
    "no field difference".to_owned()
}

#[test]
fn golden_fixtures_are_reproduced_exactly() {
    let directory = support::load_directory();
    let registry = support::registry();
    let limits = ParserLimits::default();
    let validation = ValidationLimits::default();
    let manifest = support::load_manifest();
    let root = support::fixtures_root();
    // BNG fixtures have their own golden test in parser-bng (ADR 0033).
    let fixtures: Vec<_> = manifest
        .fixtures
        .iter()
        .filter(|f| !f.id.starts_with("bng/"))
        .collect();
    assert_eq!(fixtures.len(), 37);

    let mut failures = Vec::new();
    let (mut events, mut quarantined, mut lines) = (0, 0, 0);
    for fixture in fixtures {
        let data = std::fs::read(root.join(&fixture.input)).expect("read input");
        let text = std::fs::read_to_string(root.join(&fixture.expected)).expect("read expected");
        let expected: Expected = serde_json::from_str(&text).expect("expected JSON");
        let stream = format!("fixture:{}", fixture.input);
        let receive = support::timestamp(&fixture.receive_time_utc);

        let mut want_events = expected.events.iter();
        let mut want_quarantine = expected.quarantined.iter();
        let mut position = 0u64;
        let parts: Vec<&[u8]> = data.split(|b| *b == b'\n').collect();
        for (index, raw) in parts[..parts.len() - 1].iter().enumerate() {
            lines += 1;
            let source = fixture
                .line_source_addresses
                .get(&(index + 1))
                .or(fixture.source_address.as_ref())
                .expect("source address");
            let ingest = IngestContext {
                stream: &stream,
                position,
                receive_time_utc: receive,
                source_address: source,
                collector_id: "collector-dev-01",
            };
            let label = format!("{} line {}", fixture.id, index + 1);
            match process_record(raw, &ingest, &directory, &registry, &limits) {
                ParseOutcome::Event(actual) => {
                    events += 1;
                    assert_eq!(validate_event(&actual, &validation), Ok(()), "{label}");
                    match want_events.next() {
                        Some(want) if want == actual.as_ref() => {}
                        Some(want) => failures.push(format!(
                            "{label}: {}",
                            first_difference(
                                &serde_json::to_value(actual.as_ref()).expect("json"),
                                &serde_json::to_value(want).expect("json"),
                            )
                        )),
                        None => failures.push(format!("{label}: unexpected event")),
                    }
                }
                ParseOutcome::Quarantine(actual) => {
                    quarantined += 1;
                    assert_eq!(validate_quarantine(&actual, &validation), Ok(()), "{label}");
                    match want_quarantine.next() {
                        Some(want) if want == actual.as_ref() => {}
                        Some(want) => failures.push(format!(
                            "{label}: {}",
                            first_difference(
                                &serde_json::to_value(actual.as_ref()).expect("json"),
                                &serde_json::to_value(want).expect("json"),
                            )
                        )),
                        None => failures.push(format!(
                            "{label}: unexpected quarantine {:?}: {}",
                            actual.reason(),
                            actual.reason_detail
                        )),
                    }
                }
            }
            position += raw.len() as u64 + 1;
        }
        if want_events.next().is_some() || want_quarantine.next().is_some() {
            failures.push(format!(
                "{}: expected records were not produced",
                fixture.id
            ));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    assert_eq!((lines, events, quarantined), (58, 41, 17));
}
