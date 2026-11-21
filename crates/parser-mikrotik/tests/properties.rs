//! Property tests: arbitrary and corrupted input must always give one valid outcome.

mod support;

use std::sync::LazyLock;

use common::validation::{ValidationLimits, validate_event, validate_quarantine};
use parser_core::{IngestContext, ParseOutcome, ParserLimits, ParserRegistry, process_record};
use proptest::prelude::*;

static DIRECTORY: LazyLock<support::Directory> = LazyLock::new(support::load_directory);
static REGISTRY: LazyLock<ParserRegistry> = LazyLock::new(support::registry);

const LINES: &[&str] = &[
    include_str!("../../../tests/fixtures/mikrotik/udp-snat-basic.log"),
    include_str!("../../../tests/fixtures/mikrotik/tcp-flags-syn.log"),
    include_str!("../../../tests/fixtures/mikrotik/repeated-message.log"),
    include_str!("../../../tests/fixtures/mikrotik/packet-mark-double-space.log"),
    include_str!("../../../tests/fixtures/mikrotik/pppoe-space-in-brackets.log"),
    include_str!("../../../tests/fixtures/mikrotik/syslog-rfc5424.log"),
    include_str!("../../../tests/fixtures/mikrotik/icmp.log"),
];

fn process(raw: &[u8]) -> ParseOutcome {
    let ingest = IngestContext {
        stream: "prop",
        position: 42,
        receive_time_utc: support::timestamp("2026-11-18T19:20:01Z"),
        source_address: "192.0.2.12",
        collector_id: "collector-dev-01",
    };
    process_record(
        raw,
        &ingest,
        &*DIRECTORY,
        &REGISTRY,
        &ParserLimits::default(),
    )
}

/// One input gives one schema-valid outcome that keeps the original evidence.
fn check(raw: &[u8]) -> Result<(), TestCaseError> {
    let limits = ValidationLimits::default();
    match process(raw) {
        ParseOutcome::Event(e) => {
            prop_assert_eq!(validate_event(&e, &limits), Ok(()));
            prop_assert_eq!(e.raw_message.as_bytes(), raw);
        }
        ParseOutcome::Quarantine(q) => {
            prop_assert_eq!(validate_quarantine(&q, &limits), Ok(()));
            prop_assert_eq!(q.raw_length, raw.len() as u64);
            prop_assert!(raw.starts_with(&q.raw_payload));
            prop_assert_eq!(q.raw_payload_truncated, q.raw_payload.len() < raw.len());
        }
    }
    Ok(())
}

fn base_line() -> impl Strategy<Value = Vec<u8>> {
    prop::sample::select(LINES)
        .prop_flat_map(|text| prop::sample::select(text.lines().collect::<Vec<_>>()))
        .prop_map(|line| line.as_bytes().to_vec())
}

#[derive(Debug, Clone)]
enum Edit {
    Set(prop::sample::Index, u8),
    Remove(prop::sample::Index),
    Insert(prop::sample::Index, u8),
    Truncate(prop::sample::Index),
}

fn edit() -> impl Strategy<Value = Edit> {
    prop_oneof![
        (any::<prop::sample::Index>(), any::<u8>()).prop_map(|(i, b)| Edit::Set(i, b)),
        any::<prop::sample::Index>().prop_map(Edit::Remove),
        (any::<prop::sample::Index>(), any::<u8>()).prop_map(|(i, b)| Edit::Insert(i, b)),
        any::<prop::sample::Index>().prop_map(Edit::Truncate),
    ]
}

fn apply(line: &mut Vec<u8>, edit: &Edit) {
    if line.is_empty() {
        return;
    }
    match edit {
        Edit::Set(i, b) => {
            let at = i.index(line.len());
            line[at] = *b;
        }
        Edit::Remove(i) => {
            let at = i.index(line.len());
            line.remove(at);
        }
        Edit::Insert(i, b) => {
            let at = i.index(line.len());
            line.insert(at, *b);
        }
        Edit::Truncate(i) => {
            let at = i.index(line.len());
            line.truncate(at);
        }
    }
}

fn ipv4() -> impl Strategy<Value = std::net::Ipv4Addr> {
    any::<u32>().prop_map(std::net::Ipv4Addr::from)
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 2000, ..ProptestConfig::default() })]

    #[test]
    fn arbitrary_bytes(raw in prop::collection::vec(any::<u8>(), 0..10_000)) {
        check(&raw)?;
    }

    #[test]
    fn arbitrary_text(raw in ".{0,600}") {
        check(raw.as_bytes())?;
    }

    #[test]
    fn corrupted_real_lines(
        mut line in base_line(),
        edits in prop::collection::vec(edit(), 1..12),
    ) {
        for e in &edits {
            apply(&mut line, e);
        }
        check(&line)?;
    }

    /// Any well-formed line is parsed to exactly the values it contains.
    #[test]
    fn generated_lines_parse_to_their_values(
        source in ipv4(),
        destination in ipv4(),
        public in ipv4(),
        source_port in 0u32..=65_535,
        destination_port in 0u32..=65_535,
        public_port in 0u32..=65_535,
        length in 0u32..=65_535,
        name in "[A-Za-z0-9][A-Za-z0-9.-]{0,30}",
        tcp in any::<bool>(),
    ) {
        let proto = if tcp { "TCP (ACK,PSH)" } else { "UDP" };
        let raw = format!(
            "Nov 19 00:20:00 EXAMPLE-BRAS-R2 EXAMPLE-BRAS-R6: EXAMPLE-BRAS-R6 forward: \
             in:<pppoe-{name}> out:ether4, connection-state:new,snat proto {proto}, \
             {source}:{source_port}->{destination}:{destination_port}, \
             NAT ({source}:{source_port}->{public}:{public_port})->{destination}:{destination_port}, \
             len {length}"
        );
        let ParseOutcome::Event(e) = process(raw.as_bytes()) else {
            return Err(TestCaseError::fail(format!("quarantined: {raw}")));
        };
        prop_assert_eq!(e.subscriber_ref, name);
        prop_assert_eq!(e.source_ip, source.to_string());
        prop_assert_eq!(e.private_ip, source.to_string());
        prop_assert_eq!(e.source_port, Some(source_port));
        prop_assert_eq!(e.private_port, Some(source_port));
        prop_assert_eq!(e.destination_ip, destination.to_string());
        prop_assert_eq!(e.destination_port, Some(destination_port));
        prop_assert_eq!(e.public_ip, public.to_string());
        prop_assert_eq!(e.public_port, Some(public_port));
        prop_assert_eq!(e.packet_length, Some(length));
    }
}
