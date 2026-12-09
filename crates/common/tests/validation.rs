//! Validation rules for every event model (ADR 0016), round trips, and robustness.

use common::canonical::v1::{
    CanonicalEvent, ConnectionState, EventType, IngestRef, IpFamily, NatEventAction, NatType,
    ParseStatus, Protocol, QuarantineReason, QuarantineRecord, SubscriberRefSource, TcpFlag,
    TranslationDirection, ValidationFlag, Vendor,
};
use common::validation::{
    MAX_VIOLATIONS, Rule, ValidationLimits, Violation, validate_event, validate_quarantine,
};
use pbjson_types::Timestamp;
use prost::Message;

const BASIC: &str = include_str!("../../../tests/fixtures/mikrotik/udp-snat-basic.expected.json");
const TOO_LARGE: &str =
    include_str!("../../../tests/fixtures/malformed/message-too-large.expected.json");
const PORT: &str = include_str!("../../../tests/fixtures/malformed/invalid-port.expected.json");

/// A mutation and the violation it must produce.
type Case = (fn(&mut CanonicalEvent), (&'static str, Rule));

fn ts(seconds: i64) -> Option<Timestamp> {
    Some(Timestamp { seconds, nanos: 0 })
}

fn per_packet() -> CanonicalEvent {
    let v: serde_json::Value = serde_json::from_str(BASIC).expect("fixture");
    serde_json::from_value(v["events"][0].clone()).expect("event")
}

fn quarantine(text: &str) -> QuarantineRecord {
    let v: serde_json::Value = serde_json::from_str(text).expect("fixture");
    serde_json::from_value(v["quarantined"][0].clone()).expect("record")
}

/// A session record with no destination, as some vendors log it.
fn session() -> CanonicalEvent {
    let mut e = per_packet();
    e.event_type = EventType::NatSession as i32;
    e.nat_event_action = NatEventAction::Create as i32;
    e.session_id = Some("session-0001".into());
    e.session_start_utc = ts(1_795_000_000);
    e.session_end_utc = ts(1_795_000_060);
    e.vrf = "vrf-example".into();
    e.destination_ip.clear();
    e.destination_port = None;
    e.connection_state = ConnectionState::Unspecified as i32;
    e.packet_length = None;
    e
}

/// A port-block allocation: no exact ports, no destination, protocol not logged.
fn port_block() -> CanonicalEvent {
    let mut e = session();
    e.event_type = EventType::NatPortBlock as i32;
    e.protocol = Protocol::Unspecified as i32;
    e.protocol_number = None;
    e.source_port = None;
    e.private_port = None;
    e.public_port = None;
    e.public_port_start = Some(1024);
    e.public_port_end = Some(2047);
    e
}

fn firewall() -> CanonicalEvent {
    let mut e = per_packet();
    e.event_type = EventType::FirewallConnection as i32;
    e.nat_type = NatType::None as i32;
    e.translation_direction = TranslationDirection::Unspecified as i32;
    e.private_ip.clear();
    e.private_port = None;
    e.public_ip.clear();
    e.public_port = None;
    e
}

fn assert_valid(e: &CanonicalEvent) {
    assert_eq!(validate_event(e, &ValidationLimits::default()), Ok(()));
}

#[track_caller]
fn assert_rejected(base: fn() -> CanonicalEvent, f: fn(&mut CanonicalEvent), want: (&str, Rule)) {
    let mut e = base();
    f(&mut e);
    let got = validate_event(&e, &ValidationLimits::default()).expect_err("must be rejected");
    assert!(
        got.iter().any(|v| v.field == want.0 && v.rule == want.1),
        "expected {want:?}, got {got:?}"
    );
}

#[test]
fn all_event_models_are_accepted() {
    assert_valid(&per_packet());
    assert_valid(&session());
    assert_valid(&port_block());
    assert_valid(&firewall());

    let mut delete = port_block();
    delete.nat_event_action = NatEventAction::Delete as i32;
    assert_valid(&delete);

    let mut single_port = port_block();
    single_port.public_port_start = Some(65_535);
    single_port.public_port_end = Some(65_535);
    assert_valid(&single_port);

    let mut open_session = session();
    open_session.session_end_utc = None;
    assert_valid(&open_session);
}

#[test]
fn ipv6_records_are_accepted() {
    let mut e = firewall();
    e.ip_family = IpFamily::Ipv6 as i32;
    e.source_ip = "2001:db8::1".into();
    e.destination_ip = "2001:db8::2".into();
    assert_valid(&e);

    e.protocol = Protocol::Icmpv6 as i32;
    e.protocol_number = Some(58);
    e.source_port = None;
    e.destination_port = None;
    e.icmp_type = Some(128);
    e.icmp_code = Some(0);
    assert_valid(&e);
}

#[test]
fn identity_and_time_rules() {
    let cases: &[Case] = &[
        (
            |e| e.schema_version = 2,
            ("schema_version", Rule::OutOfRange),
        ),
        (|e| e.tenant_id.clear(), ("tenant_id", Rule::Required)),
        (
            |e| e.tenant_id = "Bad_Tenant".into(),
            ("tenant_id", Rule::InvalidFormat),
        ),
        (
            |e| e.event_id = "other@0".into(),
            ("event_id", Rule::Inconsistent),
        ),
        (|e| e.ingest_ref = None, ("ingest_ref", Rule::Required)),
        (
            |e| {
                e.ingest_ref = Some(IngestRef {
                    stream: "s".into(),
                    position: 7,
                });
                e.event_id = "s@007".into();
            },
            ("event_id", Rule::Inconsistent),
        ),
        (
            |e| e.event_time_utc = None,
            ("event_time_utc", Rule::Required),
        ),
        (
            |e| e.event_time_utc = ts(0),
            ("event_time_utc", Rule::InvalidTimestamp),
        ),
        (
            |e| e.receive_time_utc = ts(4_102_444_800),
            ("receive_time_utc", Rule::InvalidTimestamp),
        ),
        (
            |e| {
                e.event_time_utc = Some(Timestamp {
                    seconds: 1_795_000_000,
                    nanos: -1,
                })
            },
            ("event_time_utc", Rule::InvalidTimestamp),
        ),
        (
            |e| e.source_timestamp.clear(),
            ("source_timestamp", Rule::Required),
        ),
        (
            |e| e.source_timezone.clear(),
            ("source_timezone", Rule::Inconsistent),
        ),
        (
            |e| e.parser_version = "1.0".into(),
            ("parser_version", Rule::InvalidFormat),
        ),
        (
            |e| e.parser_version = "01.0.0".into(),
            ("parser_version", Rule::InvalidFormat),
        ),
        (
            |e| e.source_address = "192.0.2.300".into(),
            ("source_address", Rule::InvalidIp),
        ),
    ];
    for (mutate, want) in cases {
        assert_rejected(per_packet, *mutate, *want);
    }
}

#[test]
fn network_rules() {
    let cases: &[Case] = &[
        (|e| e.vendor = 999, ("vendor", Rule::InvalidEnum)),
        (
            |e| e.vendor = Vendor::Unspecified as i32,
            ("vendor", Rule::Required),
        ),
        (|e| e.event_type = 999, ("event_type", Rule::InvalidEnum)),
        (
            |e| e.ip_family = IpFamily::Ipv6 as i32,
            ("source_ip", Rule::WrongIpFamily),
        ),
        (
            |e| e.source_ip = "198.18.173.300".into(),
            ("source_ip", Rule::InvalidIp),
        ),
        (
            |e| e.source_ip = "198.018.173.17".into(),
            ("source_ip", Rule::InvalidIp),
        ),
        (
            |e| e.destination_ip = "::ffff:192.0.2.1".into(),
            ("destination_ip", Rule::InvalidIp),
        ),
        (
            |e| e.destination_ip = "2001:DB8::1".into(),
            ("destination_ip", Rule::InvalidIp),
        ),
        (
            |e| e.destination_ip.clear(),
            ("destination_ip", Rule::Required),
        ),
        (
            |e| e.source_port = Some(65_536),
            ("source_port", Rule::InvalidPort),
        ),
        (
            |e| e.destination_port = Some(70_000),
            ("destination_port", Rule::InvalidPort),
        ),
        (
            |e| e.public_port = Some(70_000),
            ("public_port", Rule::InvalidPort),
        ),
        (
            |e| e.private_port = Some(70_000),
            ("private_port", Rule::InvalidPort),
        ),
        (|e| e.source_port = None, ("source_port", Rule::Required)),
        (
            |e| e.destination_port = None,
            ("destination_port", Rule::Required),
        ),
        (
            |e| e.protocol = Protocol::Unspecified as i32,
            ("protocol", Rule::Required),
        ),
        (
            |e| e.protocol_number = Some(6),
            ("protocol_number", Rule::Inconsistent),
        ),
        (
            |e| e.protocol_number = Some(300),
            ("protocol_number", Rule::OutOfRange),
        ),
        (
            |e| {
                e.protocol = Protocol::Other as i32;
                e.protocol_number = None;
            },
            ("protocol_number", Rule::Required),
        ),
        (|e| e.icmp_type = Some(8), ("icmp_type", Rule::MustBeAbsent)),
        (
            |e| {
                e.protocol = Protocol::Icmp as i32;
                e.protocol_number = Some(1);
                e.source_port = None;
                e.destination_port = None;
                e.private_port = None;
                e.public_port = None;
            },
            ("icmp_type", Rule::Required),
        ),
        (
            |e| {
                e.protocol = Protocol::Icmp as i32;
                e.protocol_number = Some(1);
                e.icmp_type = Some(8);
            },
            ("public_port", Rule::MustBeAbsent),
        ),
        (
            |e| {
                e.protocol = Protocol::Icmpv6 as i32;
                e.protocol_number = Some(58);
            },
            ("protocol", Rule::WrongIpFamily),
        ),
        (
            |e| e.tcp_flags = vec![TcpFlag::Syn as i32],
            ("tcp_flags", Rule::MustBeAbsent),
        ),
        (|e| e.tcp_flags = vec![99], ("tcp_flags", Rule::InvalidEnum)),
    ];
    for (mutate, want) in cases {
        assert_rejected(per_packet, *mutate, *want);
    }
}

#[test]
fn nat_rules() {
    let cases: &[Case] = &[
        (|e| e.public_ip.clear(), ("public_ip", Rule::Required)),
        (|e| e.private_ip.clear(), ("private_ip", Rule::Required)),
        (|e| e.public_port = None, ("public_port", Rule::Required)),
        (
            |e| e.nat_type = NatType::None as i32,
            ("nat_type", Rule::Inconsistent),
        ),
        (
            |e| e.private_ip = "198.18.173.18".into(),
            ("private_ip", Rule::Inconsistent),
        ),
        (
            |e| e.private_port = Some(1),
            ("private_port", Rule::Inconsistent),
        ),
        (
            |e| e.translation_direction = TranslationDirection::Inbound as i32,
            ("translation_direction", Rule::Inconsistent),
        ),
        (
            |e| {
                e.nat_type = NatType::Dnat as i32;
                e.translation_direction = TranslationDirection::Inbound as i32;
            },
            ("public_ip", Rule::Inconsistent),
        ),
        (
            |e| e.public_port_start = Some(1),
            ("public_port_start", Rule::MustBeAbsent),
        ),
        (
            |e| e.nat_event_action = NatEventAction::Create as i32,
            ("nat_event_action", Rule::MustBeAbsent),
        ),
        (
            |e| e.session_id = Some("x".into()),
            ("session_id", Rule::MustBeAbsent),
        ),
        (
            |e| e.session_start_utc = ts(1_795_000_000),
            ("session_start_utc", Rule::MustBeAbsent),
        ),
    ];
    for (mutate, want) in cases {
        assert_rejected(per_packet, *mutate, *want);
    }
    assert_rejected(
        firewall,
        |e| e.public_ip = "203.0.113.1".into(),
        ("public_ip", Rule::MustBeAbsent),
    );
    assert_rejected(
        firewall,
        |e| e.nat_type = NatType::Snat as i32,
        ("nat_type", Rule::Inconsistent),
    );
}

#[test]
fn session_rules() {
    let cases: &[Case] = &[
        (
            |e| e.nat_event_action = NatEventAction::Unspecified as i32,
            ("nat_event_action", Rule::Required),
        ),
        (
            |e| e.nat_event_action = 99,
            ("nat_event_action", Rule::InvalidEnum),
        ),
        (|e| e.public_port = None, ("public_port", Rule::Required)),
        (|e| e.source_port = None, ("source_port", Rule::Required)),
        (
            |e| e.protocol = Protocol::Unspecified as i32,
            ("protocol", Rule::Required),
        ),
        (
            |e| e.destination_port = Some(443),
            ("destination_port", Rule::Inconsistent),
        ),
        (
            |e| e.session_id = Some(String::new()),
            ("session_id", Rule::InvalidFormat),
        ),
        (
            |e| e.session_id = Some("x".repeat(129)),
            ("session_id", Rule::TooLong),
        ),
        (
            |e| e.session_end_utc = ts(1_794_999_999),
            ("session_end_utc", Rule::Inconsistent),
        ),
        (
            |e| e.session_start_utc = ts(1),
            ("session_start_utc", Rule::InvalidTimestamp),
        ),
        (|e| e.vrf = "x".repeat(65), ("vrf", Rule::TooLong)),
        (
            |e| e.public_port_start = Some(1),
            ("public_port_start", Rule::MustBeAbsent),
        ),
    ];
    for (mutate, want) in cases {
        assert_rejected(session, *mutate, *want);
    }

    // A BNG session record names its subscriber by the USERNAME field (ADR 0033).
    let mut bng = session();
    bng.subscriber_ref = "user.Example01".into();
    bng.subscriber_ref_source = SubscriberRefSource::BngUsername as i32;
    assert_valid(&bng);
}

#[test]
fn port_block_rules() {
    let cases: &[Case] = &[
        (
            |e| e.public_port = Some(1024),
            ("public_port", Rule::MustBeAbsent),
        ),
        (
            |e| e.public_port_start = None,
            ("public_port_start", Rule::Required),
        ),
        (
            |e| e.public_port_end = None,
            ("public_port_end", Rule::Required),
        ),
        (
            |e| e.public_port_end = Some(1023),
            ("public_port_end", Rule::Inconsistent),
        ),
        (
            |e| e.public_port_end = Some(70_000),
            ("public_port_end", Rule::InvalidPort),
        ),
        (
            |e| e.public_port_start = Some(70_000),
            ("public_port_start", Rule::InvalidPort),
        ),
        (
            |e| e.nat_event_action = NatEventAction::Unspecified as i32,
            ("nat_event_action", Rule::Required),
        ),
        (
            |e| {
                e.nat_type = NatType::Dnat as i32;
                e.translation_direction = TranslationDirection::Inbound as i32;
            },
            ("nat_type", Rule::Inconsistent),
        ),
    ];
    for (mutate, want) in cases {
        assert_rejected(port_block, *mutate, *want);
    }
}

#[test]
fn subscriber_traffic_provenance_and_quality_rules() {
    let cases: &[Case] = &[
        (
            |e| e.subscriber_ref.clear(),
            ("subscriber_ref", Rule::Inconsistent),
        ),
        (
            |e| e.subscriber_ref = " user ".into(),
            ("subscriber_ref", Rule::InvalidFormat),
        ),
        (
            |e| e.subscriber_ref_source = SubscriberRefSource::None as i32,
            ("subscriber_ref", Rule::Inconsistent),
        ),
        (
            |e| {
                e.subscriber_ref_source = SubscriberRefSource::BngUsername as i32;
                e.subscriber_ref.clear();
            },
            ("subscriber_ref", Rule::Inconsistent),
        ),
        (
            |e| e.source_mac = "aa:bb:cc:dd:ee:ff".into(),
            ("source_mac", Rule::InvalidFormat),
        ),
        (
            |e| e.packet_length = Some(65_536),
            ("packet_length", Rule::OutOfRange),
        ),
        (|e| e.repeat_count = 0, ("repeat_count", Rule::OutOfRange)),
        (
            |e| e.repeat_count = 2,
            ("validation_flags", Rule::Inconsistent),
        ),
        (|e| e.raw_message.clear(), ("raw_message", Rule::Required)),
        (
            |e| e.raw_message = "x".repeat(8193),
            ("raw_message", Rule::TooLong),
        ),
        (
            |e| e.raw_archive_ref = "x".repeat(1025),
            ("raw_archive_ref", Rule::TooLong),
        ),
        (
            |e| e.input_interface = "x".repeat(257),
            ("input_interface", Rule::TooLong),
        ),
        (
            |e| e.parse_status = ParseStatus::OkWithWarnings as i32,
            ("parse_status", Rule::Inconsistent),
        ),
        (
            |e| e.warnings = vec!["w".into()],
            ("parse_status", Rule::Inconsistent),
        ),
        (
            |e| {
                e.parse_status = ParseStatus::OkWithWarnings as i32;
                e.warnings = vec!["w".into(); 9];
            },
            ("warnings", Rule::TooLong),
        ),
        (
            |e| e.validation_flags.reverse(),
            ("validation_flags", Rule::InvalidFormat),
        ),
        (
            |e| e.validation_flags.push(99),
            ("validation_flags", Rule::InvalidEnum),
        ),
        (
            |e| e.validation_flags.push(ValidationFlag::Hairpin as i32),
            ("validation_flags", Rule::Inconsistent),
        ),
        (
            |e| {
                e.extensions.insert("Bad-Key".into(), "v".into());
            },
            ("extensions", Rule::InvalidFormat),
        ),
        (
            |e| {
                e.extensions.insert("ok".into(), "v".repeat(257));
            },
            ("extensions", Rule::TooLong),
        ),
        (
            |e| {
                for i in 0..17 {
                    e.extensions.insert(format!("k{i}"), "v".into());
                }
            },
            ("extensions", Rule::TooLong),
        ),
    ];
    for (mutate, want) in cases {
        assert_rejected(per_packet, *mutate, *want);
    }

    // Evidence may be a durable reference instead of the inline line (ADR 0016).
    let mut by_reference = per_packet();
    by_reference.raw_message.clear();
    by_reference.raw_archive_ref = "file:example/2026/11/19/00/20.log@0".into();
    assert_valid(&by_reference);
}

#[test]
fn quarantine_rules() {
    let limits = ValidationLimits::default();
    let base = quarantine(PORT);
    assert_eq!(validate_quarantine(&base, &limits), Ok(()));
    assert_eq!(validate_quarantine(&quarantine(TOO_LARGE), &limits), Ok(()));

    let mut unknown = base.clone();
    unknown.reason = QuarantineReason::UnknownDevice as i32;
    unknown.tenant_id.clear();
    unknown.device_id.clear();
    unknown.parser_id.clear();
    unknown.parser_version.clear();
    unknown.vendor = Vendor::Unspecified as i32;
    assert_eq!(validate_quarantine(&unknown, &limits), Ok(()));
    let mut no_envelope = unknown.clone();
    no_envelope.reason = QuarantineReason::InvalidEnvelope as i32;
    no_envelope.source_address.clear();
    assert_eq!(validate_quarantine(&no_envelope, &limits), Ok(()));

    // Admission reasons that keep the resolved device (ADR 0010).
    for reason in [
        QuarantineReason::NatPoolMismatch,
        QuarantineReason::ClockSkew,
    ] {
        let mut q = base.clone();
        q.reason = reason as i32;
        assert_eq!(validate_quarantine(&q, &limits), Ok(()), "{reason:?}");
    }
    let mut disabled = base.clone();
    disabled.reason = QuarantineReason::DeviceDisabled as i32;
    disabled.parser_id.clear();
    disabled.parser_version.clear();
    assert_eq!(validate_quarantine(&disabled, &limits), Ok(()));
    let mut invalid_field = base.clone();
    invalid_field.reason = QuarantineReason::InvalidField as i32;
    assert_eq!(validate_quarantine(&invalid_field, &limits), Ok(()));

    let check = |q: QuarantineRecord, want: (&str, Rule)| {
        let got = validate_quarantine(&q, &limits).expect_err("must be rejected");
        assert!(
            got.iter().any(|v| v.field == want.0 && v.rule == want.1),
            "expected {want:?}, got {got:?}"
        );
    };
    let m = |f: fn(&mut QuarantineRecord), b: &QuarantineRecord| {
        let mut q = b.clone();
        f(&mut q);
        q
    };
    check(m(|q| q.reason = 0, &base), ("reason", Rule::Required));
    check(m(|q| q.reason = 99, &base), ("reason", Rule::InvalidEnum));
    check(
        m(|q| q.tenant_id.clear(), &base),
        ("tenant_id", Rule::Required),
    );
    check(m(|q| q.vendor = 0, &base), ("vendor", Rule::Required));
    check(
        m(|q| q.source_address.clear(), &base),
        ("source_address", Rule::Required),
    );
    check(
        m(|q| q.source_address = "bad".into(), &base),
        ("source_address", Rule::InvalidIp),
    );
    check(
        m(|q| q.parser_id.clear(), &base),
        ("device_id", Rule::Inconsistent),
    );
    check(
        m(|q| q.receive_time_utc = None, &base),
        ("receive_time_utc", Rule::Required),
    );
    check(
        m(|q| q.reason_detail = "x".repeat(513), &base),
        ("reason_detail", Rule::TooLong),
    );
    check(
        m(|q| q.raw_length += 1, &base),
        ("raw_length", Rule::Inconsistent),
    );
    check(
        m(|q| q.raw_payload = vec![0; 8193], &base),
        ("raw_payload", Rule::TooLong),
    );
    check(
        m(|q| q.quarantine_id = "other@0".into(), &base),
        ("quarantine_id", Rule::Inconsistent),
    );
    check(
        m(|q| q.tenant_id = "tenant-example".into(), &unknown),
        ("tenant_id", Rule::MustBeAbsent),
    );

    check(
        m(|q| q.source_address.clear(), &unknown),
        ("source_address", Rule::Required),
    );
    check(
        m(|q| q.tenant_id = "tenant-example".into(), &no_envelope),
        ("tenant_id", Rule::MustBeAbsent),
    );
    for reason in [
        QuarantineReason::DeviceDisabled,
        QuarantineReason::NatPoolMismatch,
        QuarantineReason::ClockSkew,
    ] {
        let mut q = base.clone();
        q.reason = reason as i32;
        q.device_id.clear();
        q.parser_id.clear();
        q.parser_version.clear();
        check(q, ("device_id", Rule::Required));
    }
    let mut half_parser = disabled.clone();
    half_parser.parser_id = "mikrotik-firewall-nat".into();
    check(half_parser, ("parser_id", Rule::Inconsistent));

    let large = quarantine(TOO_LARGE);
    check(
        m(|q| q.raw_archive_ref.clear(), &large),
        ("raw_archive_ref", Rule::Required),
    );
    check(
        m(|q| q.raw_payload.truncate(10), &large),
        ("raw_payload_truncated", Rule::Inconsistent),
    );
    check(
        m(
            |q| {
                q.reason = QuarantineReason::EmptyMessage as i32;
            },
            &base,
        ),
        ("raw_length", Rule::Inconsistent),
    );
    check(
        m(
            |q| q.reason = QuarantineReason::MessageTooLarge as i32,
            &base,
        ),
        ("raw_length", Rule::Inconsistent),
    );
}

#[test]
fn every_model_round_trips_through_binary_and_json() {
    for e in [per_packet(), session(), port_block(), firewall()] {
        let bin = CanonicalEvent::decode(e.encode_to_vec().as_slice()).expect("decode");
        assert_eq!(bin, e);
        let json = serde_json::to_string(&e).expect("serialize");
        let back: CanonicalEvent = serde_json::from_str(&json).expect("parse");
        assert_eq!(back, e);
        assert_valid(&back);
    }
    // Port 0 and an empty-but-set optional survive: presence is part of the contract.
    let mut e = port_block();
    e.public_port_start = Some(0);
    let back = CanonicalEvent::decode(e.encode_to_vec().as_slice()).expect("decode");
    assert_eq!(back.public_port_start, Some(0));
    assert_eq!(back.public_port, None);
}

#[test]
fn unknown_enum_values_survive_decoding() {
    // Consumers must tolerate newer enum values; only producer validation rejects them.
    let mut e = per_packet();
    e.event_type = 999;
    let back = CanonicalEvent::decode(e.encode_to_vec().as_slice()).expect("decode");
    assert_eq!(back.event_type, 999);
}

#[test]
fn violations_never_contain_field_values() {
    let mut e = per_packet();
    e.subscriber_ref = " secret-subscriber ".into();
    e.source_ip = "secret-ip".into();
    let violations = validate_event(&e, &ValidationLimits::default()).expect_err("rejected");
    let text = violations
        .iter()
        .map(Violation::to_string)
        .collect::<Vec<_>>()
        .join(";");
    assert!(!text.contains("secret"), "{text}");
}

#[test]
fn violations_are_bounded_and_map_to_quarantine_reasons() {
    let got = validate_event(&CanonicalEvent::default(), &ValidationLimits::default())
        .expect_err("empty event is invalid");
    assert!(!got.is_empty() && got.len() <= MAX_VIOLATIONS);
    let got = validate_quarantine(&QuarantineRecord::default(), &ValidationLimits::default())
        .expect_err("empty record is invalid");
    assert!(!got.is_empty() && got.len() <= MAX_VIOLATIONS);

    assert_eq!(
        Rule::InvalidIp.quarantine_reason(),
        QuarantineReason::InvalidIpAddress
    );
    assert_eq!(
        Rule::WrongIpFamily.quarantine_reason(),
        QuarantineReason::InvalidIpAddress
    );
    assert_eq!(
        Rule::InvalidPort.quarantine_reason(),
        QuarantineReason::InvalidPort
    );
    assert_eq!(
        Rule::InvalidTimestamp.quarantine_reason(),
        QuarantineReason::InvalidTimestamp
    );
    assert_eq!(
        Rule::TooLong.quarantine_reason(),
        QuarantineReason::FieldTooLong
    );
    assert_eq!(
        Rule::Inconsistent.quarantine_reason(),
        QuarantineReason::MalformedSyntax
    );
    for rule in [Rule::OutOfRange, Rule::InvalidEnum, Rule::InvalidFormat] {
        assert_eq!(rule.quarantine_reason(), QuarantineReason::InvalidField);
    }
}

/// Corrupted wire bytes must never make decoding or validation panic.
#[test]
fn corrupted_records_never_panic() {
    let limits = ValidationLimits::default();
    let mut state: u64 = 0x9E37_79B9_7F4A_7C15;
    let mut next = move || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };
    let events: Vec<Vec<u8>> = [per_packet(), session(), port_block(), firewall()]
        .iter()
        .map(Message::encode_to_vec)
        .collect();
    let records = [
        quarantine(PORT).encode_to_vec(),
        quarantine(TOO_LARGE).encode_to_vec(),
    ];
    let (mut decoded, mut rounds) = (0u32, 0u32);
    for _ in 0..5_000 {
        for original in events.iter().chain(records.iter()) {
            let mut bytes = original.clone();
            for _ in 0..(next() % 8 + 1) {
                let i = (next() as usize) % bytes.len();
                bytes[i] = (next() & 0xFF) as u8;
            }
            if next() % 4 == 0 {
                bytes.truncate((next() as usize) % bytes.len());
            }
            rounds += 1;
            if let Ok(e) = CanonicalEvent::decode(bytes.as_slice()) {
                decoded += 1;
                let _ = validate_event(&e, &limits);
            }
            if let Ok(q) = QuarantineRecord::decode(bytes.as_slice()) {
                let _ = validate_quarantine(&q, &limits);
            }
        }
    }
    assert_eq!(rounds, 30_000);
    assert!(decoded > 0, "the corruption test decoded nothing");
}
