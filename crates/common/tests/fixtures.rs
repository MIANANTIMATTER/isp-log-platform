//! Loads every golden fixture (`tests/fixtures/**/*.expected.json`) into the generated canonical
//! types and checks the field rules from `docs/schema/canonical-v1.md`.
//!
//! This proves that (a) the proto compiles, (b) every expected output is valid proto3 JSON for the
//! contract (unknown fields are rejected), and (c) the documented invariants hold. Pairing of
//! inputs/expected files and the "no silent drop" accounting are checked by
//! `scripts/check_fixtures.py`.

use std::collections::BTreeSet;
use std::fs;
use std::net::IpAddr;
use std::path::{Path, PathBuf};

use common::SCHEMA_VERSION;
use common::canonical::v1::{
    CanonicalEvent, ConnectionState, EventCategory, EventType, IngestRef, IpFamily, NatType,
    ParseStatus, Protocol, QuarantineReason, QuarantineRecord, SubscriberRefSource, TcpFlag,
    TranslationDirection, ValidationFlag, Vendor,
};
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

/// Canonical text form: parses, round-trips unchanged, and IPv4 is never written as IPv6.
fn check_ip(errs: &mut Vec<String>, field: &str, value: &str, family: IpFamily) {
    match value.parse::<IpAddr>() {
        Err(_) => errs.push(format!("{field}: {value:?} is not an IP address")),
        Ok(ip) => {
            if ip.to_string() != value {
                errs.push(format!("{field}: {value:?} not canonical (expected {ip})"));
            }
            let fam = if ip.is_ipv4() {
                IpFamily::Ipv4
            } else {
                IpFamily::Ipv6
            };
            if fam != family {
                errs.push(format!(
                    "{field}: {value:?} family differs from ip_family {family:?}"
                ));
            }
            if let IpAddr::V6(v6) = ip
                && v6.to_ipv4_mapped().is_some()
            {
                errs.push(format!(
                    "{field}: IPv4-mapped IPv6 {value:?} is not allowed"
                ));
            }
        }
    }
}

fn check_port(errs: &mut Vec<String>, field: &str, value: Option<u32>) {
    if let Some(p) = value
        && p > 65_535
    {
        errs.push(format!("{field}: {p} outside 0-65535"));
    }
}

fn check_ingest(errs: &mut Vec<String>, id: &str, ingest: Option<&IngestRef>) {
    match ingest {
        None => errs.push("ingest_ref missing".into()),
        Some(r) => {
            if id != format!("{}@{}", r.stream, r.position) {
                errs.push(format!("id {id:?} != ingest_ref stream@position"));
            }
        }
    }
}

fn check_event(e: &CanonicalEvent) -> Vec<String> {
    let mut errs = Vec::new();
    if e.schema_version != SCHEMA_VERSION {
        errs.push(format!(
            "schema_version {} != {SCHEMA_VERSION}",
            e.schema_version
        ));
    }
    for (name, v) in [
        ("tenant_id", &e.tenant_id),
        ("event_id", &e.event_id),
        ("source_timestamp", &e.source_timestamp),
        ("device_id", &e.device_id),
        ("device_hostname", &e.device_hostname),
        ("source_address", &e.source_address),
        ("collector_id", &e.collector_id),
        ("parser_id", &e.parser_id),
        ("parser_version", &e.parser_version),
        ("source_ip", &e.source_ip),
        ("destination_ip", &e.destination_ip),
        ("raw_message", &e.raw_message),
    ] {
        if v.is_empty() {
            errs.push(format!("{name} is required"));
        }
    }
    if e.event_time_utc.is_none() || e.receive_time_utc.is_none() {
        errs.push("event_time_utc and receive_time_utc are required".into());
    }
    check_ingest(&mut errs, &e.event_id, e.ingest_ref.as_ref());

    // Required enums must not be UNSPECIFIED.
    if e.vendor() == Vendor::Unspecified
        || e.event_type() == EventType::Unspecified
        || e.event_category() == EventCategory::Unspecified
        || e.ip_family() == IpFamily::Unspecified
        || e.protocol() == Protocol::Unspecified
        || e.nat_type() == NatType::Unspecified
        || e.connection_state() == ConnectionState::Unspecified
        || e.subscriber_ref_source() == SubscriberRefSource::Unspecified
        || e.parse_status() == ParseStatus::Unspecified
    {
        errs.push("a required enum is UNSPECIFIED".into());
    }
    // Unknown enum numbers would decode to the default; reject them explicitly.
    for flag in &e.tcp_flags {
        if TcpFlag::try_from(*flag).is_err() {
            errs.push(format!("unknown tcp flag {flag}"));
        }
    }

    let fam = e.ip_family();
    check_ip(&mut errs, "source_ip", &e.source_ip, fam);
    check_ip(&mut errs, "destination_ip", &e.destination_ip, fam);
    for (name, v) in [("private_ip", &e.private_ip), ("public_ip", &e.public_ip)] {
        if !v.is_empty() {
            check_ip(&mut errs, name, v, fam);
        }
    }
    check_port(&mut errs, "source_port", e.source_port);
    check_port(&mut errs, "destination_port", e.destination_port);
    check_port(&mut errs, "private_port", e.private_port);
    check_port(&mut errs, "public_port", e.public_port);

    match e.protocol() {
        Protocol::Tcp | Protocol::Udp => {
            if e.source_port.is_none() || e.destination_port.is_none() {
                errs.push("TCP/UDP require source_port and destination_port".into());
            }
        }
        Protocol::Icmp | Protocol::Icmpv6 => {
            if e.source_port.is_some() || e.destination_port.is_some() || e.public_port.is_some() {
                errs.push("ICMP must not carry ports".into());
            }
            if e.icmp_type.is_none() {
                errs.push("ICMP requires icmp_type".into());
            }
        }
        _ => {}
    }
    if !e.tcp_flags.is_empty() && e.protocol() != Protocol::Tcp {
        errs.push("tcp_flags only allowed for TCP".into());
    }

    // NAT semantics (CGNAT key = public_ip + public_port + protocol + time).
    if e.event_type() == EventType::NatTranslation {
        if e.public_ip.is_empty() || e.private_ip.is_empty() {
            errs.push("NAT_TRANSLATION requires private_ip and public_ip".into());
        }
        match e.nat_type() {
            NatType::Snat => {
                if e.private_ip != e.source_ip || e.private_port != e.source_port {
                    errs.push("SNAT: private endpoint must equal the original source".into());
                }
                if e.translation_direction() != TranslationDirection::Outbound {
                    errs.push("SNAT: translation_direction must be OUTBOUND".into());
                }
            }
            NatType::Dnat => {
                if e.public_ip != e.destination_ip || e.public_port != e.destination_port {
                    errs.push("DNAT: public endpoint must equal the original destination".into());
                }
                if e.translation_direction() != TranslationDirection::Inbound {
                    errs.push("DNAT: translation_direction must be INBOUND".into());
                }
            }
            _ => errs.push("NAT_TRANSLATION requires nat_type SNAT or DNAT".into()),
        }
    }

    // Subscriber.
    let has_ref = !e.subscriber_ref.is_empty();
    let src = e.subscriber_ref_source();
    if has_ref != (src == SubscriberRefSource::PppoeInterface) {
        errs.push("subscriber_ref must be set iff subscriber_ref_source is PPPOE_INTERFACE".into());
    }
    if has_ref && e.subscriber_ref.trim() != e.subscriber_ref {
        errs.push("subscriber_ref must be trimmed".into());
    }
    if !e.source_mac.is_empty() {
        let ok = e.source_mac.len() == 17
            && e.source_mac.split(':').all(|o| {
                o.len() == 2
                    && o.chars()
                        .all(|c| c.is_ascii_digit() || ('A'..='F').contains(&c))
            });
        if !ok {
            errs.push(format!(
                "source_mac {:?} not upper-case colon form",
                e.source_mac
            ));
        }
    }

    // Traffic / quality.
    if e.repeat_count < 1 {
        errs.push("repeat_count must be >= 1".into());
    }
    let flags: Vec<i32> = e.validation_flags.clone();
    for f in &flags {
        if ValidationFlag::try_from(*f).is_err() || *f == 0 {
            errs.push(format!("invalid validation flag {f}"));
        }
    }
    if flags.windows(2).any(|w| w[0] >= w[1]) {
        errs.push("validation_flags must be sorted and unique".into());
    }
    let collapsed = flags.contains(&(ValidationFlag::RepeatedMessageCollapsed as i32));
    if collapsed != (e.repeat_count > 1) {
        errs.push("REPEATED_MESSAGE_COLLAPSED must be set iff repeat_count > 1".into());
    }
    let tz_flag = flags.contains(&(ValidationFlag::TimezoneFromDeviceConfig as i32));
    if tz_flag == e.source_timezone.is_empty() {
        errs.push("TIMEZONE_FROM_DEVICE_CONFIG must be set iff source_timezone is set".into());
    }
    if e.warnings.len() > 8 || e.warnings.iter().any(|w| w.len() > 256) {
        errs.push("warnings exceed bounds (8 x 256 bytes)".into());
    }
    if (e.parse_status() == ParseStatus::OkWithWarnings) == e.warnings.is_empty() {
        errs.push("parse_status OK_WITH_WARNINGS iff warnings non-empty".into());
    }
    if e.extensions.len() > 16 {
        errs.push("extensions: more than 16 entries".into());
    }
    for (k, v) in &e.extensions {
        let key_ok = k.len() <= 64
            && k.chars().next().is_some_and(|c| c.is_ascii_lowercase())
            && k.chars()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_' || c == '.');
        if !key_ok || v.len() > 256 {
            errs.push(format!("extensions: bad entry {k:?}"));
        }
    }
    errs
}

fn check_quarantine(q: &QuarantineRecord) -> Vec<String> {
    let mut errs = Vec::new();
    if q.schema_version != SCHEMA_VERSION {
        errs.push("schema_version".into());
    }
    if q.tenant_id.is_empty() || q.source_address.is_empty() || q.collector_id.is_empty() {
        errs.push("tenant_id, source_address and collector_id are required".into());
    }
    if q.receive_time_utc.is_none() {
        errs.push("receive_time_utc is required".into());
    }
    if q.reason() == QuarantineReason::Unspecified {
        errs.push("reason is required".into());
    }
    if q.reason_detail.len() > 512 {
        errs.push("reason_detail longer than 512 bytes".into());
    }
    if q.device_id.is_empty() != q.parser_id.is_empty() {
        errs.push(
            "device_id and parser_id are set together (device resolved) or not at all".into(),
        );
    }
    let payload_len = q.raw_payload.len() as u64;
    if q.raw_payload_truncated {
        if payload_len >= q.raw_length || q.raw_archive_ref.is_empty() {
            errs.push("truncated payload needs raw_length > payload and raw_archive_ref".into());
        }
    } else if payload_len != q.raw_length {
        errs.push("raw_length must equal payload length when not truncated".into());
    }
    check_ingest(&mut errs, &q.quarantine_id, q.ingest_ref.as_ref());
    errs
}

#[test]
fn every_expected_fixture_loads_and_satisfies_schema_rules() {
    let mut files = Vec::new();
    expected_files(&fixtures_root(), &mut files);
    files.sort();
    assert!(
        files.len() >= 20,
        "expected at least 20 fixture files, found {}",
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
            for msg in check_event(e) {
                failures.push(format!("{rel}: {}: {msg}", e.event_id));
            }
            // Round trips: proto3 JSON and protobuf binary must be lossless.
            let json = serde_json::to_string(e).expect("serialize");
            let back: CanonicalEvent = serde_json::from_str(&json).expect("re-parse");
            let bin = CanonicalEvent::decode(e.encode_to_vec().as_slice()).expect("decode");
            if &back != e || &bin != e {
                failures.push(format!(
                    "{rel}: {}: round trip changed the record",
                    e.event_id
                ));
            }
        }
        for q in &expected.quarantined {
            n_quarantined += 1;
            reasons.insert(q.reason().as_str_name().to_string());
            for msg in check_quarantine(q) {
                failures.push(format!("{rel}: {}: {msg}", q.quarantine_id));
            }
            let bin = QuarantineRecord::decode(q.encode_to_vec().as_slice()).expect("decode");
            if &bin != q {
                failures.push(format!(
                    "{rel}: {}: binary round trip changed the record",
                    q.quarantine_id
                ));
            }
        }
    }
    println!(
        "{} fixture files: {n_events} events, {n_quarantined} quarantine records, {} distinct reasons",
        files.len(),
        reasons.len()
    );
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

/// No IPv6 fixture exists yet (no real sample); prove the single string representation and the
/// rules accept IPv6 and reject IPv4-mapped / non-canonical forms.
#[test]
fn ipv6_representation() {
    let mut errs = Vec::new();
    check_ip(&mut errs, "ok", "2001:db8::1", IpFamily::Ipv6);
    assert!(errs.is_empty(), "{errs:?}");
    check_ip(&mut errs, "mapped", "::ffff:192.0.2.1", IpFamily::Ipv6);
    check_ip(&mut errs, "upper", "2001:DB8::1", IpFamily::Ipv6);
    check_ip(
        &mut errs,
        "uncompressed",
        "2001:db8:0:0:0:0:0:1",
        IpFamily::Ipv6,
    );
    check_ip(&mut errs, "family", "192.0.2.1", IpFamily::Ipv6);
    assert_eq!(errs.len(), 4, "{errs:?}");
}
