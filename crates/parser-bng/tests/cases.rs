//! The BNG parser's edge cases (ADR 0033), through the shared record pipeline. All values are
//! fictional. Every rejection is also checked to carry no field value in its detail.

use common::canonical::v1::{
    CanonicalEvent, NatEventAction, ParseStatus, Protocol, QuarantineReason as R, QuarantineRecord,
    SubscriberRefSource, ValidationFlag, Vendor,
};
use common::validation::{ValidationLimits, validate_event, validate_quarantine};
use jiff::tz::TimeZone;
use parser_bng::{BngParser, FIELDS, MAX_USERNAME_BYTES, TIME_CROSS_CHECK_SECONDS};
use parser_core::{
    DeviceContext, DeviceDirectory, DeviceLookup, IngestContext, ParseOutcome, ParserLimits,
    ParserRegistry, ReportedNames, SourceInfo, process_record,
};
use pbjson_types::Timestamp;

const KARACHI: &str = "192.0.2.41";
const BERLIN: &str = "192.0.2.42";
const NO_ZONE: &str = "192.0.2.43";
const HOST: &str = "example-bng-01";
/// 2026-11-18T19:20:01Z
const RECEIVE: i64 = 1_795_029_601;

/// One BNG per source, matched on its hostname as the inventory does for `reported_name_field:
/// hostname`.
struct Directory(Vec<(&'static str, DeviceContext)>);

impl DeviceDirectory for Directory {
    fn source(&self, source: &str) -> Option<SourceInfo<'_>> {
        self.0
            .iter()
            .find(|(a, _)| *a == source)
            .map(|(_, d)| SourceInfo {
                tenant_id: &d.tenant_id,
                vendor: d.vendor,
            })
    }
    fn device(&self, source: &str, names: ReportedNames<'_>) -> DeviceLookup<'_> {
        match self.0.iter().find(|(a, _)| *a == source) {
            Some((_, d)) if names.hostname == HOST => DeviceLookup::Found(d),
            Some(_) => DeviceLookup::Mismatch,
            None => DeviceLookup::Unknown,
        }
    }
}

fn device(id: &str, zone: Option<&str>) -> DeviceContext {
    DeviceContext {
        tenant_id: "tenant-example".into(),
        device_id: id.into(),
        hostname: HOST.into(),
        vendor: Vendor::Bng,
        model: String::new(),
        parser_id: parser_bng::PARSER_ID.into(),
        parser_version: parser_bng::PARSER_VERSION.into(),
        timezone: zone.map(|z| TimeZone::get(z).expect("bundled timezone")),
        clock_skew_tolerance_seconds: 300,
        admission: parser_core::admission::AdmissionPolicy::default(),
    }
}

fn run_at(raw: &str, source: &str, receive: i64) -> ParseOutcome {
    let directory = Directory(vec![
        (KARACHI, device("dev-karachi", Some("Asia/Karachi"))),
        (BERLIN, device("dev-berlin", Some("Europe/Berlin"))),
        (NO_ZONE, device("dev-no-zone", None)),
    ]);
    let mut registry = ParserRegistry::new();
    registry.register(Box::new(BngParser)).expect("register");
    let ingest = IngestContext {
        stream: "test",
        position: 0,
        receive_time_utc: Timestamp {
            seconds: receive,
            nanos: 0,
        },
        source_address: source,
        collector_id: "collector-test",
    };
    let outcome = process_record(
        raw.as_bytes(),
        &ingest,
        &directory,
        &registry,
        &ParserLimits::default(),
    );
    let validation = ValidationLimits::default();
    match &outcome {
        ParseOutcome::Event(e) => assert_eq!(validate_event(e, &validation), Ok(()), "{raw}"),
        ParseOutcome::Quarantine(q) => {
            assert_eq!(validate_quarantine(q, &validation), Ok(()), "{raw}");
        }
    }
    outcome
}

fn run(raw: &str) -> ParseOutcome {
    run_at(raw, KARACHI, RECEIVE)
}

fn event(outcome: ParseOutcome) -> CanonicalEvent {
    match outcome {
        ParseOutcome::Event(e) => *e,
        ParseOutcome::Quarantine(q) => panic!("quarantined: {:?} {}", q.reason(), q.reason_detail),
    }
}

/// The quarantine record, checked to keep the raw bytes and to name no field value.
fn quarantined(outcome: ParseOutcome, raw: &str) -> QuarantineRecord {
    let q = match outcome {
        ParseOutcome::Quarantine(q) => *q,
        ParseOutcome::Event(e) => panic!("accepted: {}", e.raw_message),
    };
    assert_eq!(q.raw_payload, raw.as_bytes());
    for value in [
        "user.Example01",
        "100.64.12.34",
        "198.51.100.20",
        "203.0.113.130",
    ] {
        assert!(!q.reason_detail.contains(value), "{}", q.reason_detail);
    }
    q
}

/// The session's fields; `set` overrides some.
fn fields(set: &[(&str, &str)]) -> Vec<(String, String)> {
    let base = [
        ("TRIG", "EXMP"),
        ("PROTO", "6"),
        ("SSUBIX", "0"),
        ("IATYP", "IPv4"),
        ("USERNAME", "user.Example01"),
        ("ISADDR", "100.64.12.34"),
        ("IDADDR", "198.51.100.20"),
        ("ISPORT", "40001"),
        ("IDPORT", "443"),
        ("XATYP", "IPv4"),
        ("XSADDR", "203.0.113.130"),
        ("XDADDR", "198.51.100.20"),
        ("XSPORT", "1024"),
        ("XDPORT", "443"),
    ];
    base.iter()
        .map(|(k, v)| {
            let v = set.iter().find(|(s, _)| s == k).map_or(*v, |(_, s)| *s);
            ((*k).to_owned(), v.to_owned())
        })
        .collect()
}

fn sd(fields: &[(String, String)]) -> String {
    let params: Vec<String> = fields.iter().map(|(k, v)| format!("{k}=\"{v}\"")).collect();
    format!("[nsess {}]", params.join(" "))
}

/// A line written at 2026-11-18T19:20:00Z (00:20:00 in Karachi).
fn line(msgid: &str, set: &[(&str, &str)], time: &str) -> String {
    format!(
        "<134>1 2026-11-18T19:20:00.250Z {HOST} NAT 4242 {msgid} {} time='{time}'.",
        sd(&fields(set))
    )
}

fn at(text: &str) -> Option<Timestamp> {
    let t: jiff::Timestamp = text.parse().expect("timestamp");
    Some(Timestamp {
        seconds: t.as_second(),
        nanos: 0,
    })
}

#[test]
fn sadd_and_sdel_map_every_field() {
    let e = event(run(&line("SADD", &[], "2026-11-19 00:18:30")));
    assert_eq!(e.nat_event_action(), NatEventAction::Create);
    assert_eq!(e.vendor_event_code, "SADD");
    assert_eq!(e.protocol(), Protocol::Tcp);
    assert_eq!(e.protocol_number, Some(6));
    assert_eq!(
        (e.public_ip.as_str(), e.public_port),
        ("203.0.113.130", Some(1024))
    );
    assert_eq!(
        (e.private_ip.as_str(), e.private_port),
        ("100.64.12.34", Some(40001))
    );
    assert_eq!(
        (e.source_ip.as_str(), e.source_port),
        ("100.64.12.34", Some(40001))
    );
    assert_eq!(
        (e.destination_ip.as_str(), e.destination_port),
        ("198.51.100.20", Some(443))
    );
    assert_eq!(e.subscriber_ref, "user.Example01");
    assert_eq!(e.subscriber_ref_source(), SubscriberRefSource::BngUsername);
    assert_eq!(e.syslog_tag, "NAT");
    // The event time is when the line was written; the start comes from the time field.
    assert_eq!(
        e.event_time_utc.map(|t| t.seconds),
        at("2026-11-18T19:20:00Z").map(|t| t.seconds)
    );
    assert_eq!(e.session_start_utc, at("2026-11-18T19:18:30Z"));
    assert_eq!(e.session_end_utc, None);
    assert_eq!(e.extensions["bng.trig"], "EXMP");
    assert_eq!(e.extensions["bng.ssubix"], "0");
    assert_eq!(e.extensions["bng.time_zone"], "Asia/Karachi");
    assert!(!e.extensions.contains_key("bng.xdaddr"));

    let e = event(run(&line(
        "SDEL",
        &[("PROTO", "17")],
        "2026-11-19 00:20:00",
    )));
    assert_eq!(e.nat_event_action(), NatEventAction::Delete);
    assert_eq!(e.protocol(), Protocol::Udp);
    assert_eq!(e.session_start_utc, None);
    assert_eq!(e.session_end_utc, at("2026-11-18T19:20:00Z"));

    // A translated destination that differs from the original is kept.
    let e = event(run(&line(
        "SDEL",
        &[("XDADDR", "198.51.100.99"), ("XDPORT", "8443")],
        "2026-11-19 00:20:00",
    )));
    assert_eq!(e.extensions["bng.xdaddr"], "198.51.100.99");
    assert_eq!(e.extensions["bng.xdport"], "8443");
}

#[test]
fn the_time_zone_is_the_devices_with_explicit_answers() {
    // Europe/Berlin is UTC+1 in November: 20:18:30 local is 19:18:30 UTC.
    let berlin = |time: &str| {
        let raw = line("SADD", &[], time);
        (run_at(&raw, BERLIN, RECEIVE), raw)
    };
    let e = event(berlin("2026-11-18 20:18:30").0);
    assert_eq!(e.session_start_utc, at("2026-11-18T19:18:30Z"));
    assert_eq!(e.extensions["bng.time_zone"], "Europe/Berlin");
    // In summer it is UTC+2: a session started on 1 July 12:00 local began at 10:00 UTC.
    let e = event(berlin("2026-07-01 12:00:00").0);
    assert_eq!(e.session_start_utc, at("2026-07-01T10:00:00Z"));
    // 25 Oct 2026, 02:30 happens twice; 29 Mar 2026, 02:30 never happens.
    let (outcome, raw) = berlin("2026-10-25 02:30:00");
    assert_eq!(quarantined(outcome, &raw).reason(), R::AmbiguousTimestamp);
    let (outcome, raw) = berlin("2026-03-29 02:30:00");
    assert_eq!(quarantined(outcome, &raw).reason(), R::InvalidTimestamp);

    // No zone configured: the local time cannot be read.
    let raw = line("SDEL", &[], "2026-11-19 00:20:00");
    let q = quarantined(run_at(&raw, NO_ZONE, RECEIVE), &raw);
    assert_eq!(q.reason(), R::AmbiguousTimestamp);
    assert_eq!(q.reason_detail, "field=time device timezone not configured");

    for bad in [
        "2026-11-19T00:20:00",
        "2026-11-19 0:20:00",
        "2026-13-19 00:20:00",
        "x",
    ] {
        let raw = line("SDEL", &[], bad);
        assert_eq!(
            quarantined(run(&raw), &raw).reason(),
            R::InvalidTimestamp,
            "{bad}"
        );
    }
}

#[test]
fn the_time_field_is_checked_against_the_header() {
    let limit = TIME_CROSS_CHECK_SECONDS;
    assert_eq!(limit, 300);
    // The header is 19:20:00.250Z, 00:20:00 in Karachi.
    for (msgid, time, accepted) in [
        ("SDEL", "2026-11-19 00:25:00", true),  // +300 s
        ("SDEL", "2026-11-19 00:25:01", false), // +301 s
        ("SDEL", "2026-11-19 00:15:00", true),  // -300 s
        ("SDEL", "2026-11-19 00:14:59", false), // -301 s
        ("SDEL", "2026-11-18 19:20:00", false), // written in UTC: the zone is wrong
        ("SADD", "2026-11-19 00:25:00", true),  // a start may not be after the line by more
        ("SADD", "2026-11-19 00:25:01", false),
        ("SADD", "2026-11-17 00:20:00", true), // a session open for two days
    ] {
        let raw = line(msgid, &[], time);
        match run(&raw) {
            ParseOutcome::Event(_) => assert!(accepted, "{msgid} {time}"),
            outcome => {
                assert!(!accepted, "{msgid} {time}");
                let q = quarantined(outcome, &raw);
                assert_eq!(q.reason(), R::InvalidTimestamp);
                assert!(
                    q.reason_detail
                        .starts_with("field=time differs from the header")
                );
            }
        }
    }
}

#[test]
fn icmp_sessions_have_no_ports_and_keep_their_query_ids() {
    let raw = line(
        "SDEL",
        &[
            ("PROTO", "1"),
            ("ISPORT", "512"),
            ("IDPORT", "0"),
            ("XSPORT", "3072"),
            ("XDPORT", "0"),
        ],
        "2026-11-19 00:20:00",
    );
    let e = event(run(&raw));
    assert_eq!(e.protocol(), Protocol::Icmp);
    assert_eq!(e.protocol_number, Some(1));
    assert_eq!(
        (
            e.source_port,
            e.destination_port,
            e.private_port,
            e.public_port
        ),
        (None, None, None, None)
    );
    assert_eq!(e.public_ip, "203.0.113.130");
    assert_eq!(e.extensions["bng.icmp_inside_id"], "512");
    assert_eq!(e.extensions["bng.icmp_outside_id"], "3072");
}

#[test]
fn cgnat_inside_addresses_and_usernames_are_kept_as_written() {
    for inside in [
        "100.64.0.0",
        "100.64.0.1",
        "100.100.100.100",
        "100.127.255.255",
    ] {
        let e = event(run(&line(
            "SDEL",
            &[("ISADDR", inside)],
            "2026-11-19 00:20:00",
        )));
        assert_eq!(e.private_ip, inside);
    }
    for name in [
        "user.Example01",
        "A.B.C9",
        "UPPER",
        "123",
        "a.b.c.d.e",
        "Mixed.Case.42",
    ] {
        let e = event(run(&line(
            "SDEL",
            &[("USERNAME", name)],
            "2026-11-19 00:20:00",
        )));
        assert_eq!(e.subscriber_ref, name);
        assert_eq!(e.subscriber_ref_source(), SubscriberRefSource::BngUsername);
    }
    // RFC 5424 escapes are undone.
    let e = event(run(&line(
        "SDEL",
        &[("USERNAME", r#"a\"b\\c\]d"#)],
        "2026-11-19 00:20:00",
    )));
    assert_eq!(e.subscriber_ref, r#"a"b\c]d"#);
    // Surrounding spaces are trimmed and flagged; no name means no subscriber.
    let e = event(run(&line(
        "SDEL",
        &[("USERNAME", " user.Example01 ")],
        "2026-11-19 00:20:00",
    )));
    assert_eq!(e.subscriber_ref, "user.Example01");
    assert!(
        e.validation_flags
            .contains(&(ValidationFlag::SubscriberRefTrimmed as i32))
    );
    let e = event(run(&line(
        "SDEL",
        &[("USERNAME", "")],
        "2026-11-19 00:20:00",
    )));
    assert_eq!(
        (e.subscriber_ref.as_str(), e.subscriber_ref_source()),
        ("", SubscriberRefSource::None)
    );

    let longest = "u".repeat(MAX_USERNAME_BYTES);
    let e = event(run(&line(
        "SDEL",
        &[("USERNAME", &longest)],
        "2026-11-19 00:20:00",
    )));
    assert_eq!(e.subscriber_ref.len(), MAX_USERNAME_BYTES);
    let too_long = "u".repeat(MAX_USERNAME_BYTES + 1);
    let raw = line("SDEL", &[("USERNAME", &too_long)], "2026-11-19 00:20:00");
    let q = quarantined(run(&raw), &raw);
    assert_eq!(
        (q.reason(), q.reason_detail.as_str()),
        (R::FieldTooLong, "field=USERNAME")
    );
    let raw = line("SDEL", &[("USERNAME", "user\tname")], "2026-11-19 00:20:00");
    let q = quarantined(run(&raw), &raw);
    assert_eq!(
        (q.reason(), q.reason_detail.as_str()),
        (R::InvalidField, "field=USERNAME")
    );
}

#[test]
fn ipv6_and_other_protocols_are_flagged_not_guessed() {
    let raw = line(
        "SDEL",
        &[
            ("IATYP", "IPv6"),
            ("ISADDR", "2001:db8::10"),
            ("XATYP", "IPv6"),
            ("XSADDR", "2001:db8::30"),
        ],
        "2026-11-19 00:20:00",
    );
    let q = quarantined(run(&raw), &raw);
    assert_eq!(q.reason(), R::UnsupportedFormat);
    assert_eq!(q.reason_detail, "field=IATYP address type is not IPv4");
    assert_eq!(
        (q.vendor(), q.device_id.as_str()),
        (Vendor::Bng, "dev-karachi")
    );
    // NAT64-like: IPv4 inside, IPv6 outside.
    let raw = line("SDEL", &[("XATYP", "IPv6")], "2026-11-19 00:20:00");
    assert_eq!(
        quarantined(run(&raw), &raw).reason_detail,
        "field=XATYP address type is not IPv4"
    );
    for proto in ["47", "50", "132", "0"] {
        let raw = line("SDEL", &[("PROTO", proto)], "2026-11-19 00:20:00");
        assert_eq!(
            quarantined(run(&raw), &raw).reason(),
            R::UnsupportedFormat,
            "{proto}"
        );
    }
}

#[test]
fn garbled_values_are_quarantined_with_a_reason() {
    for (set, reason, detail) in [
        (
            ("ISADDR", "100.064.1.1"),
            R::InvalidIpAddress,
            "field=ISADDR",
        ),
        (("XSADDR", "203.0.113"), R::InvalidIpAddress, "field=XSADDR"),
        (
            ("IDADDR", "2001:db8::1"),
            R::InvalidIpAddress,
            "field=IDADDR",
        ),
        (("XSPORT", "65536"), R::InvalidPort, "field=XSPORT"),
        (("ISPORT", "0443"), R::InvalidPort, "field=ISPORT"),
        (("IDPORT", "-1"), R::InvalidPort, "field=IDPORT"),
        (("XDPORT", ""), R::InvalidPort, "field=XDPORT"),
        (("PROTO", "tcp"), R::InvalidField, "field=PROTO"),
        (("PROTO", "256"), R::InvalidField, "field=PROTO"),
        (("TRIG", ""), R::InvalidField, "field=TRIG"),
        (("TRIG", "BAD TRIG"), R::InvalidField, "field=TRIG"),
        (("SSUBIX", "x"), R::InvalidField, "field=SSUBIX"),
    ] {
        let raw = line("SDEL", &[set], "2026-11-19 00:20:00");
        let q = quarantined(run(&raw), &raw);
        assert_eq!(
            (q.reason(), q.reason_detail.as_str()),
            (reason, detail),
            "{set:?}"
        );
        assert_eq!(q.device_id, "dev-karachi");
    }
}

#[test]
fn malformed_structure_is_quarantined_with_a_reason() {
    let header = format!("<134>1 2026-11-18T19:20:00.250Z {HOST}");
    let tail = "time='2026-11-19 00:20:00'.";
    let good = sd(&fields(&[]));
    let mut extra = fields(&[]);
    extra.push(("NEWFIELD".into(), "1".into()));
    let cases = [
        (
            format!("{header} NAT 4242 SDEL - {tail}"),
            R::MalformedSyntax,
            "no structured data",
        ),
        (
            format!("{header} NAT 4242 - {good} {tail}"),
            R::UnsupportedFormat,
            "msgid is not SADD or SDEL",
        ),
        (
            format!("{header} NAT 4242 SUPD {good} {tail}"),
            R::UnsupportedFormat,
            "msgid is not SADD or SDEL",
        ),
        (
            format!("{header} OTHER 4242 SDEL {good} {tail}"),
            R::UnsupportedFormat,
            "app_name is not NAT",
        ),
        (
            format!("{header} NAT 4242 SDEL [other a=\"b\"] {tail}"),
            R::UnsupportedFormat,
            "structured data is not an nsess element",
        ),
        (
            format!("{header} NAT 4242 SDEL {good}[meta x=\"y\"] {tail}"),
            R::UnsupportedFormat,
            "more than one structured-data element",
        ),
        (
            format!(
                "{header} NAT 4242 SDEL {} {tail}",
                good.replace(" PROTO", "  PROTO")
            ),
            R::MalformedSyntax,
            "structured data",
        ),
        (
            format!(
                "{header} NAT 4242 SDEL {} {tail}",
                good.replace("PROTO=\"6\"", "PROTO=6")
            ),
            R::MalformedSyntax,
            "structured data",
        ),
        (
            format!("{header} NAT 4242 SDEL {good}"),
            R::TruncatedMessage,
            "time field cut short",
        ),
        (
            format!("{header} NAT 4242 SDEL {good} time='2026-11-19 00:2"),
            R::TruncatedMessage,
            "time field cut short",
        ),
        (
            format!("{header} NAT 4242 SDEL {good} {tail} more"),
            R::MalformedSyntax,
            "text after the time field",
        ),
        (
            format!("{header} NAT 4242 SDEL {good} at 00:20"),
            R::MalformedSyntax,
            "no time field",
        ),
    ];
    for (raw, reason, detail) in cases {
        let q = quarantined(run(&raw), &raw);
        assert_eq!(
            (q.reason(), q.reason_detail.as_str()),
            (reason, detail),
            "{raw}"
        );
    }
    for name in FIELDS {
        let without: Vec<(String, String)> =
            fields(&[]).into_iter().filter(|(k, _)| k != name).collect();
        let raw = format!("{header} NAT 4242 SDEL {} {tail}", sd(&without));
        let q = quarantined(run(&raw), &raw);
        assert_eq!(q.reason_detail, format!("missing field={name}"));
    }

    // A field the parser does not know is ignored, with a warning that names no value.
    let raw = format!("{header} NAT 4242 SDEL {} {tail}", sd(&extra));
    let e = event(run(&raw));
    assert_eq!(e.parse_status(), ParseStatus::OkWithWarnings);
    assert_eq!(
        e.warnings,
        ["bng: 1 unknown structured-data field(s) ignored"]
    );
}

#[test]
fn every_prefix_of_a_line_gives_exactly_one_outcome() {
    let full = line("SDEL", &[], "2026-11-19 00:20:00");
    let without_stop = full.strip_suffix('.').expect("full stop");
    let allowed = [
        R::EmptyMessage,
        R::MissingSyslogHeader,
        R::DeviceIdentityMismatch,
        R::UnsupportedFormat,
        R::TruncatedMessage,
        R::MalformedSyntax,
        R::InvalidTimestamp,
    ];
    for end in 0..full.len() {
        let prefix = &full[..end];
        match run(prefix) {
            ParseOutcome::Event(_) => assert_eq!(prefix, without_stop),
            ParseOutcome::Quarantine(q) => {
                assert!(allowed.contains(&q.reason()), "{end}: {:?}", q.reason());
                assert_eq!(q.raw_payload, prefix.as_bytes());
            }
        }
    }
    assert!(matches!(run(&full), ParseOutcome::Event(_)));
}
