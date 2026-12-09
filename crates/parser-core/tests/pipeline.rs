//! The shared record pipeline, tested with a stub vendor adapter.

use common::canonical::v1::{
    CanonicalEvent, ConnectionState, EventCategory, EventType, IpFamily, NatType, Protocol,
    QuarantineReason as R, QuarantineRecord, SubscriberRefSource, ValidationFlag, Vendor,
};
use common::validation::{ValidationLimits, validate_event, validate_quarantine};
use jiff::tz::TimeZone;
use parser_core::envelope::parse_header;
use parser_core::time::local_to_utc;
use parser_core::{
    BodyInput, DeviceContext, DeviceDirectory, DeviceLookup, DuplicateParser, IngestContext,
    NameField, ParseOutcome, Parser, ParserLimits, ParserRegistry, Rejection, ReportedNames,
    SourceInfo, process_record,
};
use pbjson_types::Timestamp;

const KARACHI: &str = "192.0.2.1";
const NO_ZONE: &str = "192.0.2.2";
const BERLIN: &str = "192.0.2.3";
const DISABLED: &str = "192.0.2.4";
const OLD_PARSER: &str = "192.0.2.5";
/// 2026-11-18T19:20:01Z
const RECEIVE: i64 = 1_795_029_601;

struct Stub;

impl Parser for Stub {
    fn parser_id(&self) -> &'static str {
        "stub-parser"
    }
    fn parser_version(&self) -> &'static str {
        "1.2.3"
    }
    fn parse_body(&self, input: &BodyInput<'_>, e: &mut CanonicalEvent) -> Result<(), Rejection> {
        match input.body {
            "reject" => return Err(Rejection::new(R::MalformedSyntax, "x".repeat(2000))),
            "mismatch" => return Err(Rejection::new(R::DeviceIdentityMismatch, "name")),
            "invalid" => return Ok(()),
            // Shows what the adapter was given, so the test can check it.
            "echo" => {
                e.vendor_event_code = format!(
                    "msgid={:?} sd={:?} zone={:?}",
                    input.msgid,
                    input.structured_data,
                    input.timezone.and_then(TimeZone::iana_name)
                );
            }
            _ => {}
        }
        e.event_type = EventType::FirewallConnection as i32;
        e.event_category = EventCategory::Network as i32;
        e.ip_family = IpFamily::Ipv4 as i32;
        e.protocol = Protocol::Udp as i32;
        e.protocol_number = Some(17);
        e.source_ip = "198.18.0.1".into();
        e.source_port = Some(1000);
        e.destination_ip = "198.51.100.1".into();
        e.destination_port = Some(53);
        e.nat_type = NatType::None as i32;
        e.connection_state = ConnectionState::New as i32;
        e.subscriber_ref_source = SubscriberRefSource::None as i32;
        Ok(())
    }
}

struct Directory(Vec<(&'static str, DeviceContext, bool)>);

impl DeviceDirectory for Directory {
    fn source(&self, source: &str) -> Option<SourceInfo<'_>> {
        self.0
            .iter()
            .find(|(a, ..)| *a == source)
            .map(|(_, d, _)| SourceInfo {
                tenant_id: &d.tenant_id,
                vendor: d.vendor,
            })
    }
    fn device(&self, source: &str, names: ReportedNames<'_>) -> DeviceLookup<'_> {
        match self.0.iter().find(|(a, ..)| *a == source) {
            Some((_, d, false)) => DeviceLookup::Disabled(d),
            Some((_, d, true)) if d.hostname == names.tag => DeviceLookup::Found(d),
            _ => DeviceLookup::Mismatch,
        }
    }
}

fn zone(name: &str) -> Option<TimeZone> {
    Some(TimeZone::get(name).expect("bundled timezone"))
}

fn device(id: &str, timezone: Option<TimeZone>, version: &str) -> DeviceContext {
    DeviceContext {
        tenant_id: "tenant-example".into(),
        device_id: id.into(),
        hostname: "ROUTER".into(),
        vendor: Vendor::Mikrotik,
        model: String::new(),
        parser_id: "stub-parser".into(),
        parser_version: version.into(),
        timezone,
        clock_skew_tolerance_seconds: 300,
        admission: parser_core::admission::AdmissionPolicy::default(),
    }
}

fn directory() -> Directory {
    Directory(vec![
        (
            KARACHI,
            device("dev-karachi", zone("Asia/Karachi"), "1.2.3"),
            true,
        ),
        (NO_ZONE, device("dev-no-zone", None, "1.2.3"), true),
        (
            BERLIN,
            device("dev-berlin", zone("Europe/Berlin"), "1.2.3"),
            true,
        ),
        (
            DISABLED,
            device("dev-disabled", zone("Asia/Karachi"), "1.2.3"),
            false,
        ),
        (
            OLD_PARSER,
            device("dev-old", zone("Asia/Karachi"), "9.9.9"),
            true,
        ),
    ])
}

fn run_at(raw: &[u8], source: &str, seconds: i64, limits: &ParserLimits) -> ParseOutcome {
    let mut registry = ParserRegistry::new();
    registry.register(Box::new(Stub)).expect("register");
    let ingest = IngestContext {
        stream: "test",
        position: 7,
        receive_time_utc: Timestamp { seconds, nanos: 0 },
        source_address: source,
        collector_id: "collector-test",
    };
    let outcome = process_record(raw, &ingest, &directory(), &registry, limits);
    let validation = ValidationLimits {
        max_message_bytes: limits.max_message_bytes,
        quarantine_payload_limit_bytes: limits.quarantine_payload_limit_bytes,
    };
    match &outcome {
        ParseOutcome::Event(e) => assert_eq!(validate_event(e, &validation), Ok(())),
        ParseOutcome::Quarantine(q) => assert_eq!(validate_quarantine(q, &validation), Ok(())),
    }
    outcome
}

fn run(raw: &str, source: &str) -> ParseOutcome {
    run_at(raw.as_bytes(), source, RECEIVE, &ParserLimits::default())
}

fn event(outcome: ParseOutcome) -> CanonicalEvent {
    match outcome {
        ParseOutcome::Event(e) => *e,
        ParseOutcome::Quarantine(q) => panic!("quarantined: {:?} {}", q.reason(), q.reason_detail),
    }
}

fn quarantined(outcome: ParseOutcome) -> QuarantineRecord {
    match outcome {
        ParseOutcome::Quarantine(q) => *q,
        ParseOutcome::Event(e) => panic!("accepted: {}", e.raw_message),
    }
}

const GOOD: &str = "Nov 19 00:20:00 HOST ROUTER: ok";

#[test]
fn registry_rejects_duplicates_and_finds_by_id() {
    let mut registry = ParserRegistry::new();
    registry.register(Box::new(Stub)).expect("first");
    assert_eq!(
        registry.register(Box::new(Stub)).err(),
        Some(DuplicateParser("stub-parser"))
    );
    assert!(registry.get("stub-parser").is_some());
    assert!(registry.get("other").is_none());
}

#[test]
fn accepted_record_carries_trusted_context() {
    let e = event(run(GOOD, KARACHI));
    assert_eq!(e.event_id, "test@7");
    assert_eq!(e.device_id, "dev-karachi");
    assert_eq!(e.syslog_tag, "ROUTER");
    assert_eq!(e.source_timezone, "Asia/Karachi");
    assert_eq!(e.repeat_count, 1);
    assert_eq!(e.raw_message, GOOD);
    assert_eq!(e.event_time_utc.expect("time").seconds, RECEIVE - 1);
}

#[test]
fn envelope_and_inventory_reasons() {
    for bad in ["", "not-an-ip", "192.0.2.300", "::ffff:192.0.2.1"] {
        let q = quarantined(run(GOOD, bad));
        assert_eq!(q.reason(), R::InvalidEnvelope, "{bad:?}");
        assert!(q.tenant_id.is_empty() && q.source_address.is_empty());
        assert_eq!(q.raw_payload, GOOD.as_bytes());
    }
    let q = quarantined(run_at(
        GOOD.as_bytes(),
        KARACHI,
        0,
        &ParserLimits::default(),
    ));
    assert_eq!(q.reason(), R::InvalidEnvelope);
    assert!(q.receive_time_utc.is_none());
    assert_eq!(q.source_address, KARACHI);

    // An unknown sender is rejected before its content is looked at.
    for raw in [GOOD, "", "garbage"] {
        let q = quarantined(run(raw, "192.0.2.200"));
        assert_eq!(q.reason(), R::UnknownDevice);
        assert!(q.tenant_id.is_empty() && q.device_id.is_empty());
        assert_eq!(q.source_address, "192.0.2.200");
    }

    let q = quarantined(run(GOOD, DISABLED));
    assert_eq!(q.reason(), R::DeviceDisabled);
    assert_eq!(q.device_id, "dev-disabled");

    let q = quarantined(run("Nov 19 00:20:00 HOST OTHER: ok", KARACHI));
    assert_eq!(q.reason(), R::DeviceIdentityMismatch);
    assert_eq!(q.tenant_id, "tenant-example");
    assert!(q.device_id.is_empty() && q.parser_id.is_empty());

    let q = quarantined(run(GOOD, OLD_PARSER));
    assert_eq!(q.reason(), R::NoParser);
    assert_eq!(q.device_id, "dev-old");
}

#[test]
fn size_and_encoding_limits() {
    let q = quarantined(run("", KARACHI));
    assert_eq!(q.reason(), R::EmptyMessage);

    let limits = ParserLimits {
        max_message_bytes: 2048,
        quarantine_payload_limit_bytes: 1024,
        ..ParserLimits::default()
    };
    // Exactly at the limit is not "too large".
    let at_limit = vec![b'a'; 2048];
    let q = quarantined(run_at(&at_limit, KARACHI, RECEIVE, &limits));
    assert_eq!(q.reason(), R::MissingSyslogHeader);
    assert!(
        q.raw_payload_truncated,
        "payload limit is lower than the message limit"
    );

    let big = vec![b'a'; 2049];
    let q = quarantined(run_at(&big, KARACHI, RECEIVE, &limits));
    assert_eq!(q.reason(), R::MessageTooLarge);
    assert!(q.raw_payload_truncated);
    assert_eq!(q.raw_payload.len(), 1024);
    assert_eq!(q.raw_length, 2049);
    assert_eq!(q.raw_archive_ref, "test@7+2049");

    let q = quarantined(run_at(
        b"Nov \xff",
        KARACHI,
        RECEIVE,
        &ParserLimits::default(),
    ));
    assert_eq!(q.reason(), R::InvalidUtf8);
    assert_eq!(q.reason_detail, "byte_offset=4");
    assert_eq!(q.raw_payload, b"Nov \xff");
}

#[test]
fn header_forms() {
    for bad in [
        "no header here",
        "Nov 19 00:20:00 HOST",
        "Nov 19 00:20:00 HOST ROUTER ok",
        "<192>Nov 19 00:20:00 HOST ROUTER: ok",
        "<999>Nov 19 00:20:00 HOST ROUTER: ok",
        "nov 19 00:20:00 HOST ROUTER: ok",
        "Nov   9 00:20:00 HOST ROUTER: ok",
        "Nov 123 00:20:00 HOST ROUTER: ok",
    ] {
        assert_eq!(
            quarantined(run(bad, KARACHI)).reason(),
            R::MissingSyslogHeader,
            "{bad}"
        );
    }

    let padded = event(run("Nov  9 00:20:00 HOST  ROUTER: ok", KARACHI));
    assert_eq!(padded.source_timestamp, "Nov  9 00:20:00");

    let wire = event(run("<134>Nov 19 00:20:00 HOST ROUTER: ok", KARACHI));
    assert_eq!(wire.extensions["syslog.facility"], "16");
    assert_eq!(wire.extensions["syslog.severity"], "6");

    let header = parse_header(
        "<134>1 2026-11-19T00:20:00+05:00 H APP 12 ID [a b=\"x\\]y\"][c d=\"e\"] \u{feff}body",
    )
    .expect("structured data");
    assert_eq!(header.tag, "APP");
    assert_eq!(header.body, "body");
    assert_eq!(header.msgid, Some("ID"));
    assert_eq!(header.structured_data, Some("[a b=\"x\\]y\"][c d=\"e\"]"));
    assert!(!header.truncated);

    // The nil values and RFC 3164 carry no MSGID and no structured data.
    let nil = parse_header("<134>1 2026-11-19T00:20:00Z H APP - - - body").expect("nil");
    assert_eq!(
        (nil.msgid, nil.structured_data, nil.body),
        (None, None, "body")
    );
    let old = parse_header(GOOD).expect("rfc 3164");
    assert_eq!(
        (old.msgid, old.structured_data, old.truncated),
        (None, None, false)
    );

    // Structured data with no message is allowed by RFC 5424.
    let bare = parse_header("<134>1 2026-11-19T00:20:00Z H APP 1 ID [a b=\"c\"]").expect("bare");
    assert_eq!((bare.structured_data, bare.body), (Some("[a b=\"c\"]"), ""));

    // A record that ends inside its structured data was cut short: the header is still read, so
    // the record is attributed to its device and quarantined as truncated.
    let cut =
        parse_header("<134>1 2026-11-19T00:20:00Z H APP - - [unterminated body").expect("cut");
    assert!(cut.truncated);
    assert_eq!(
        (cut.structured_data, cut.body),
        (Some("[unterminated body"), "")
    );
    let cut = parse_header("<134>1 2026-11-19T00:20:00Z H APP - - [a b=\"c\\").expect("cut");
    assert!(cut.truncated);
    assert!(parse_header("<134>1 2026-11-19T00:20:00Z H APP - - x").is_none());
}

#[test]
fn adapters_receive_msgid_structured_data_and_zone() {
    let e = event(run(
        "<134>1 2026-11-19T00:20:00Z HOST ROUTER 12 MSG7 [sd a=\"b\"] echo",
        KARACHI,
    ));
    assert_eq!(
        e.vendor_event_code,
        "msgid=Some(\"MSG7\") sd=Some(\"[sd a=\\\"b\\\"]\") zone=Some(\"Asia/Karachi\")"
    );
    let e = event(run(
        "<134>1 2026-11-19T00:20:00Z HOST ROUTER - - - echo",
        NO_ZONE,
    ));
    assert_eq!(e.vendor_event_code, "msgid=None sd=None zone=None");

    let raw = "<134>1 2026-11-19T00:20:00Z HOST ROUTER 12 MSG7 [sd a=\"b";
    let q = quarantined(run(raw, KARACHI));
    assert_eq!(q.reason(), R::TruncatedMessage);
    assert_eq!(q.device_id, "dev-karachi");
    assert_eq!(
        q.reason_detail,
        format!("ends_at_byte={} inside structured data", raw.len())
    );
    assert_eq!(q.raw_payload, raw.as_bytes());
}

#[test]
fn reported_names_pick_the_configured_field() {
    let header =
        parse_header("<134>1 2026-11-19T00:20:00Z edge-1 NAT 12 SADD - x").expect("header");
    let names = ReportedNames::from_header(&header);
    assert_eq!(names.get(NameField::Tag), "NAT");
    assert_eq!(names.get(NameField::Hostname), "edge-1");
    assert_eq!(NameField::default(), NameField::Tag);
    assert_eq!(ReportedNames::tag_only("R1").get(NameField::Hostname), "");
}

#[test]
fn local_times_convert_with_explicit_answers() {
    let utc = |zone: &str, date, clock| {
        let tz = TimeZone::get(zone).expect("bundled timezone");
        local_to_utc("t", &tz, date, clock).map(|t| t.seconds)
    };
    let at = |text: &str| {
        text.parse::<jiff::Timestamp>()
            .expect("timestamp")
            .as_second()
    };
    // A fixed UTC+5 zone: 15:04:05 local is 10:04:05 UTC.
    assert_eq!(
        utc("Asia/Karachi", (2026, 3, 1), (15, 4, 5)),
        Ok(at("2026-03-01T10:04:05Z"))
    );
    // A zone with daylight saving: UTC+2 in summer, UTC+1 in winter.
    assert_eq!(
        utc("Europe/Berlin", (2026, 7, 1), (12, 0, 0)),
        Ok(at("2026-07-01T10:00:00Z"))
    );
    assert_eq!(
        utc("Europe/Berlin", (2026, 1, 15), (12, 0, 0)),
        Ok(at("2026-01-15T11:00:00Z"))
    );
    // 25 Oct 2026, 02:30 happens twice; 29 Mar 2026, 02:30 never happens.
    let fold = utc("Europe/Berlin", (2026, 10, 25), (2, 30, 0)).expect_err("fold");
    assert_eq!(fold.reason, R::AmbiguousTimestamp);
    let gap = utc("Europe/Berlin", (2026, 3, 29), (2, 30, 0)).expect_err("gap");
    assert_eq!(gap.reason, R::InvalidTimestamp);
    let impossible = utc("Asia/Karachi", (2026, 2, 30), (0, 0, 0)).expect_err("30 Feb");
    assert_eq!(impossible.reason, R::InvalidTimestamp);
}

#[test]
fn time_rules() {
    let e = event(run(
        "<134>1 2026-11-19T00:20:00.250+05:00 H ROUTER - - - ok",
        NO_ZONE,
    ));
    let t = e.event_time_utc.expect("time");
    assert_eq!((t.seconds, t.nanos), (RECEIVE - 1, 250_000_000));
    assert!(e.source_timezone.is_empty() && e.validation_flags.is_empty());

    let q = quarantined(run(GOOD, NO_ZONE));
    assert_eq!(q.reason(), R::AmbiguousTimestamp);
    let q = quarantined(run("<134>1 2026-11-19T00:20:00 H ROUTER - - - ok", KARACHI));
    assert_eq!(q.reason(), R::AmbiguousTimestamp);

    for bad in [
        "Nov 31 00:20:00 HOST ROUTER: ok",
        "Feb 29 00:20:00 HOST ROUTER: ok",
        "Nov 19 25:20:00 HOST ROUTER: ok",
        "Nov 19 00:61:00 HOST ROUTER: ok",
        "Nov 19 00:20:60 HOST ROUTER: ok",
        "Foo 19 00:20:00 HOST ROUTER: ok",
        "<134>1 not-a-time H ROUTER - - - ok",
        "<134>1 2026-12-31T23:59:60Z H ROUTER - - - ok",
    ] {
        assert_eq!(
            quarantined(run(bad, KARACHI)).reason(),
            R::InvalidTimestamp,
            "{bad}"
        );
    }

    // Out of the accepted range: caught by shared validation.
    let q = quarantined(run(
        "<134>1 1970-01-01T00:00:00Z H ROUTER - - - ok",
        KARACHI,
    ));
    assert_eq!(q.reason(), R::InvalidTimestamp);

    // Berlin: 02:30 on 25 Oct occurs twice; 02:30 on 29 Mar does not exist.
    let oct = 1_793_016_000; // 2026-10-26, so the year resolves to 2026
    let q = quarantined(run_at(
        b"Oct 25 02:30:00 HOST ROUTER: ok",
        BERLIN,
        oct,
        &ParserLimits::default(),
    ));
    assert_eq!(q.reason(), R::AmbiguousTimestamp);
    let mar = 1_774_785_600; // 2026-03-29
    let q = quarantined(run_at(
        b"Mar 29 02:30:00 HOST ROUTER: ok",
        BERLIN,
        mar,
        &ParserLimits::default(),
    ));
    assert_eq!(q.reason(), R::InvalidTimestamp);
}

#[test]
fn lateness_flags_at_their_boundaries() {
    let limits = ParserLimits::default();
    let event_time = RECEIVE - 1;
    let flags =
        |receive: i64| event(run_at(GOOD.as_bytes(), KARACHI, receive, &limits)).validation_flags;
    let late = ValidationFlag::LateArrival as i32;
    let future = ValidationFlag::EventTimeInFuture as i32;
    assert!(!flags(event_time + 300).contains(&late));
    assert!(flags(event_time + 301).contains(&late));
    assert!(!flags(event_time - 300).contains(&future));
    assert!(flags(event_time - 301).contains(&future));
}

#[test]
fn adapter_rejections_keep_the_right_identity() {
    let q = quarantined(run("Nov 19 00:20:00 HOST ROUTER: reject", KARACHI));
    assert_eq!(q.reason(), R::MalformedSyntax);
    assert_eq!(q.device_id, "dev-karachi");
    assert_eq!(q.reason_detail.len(), 512, "detail is bounded");

    let q = quarantined(run("Nov 19 00:20:00 HOST ROUTER: mismatch", KARACHI));
    assert_eq!(q.reason(), R::DeviceIdentityMismatch);
    assert!(q.device_id.is_empty() && q.parser_id.is_empty());

    // An adapter that leaves required fields empty cannot produce an event.
    let q = quarantined(run("Nov 19 00:20:00 HOST ROUTER: invalid", KARACHI));
    assert_eq!(q.reason(), R::MalformedSyntax);
    assert!(q.reason_detail.starts_with("field="));
}

#[test]
fn repeat_wrapper() {
    let body = |b: &str| format!("Nov 19 00:20:00 HOST ROUTER: {b}");
    let e = event(run(&body("message repeated 5 times: [ ok]"), KARACHI));
    assert_eq!(e.repeat_count, 5);
    assert!(
        e.validation_flags
            .contains(&(ValidationFlag::RepeatedMessageCollapsed as i32))
    );

    let e = event(run(&body("message repeated 1 times: [ok]"), KARACHI));
    assert_eq!(e.repeat_count, 1);
    assert!(
        !e.validation_flags
            .contains(&(ValidationFlag::RepeatedMessageCollapsed as i32))
    );

    for (text, reason) in [
        ("message repeated 0 times: [ ok]", R::MalformedSyntax),
        ("message repeated x times: [ ok]", R::MalformedSyntax),
        ("message repeated 2 times: [ ok", R::TruncatedMessage),
        ("message repeated 99999999999 times: [ ok]", R::InvalidField),
    ] {
        assert_eq!(
            quarantined(run(&body(text), KARACHI)).reason(),
            reason,
            "{text}"
        );
    }
}
