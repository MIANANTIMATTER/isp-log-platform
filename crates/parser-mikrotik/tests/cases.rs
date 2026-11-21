//! Every edge case in `docs/spec/MIKROTIK_LOG_FORMAT.md` section 3, plus unsupported shapes.

mod support;

use common::canonical::v1::{
    CanonicalEvent, ConnectionState, Protocol, QuarantineReason as R, QuarantineRecord,
    SubscriberRefSource, TcpFlag, ValidationFlag,
};
use parser_core::{IngestContext, ParseOutcome, ParserLimits, process_record};

const SOURCE: &str = "192.0.2.12";
const HEAD: &str = "Nov 19 00:20:00 EXAMPLE-BRAS-R2 EXAMPLE-BRAS-R6: EXAMPLE-BRAS-R6 forward:";
const TUPLE: &str = "198.18.0.5:1000->198.51.100.1:443, NAT (198.18.0.5:1000->203.0.113.197:1000)->198.51.100.1:443, len 60";

fn run(raw: &[u8]) -> ParseOutcome {
    let ingest = IngestContext {
        stream: "test",
        position: 0,
        receive_time_utc: support::timestamp("2026-11-18T19:20:01Z"),
        source_address: SOURCE,
        collector_id: "collector-dev-01",
    };
    process_record(
        raw,
        &ingest,
        &support::load_directory(),
        &support::registry(),
        &ParserLimits::default(),
    )
}

fn accept(line: &str) -> CanonicalEvent {
    match run(line.as_bytes()) {
        ParseOutcome::Event(e) => *e,
        ParseOutcome::Quarantine(q) => {
            panic!("{line}\nquarantined: {:?} {}", q.reason(), q.reason_detail)
        }
    }
}

fn reject(line: &str) -> QuarantineRecord {
    match run(line.as_bytes()) {
        ParseOutcome::Quarantine(q) => {
            assert_eq!(q.raw_payload, line.as_bytes(), "raw evidence is preserved");
            *q
        }
        ParseOutcome::Event(_) => panic!("accepted: {line}"),
    }
}

/// A valid line with the given middle (`in:` to before `proto`) and protocol clause.
fn line(interfaces: &str, options: &str, proto: &str) -> String {
    format!("{HEAD} in:{interfaces}, {options} proto {proto}, {TUPLE}")
}

fn udp(options: &str) -> String {
    line("<pppoe-user1> out:ether4", options, "UDP")
}

const STATE: &str = "connection-state:new,snat";

#[test]
fn options_in_any_order() {
    for options in [
        format!("packet-mark:icmp {STATE} src-mac AA:BB:CC:DD:EE:01,"),
        format!("{STATE} packet-mark:icmp src-mac AA:BB:CC:DD:EE:01,"),
        format!("src-mac AA:BB:CC:DD:EE:01, {STATE} packet-mark:icmp"),
    ] {
        let e = accept(&udp(&options).replace(",  proto", ", proto"));
        assert_eq!(e.packet_mark, "icmp");
        assert_eq!(e.source_mac, "AA:BB:CC:DD:EE:01");
        assert_eq!(e.connection_state(), ConnectionState::New);
    }
    let e = accept(&udp(STATE));
    assert!(e.packet_mark.is_empty() && e.source_mac.is_empty());
}

#[test]
fn src_mac_is_upper_cased_and_validated() {
    let e = accept(&udp(&format!("{STATE} src-mac aa:bb:cc:dd:ee:01,")));
    assert_eq!(e.source_mac, "AA:BB:CC:DD:EE:01");
    let q = reject(&udp(&format!("{STATE} src-mac not-a-mac,")));
    assert_eq!(q.reason(), R::InvalidField);
}

#[test]
fn unknown_options_are_preserved_not_lost() {
    let e = accept(&udp(&format!("{STATE} connection-mark:gold")));
    assert_eq!(e.extensions["mikrotik.connection_mark"], "gold");
}

#[test]
fn repeated_or_excessive_options_are_rejected() {
    assert_eq!(
        reject(&udp(&format!("{STATE} {STATE}"))).reason(),
        R::MalformedSyntax
    );
    assert_eq!(
        reject(&udp(&format!("{STATE} x:1 x:2"))).reason(),
        R::MalformedSyntax
    );
    let many: Vec<String> = (0..17).map(|i| format!("k{i}:v")).collect();
    assert_eq!(
        reject(&udp(&format!("{STATE} {}", many.join(" ")))).reason(),
        R::FieldTooLong
    );
}

#[test]
fn subscriber_names_and_interfaces() {
    for (written, name) in [
        ("<pppoe-user.name.8mb.wc>", "user.name.8mb.wc"),
        ("<pppoe-mt-user>", "mt-user"),
        ("<pppoe-UserName>", "UserName"),
        ("<pppoe-Xx00-yy>", "Xx00-yy"),
        ("<pppoe-0000x>", "0000x"),
    ] {
        let e = accept(&line(&format!("{written} out:ether4"), STATE, "UDP"));
        assert_eq!(e.subscriber_ref, name);
        assert_eq!(e.input_interface, format!("pppoe-{name}"));
        assert_eq!(
            e.subscriber_ref_source(),
            SubscriberRefSource::PppoeInterface
        );
    }

    let e = accept(&line("<pppoe-user.267 > out:ether4", STATE, "UDP"));
    assert_eq!(e.subscriber_ref, "user.267");
    assert_eq!(
        e.input_interface, "pppoe-user.267 ",
        "raw interface is kept"
    );
    assert!(
        e.validation_flags
            .contains(&(ValidationFlag::SubscriberRefTrimmed as i32))
    );

    for interfaces in [
        "sfp-sfpplus1 out:ether1",
        "XX-vlan-Input-1001 out:XX-vlan-Input-1001",
        "<l2tp-tunnel1> out:ether1",
        "<pppoe-> out:ether1",
    ] {
        let e = accept(&line(interfaces, STATE, "UDP"));
        assert!(e.subscriber_ref.is_empty(), "{interfaces}");
        assert_eq!(e.subscriber_ref_source(), SubscriberRefSource::None);
    }

    let e = accept(&line("ether1 out:<pppoe-downstream >", STATE, "UDP"));
    assert_eq!(e.output_interface, "pppoe-downstream ");
}

#[test]
fn tcp_flags_are_kept_in_log_order() {
    let e = accept(&line("ether1 out:ether2", STATE, "TCP (ACK,PSH)"));
    assert_eq!(e.protocol(), Protocol::Tcp);
    assert_eq!(e.protocol_number, Some(6));
    assert_eq!(e.tcp_flags, vec![TcpFlag::Ack as i32, TcpFlag::Psh as i32]);

    let e = accept(&line(
        "ether1 out:ether2",
        STATE,
        "TCP (SYN,ACK,FIN,RST,PSH,URG,ECE,CWR)",
    ));
    assert_eq!(e.tcp_flags.len(), 8);

    assert!(
        accept(&line("ether1 out:ether2", STATE, "TCP"))
            .tcp_flags
            .is_empty()
    );
    assert_eq!(
        reject(&line("ether1 out:ether2", STATE, "TCP (BOGUS)")).reason(),
        R::InvalidField
    );
    assert_eq!(
        reject(&line("ether1 out:ether2", STATE, "UDP (SYN)")).reason(),
        R::MalformedSyntax
    );
}

#[test]
fn icmp_has_no_ports() {
    let raw = format!(
        "{HEAD} in:ether1 out:ether2, {STATE} proto ICMP (type 8, code 0), 198.18.0.5->198.51.100.1, NAT (198.18.0.5->203.0.113.197)->198.51.100.1, len 84"
    );
    let e = accept(&raw);
    assert_eq!(e.protocol(), Protocol::Icmp);
    assert_eq!((e.icmp_type, e.icmp_code), (Some(8), Some(0)));
    assert_eq!((e.source_port, e.public_port), (None, None));

    assert_eq!(
        reject(&raw.replace("type 8", "type 300")).reason(),
        R::InvalidField
    );
    assert_eq!(
        reject(&raw.replace(" (type 8, code 0)", "")).reason(),
        R::MalformedSyntax
    );
}

#[test]
fn shapes_without_real_samples_are_quarantined_not_guessed() {
    let base = udp(STATE);
    for (changed, reason) in [
        (base.replace(",snat", ",dstnat"), R::UnsupportedFormat),
        (base.replace(",snat", ",snat+dstnat"), R::UnsupportedFormat),
        (base.replace(",snat", ""), R::UnsupportedFormat),
        (base.replace("forward:", "srcnat:"), R::UnsupportedFormat),
        (
            base.replace(
                "198.18.0.5:1000->198.51.100.1:443, NAT",
                "[2001:db8::1]:1000->[2001:db8::2]:443, NAT",
            ),
            R::UnsupportedFormat,
        ),
        (base.replace("proto UDP", "proto GRE"), R::InvalidField),
        (
            base.replace("connection-state:new", "connection-state:weird"),
            R::InvalidField,
        ),
    ] {
        assert_eq!(reject(&changed).reason(), reason, "{changed}");
    }
}

#[test]
fn field_validation_reasons() {
    let base = udp(STATE);
    for (changed, reason, detail) in [
        (
            base.replacen("198.18.0.5", "198.18.0.500", 1),
            R::InvalidIpAddress,
            "field=source_ip value=198.18.0.500",
        ),
        (
            base.replacen("198.18.0.5", "198.018.0.5", 1),
            R::InvalidIpAddress,
            "field=source_ip value=198.018.0.5",
        ),
        (
            base.replace("->203.0.113.197:1000", "->203.0.113.197:70000"),
            R::InvalidPort,
            "field=public_port value=70000",
        ),
        (
            base.replace("->203.0.113.197:1000", "->203.0.113.197:99999999999999"),
            R::InvalidPort,
            "field=public_port value=99999999999999",
        ),
        (
            base.replace("NAT (198.18.0.5", "NAT (198.18.0.6"),
            R::MalformedSyntax,
            "NAT clause does not match packet tuple",
        ),
        (
            base.replace(")->198.51.100.1:443", ")->198.51.100.2:443"),
            R::MalformedSyntax,
            "NAT clause does not match packet tuple",
        ),
        (
            base.replace("len 60", "len 99999999999"),
            R::InvalidField,
            "field=packet_length value=99999999999",
        ),
    ] {
        let q = reject(&changed);
        assert_eq!((q.reason(), q.reason_detail.as_str()), (reason, detail));
    }
    assert_eq!(
        reject(&base.replace("len 60", "len 70000")).reason(),
        R::InvalidField
    );
}

#[test]
fn router_name_inside_the_body_must_match_the_tag() {
    let raw = udp(STATE).replacen(
        "EXAMPLE-BRAS-R6: EXAMPLE-BRAS-R6 forward",
        "EXAMPLE-BRAS-R6: EXAMPLE-BRAS-R9 forward",
        1,
    );
    let q = reject(&raw);
    assert_eq!(q.reason(), R::DeviceIdentityMismatch);
    assert!(q.device_id.is_empty(), "identity is not trusted");
}

#[test]
fn hairpin_needs_all_three_addresses_equal() {
    let flag = ValidationFlag::Hairpin as i32;
    assert!(!accept(&udp(STATE)).validation_flags.contains(&flag));
    let same = udp(STATE)
        .replace("198.18.0.5", "203.0.113.197")
        .replace("198.51.100.1", "203.0.113.197");
    assert!(accept(&same).validation_flags.contains(&flag));
}

#[test]
fn identical_lines_are_separate_events() {
    let raw = udp(STATE);
    let directory = support::load_directory();
    let registry = support::registry();
    let limits = ParserLimits::default();
    let ids: Vec<String> = [0u64, 300]
        .iter()
        .map(|position| {
            let ingest = IngestContext {
                stream: "test",
                position: *position,
                receive_time_utc: support::timestamp("2026-11-18T19:20:01Z"),
                source_address: SOURCE,
                collector_id: "collector-dev-01",
            };
            match process_record(raw.as_bytes(), &ingest, &directory, &registry, &limits) {
                ParseOutcome::Event(e) => e.event_id,
                ParseOutcome::Quarantine(q) => panic!("{:?}", q.reason()),
            }
        })
        .collect();
    assert_ne!(ids[0], ids[1]);
}

/// A line cut anywhere is quarantined, except inside the final `len` digits, where the remaining
/// text is itself a complete line. The raw line is kept in that case too.
#[test]
fn truncation_at_every_byte() {
    let raw = udp(&format!(
        "packet-mark:icmp {STATE} src-mac AA:BB:CC:DD:EE:01,"
    ))
    .replace(",  proto", ", proto");
    assert!(matches!(run(raw.as_bytes()), ParseOutcome::Event(_)));
    let last_valid = raw.len() - "0".len();
    for cut in 0..raw.len() {
        let outcome = run(&raw.as_bytes()[..cut]);
        if cut == last_valid {
            assert!(matches!(outcome, ParseOutcome::Event(_)), "cut {cut}");
        } else {
            assert!(matches!(outcome, ParseOutcome::Quarantine(_)), "cut {cut}");
        }
    }
}

const TOPICS: &str = "Nov 19 00:20:00 192.0.2.12 firewall,info";
const R6: &str = "EXAMPLE-BRAS-R6";

#[test]
fn routeros_topics_header_is_read_and_preserved() {
    let e = accept(&format!(
        "{TOPICS} {R6}: {R6} forward: in:<pppoe-user1> out:uplink 1, {STATE} proto UDP, {TUPLE}"
    ));
    assert_eq!(e.syslog_tag, R6);
    assert_eq!(e.extensions["syslog.topics"], "firewall,info");
    assert_eq!(e.output_interface, "uplink 1");
    assert_eq!(e.repeat_count, 1);
}

#[test]
fn collapsed_repeat_with_topics_is_one_row() {
    let body = format!("{R6} forward: in:<pppoe-user1> out:ether4, {STATE} proto UDP, {TUPLE}");
    let e = accept(&format!(
        "{TOPICS} message repeated 3 times: [ {R6}: {body}]"
    ));
    assert_eq!(e.repeat_count, 3);
    assert_eq!(e.syslog_tag, R6);
    assert_eq!(e.extensions["syslog.topics"], "firewall,info");

    let wrong_tag = format!("{TOPICS} message repeated 3 times: [ OTHER-ROUTER: {body}]");
    assert_eq!(reject(&wrong_tag).reason(), R::DeviceIdentityMismatch);
    let wrong_prefix = format!(
        "{TOPICS} message repeated 3 times: [ {R6}: OTHER-ROUTER forward: in:<pppoe-user1> out:ether4, {STATE} proto UDP, {TUPLE}]"
    );
    assert_eq!(reject(&wrong_prefix).reason(), R::DeviceIdentityMismatch);
}

#[test]
fn text_that_only_resembles_topics_has_no_header() {
    let rest =
        format!("{R6}: {R6} forward: in:<pppoe-user1> out:ether4, {STATE} proto UDP, {TUPLE}");
    for topics in [
        "Firewall,Info",
        "firewall,",
        ",info",
        "firewall,,info",
        "firewall info",
    ] {
        let q = reject(&format!("Nov 19 00:20:00 192.0.2.12 {topics} {rest}"));
        assert_eq!(q.reason(), R::MissingSyslogHeader, "{topics}");
    }
    let q = reject(&format!(
        "{TOPICS} message repeated 3 times: [ no tag here]"
    ));
    assert_eq!(q.reason(), R::MissingSyslogHeader);
}

#[test]
fn priority_clause_is_preserved() {
    let tuple = TUPLE.replace(", len 60", ", prio 7->0, len 60");
    let e = accept(&format!(
        "{HEAD} in:<pppoe-user1> out:ether4, {STATE} proto UDP, {tuple}"
    ));
    assert_eq!(e.extensions["mikrotik.prio"], "7->0");
    assert_eq!(e.packet_length, Some(60));
}

#[test]
fn broken_priority_clause_is_quarantined() {
    for value in ["7", "7->", "->0", "x->0", "1000->0", "1->2->3", "7=>0"] {
        let tuple = TUPLE.replace(", len 60", &format!(", prio {value}, len 60"));
        let q = reject(&format!(
            "{HEAD} in:<pppoe-user1> out:ether4, {STATE} proto UDP, {tuple}"
        ));
        assert_eq!(q.reason(), R::MalformedSyntax, "{value}");
    }
    let tuple = TUPLE.replace(", len 60", ", prio 7->0, len 60");
    let duplicate =
        format!("{HEAD} in:<pppoe-user1> out:ether4, {STATE} prio:9 proto UDP, {tuple}");
    assert_eq!(reject(&duplicate).reason(), R::MalformedSyntax);
}

#[test]
fn out_interface_may_contain_single_spaces_only() {
    for name in ["uplink 1", "UP-LINK_2.a b", "a b c"] {
        let e = accept(&line(&format!("<pppoe-user1> out:{name}"), STATE, "UDP"));
        assert_eq!(e.output_interface, name);
    }
    for name in [
        "uplink  1",
        " uplink",
        "uplink 1 ",
        "uplink\t1",
        "uplink 1 connection-state:new",
    ] {
        let q = reject(&line(&format!("<pppoe-user1> out:{name}"), STATE, "UDP"));
        assert_eq!(q.reason(), R::MalformedSyntax, "{name:?}");
    }
}

#[test]
fn stray_ctrl_z_byte_is_quarantined() {
    assert_eq!(reject("\u{1a}").reason(), R::MissingSyslogHeader);
}
