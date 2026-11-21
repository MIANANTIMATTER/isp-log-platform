//! Token-based parser for MikroTik firewall NAT log lines (`mikrotik-firewall-nat`).
//!
//! Grammar and edge cases: `docs/spec/MIKROTIK_LOG_FORMAT.md`. The parser reads the line once from
//! left to right and never backtracks. Shapes with no real sample yet (dstnat, IPv6, other chains)
//! are quarantined, never guessed.

#![deny(unsafe_code, clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::net::Ipv4Addr;

use common::canonical::v1::{
    CanonicalEvent, ConnectionState, EventCategory, EventType, IpFamily, NatType, Protocol,
    QuarantineReason, SubscriberRefSource, TcpFlag, TranslationDirection, ValidationFlag,
};
use common::validation::{MAX_EXTENSIONS, MAX_PORT};
use parser_core::cursor::Cursor;
use parser_core::{BodyInput, Parser, Rejection};

/// Parser id used by the device inventory.
pub const PARSER_ID: &str = "mikrotik-firewall-nat";
/// Version of this adapter.
pub const PARSER_VERSION: &str = "0.2.0";

/// The MikroTik firewall NAT adapter.
#[derive(Debug, Clone, Copy, Default)]
pub struct MikrotikParser;

enum Failure {
    /// The line breaks the grammar; classified as truncated or malformed.
    Grammar,
    /// The line says it was translated but has no NAT clause.
    MissingNat,
    /// A specific reason is already known.
    Reject(Rejection),
}

impl From<Rejection> for Failure {
    fn from(rejection: Rejection) -> Self {
        Self::Reject(rejection)
    }
}

type Parsed<T> = Result<T, Failure>;

#[derive(Default)]
struct Options<'a> {
    packet_mark: Option<&'a str>,
    connection: Option<&'a str>,
    source_mac: Option<&'a str>,
    extra: Vec<(&'a str, &'a str)>,
}

enum Transport<'a> {
    Tcp(Option<&'a str>),
    Udp,
    Icmp { icmp_type: u32, icmp_code: u32 },
}

struct Tuple<'a> {
    source_ip: &'a str,
    source_port: Option<u32>,
    destination_ip: &'a str,
    destination_port: Option<u32>,
    public_ip: &'a str,
    public_port: Option<u32>,
    priority: Option<&'a str>,
    packet_length: u32,
}

impl Parser for MikrotikParser {
    fn parser_id(&self) -> &'static str {
        PARSER_ID
    }

    fn parser_version(&self) -> &'static str {
        PARSER_VERSION
    }

    fn parse_body(
        &self,
        input: &BodyInput<'_>,
        event: &mut CanonicalEvent,
    ) -> Result<(), Rejection> {
        let mut c = Cursor::new(input.body);
        let Some((prefix, chain)) = read_shape(&mut c) else {
            return Err(shape_failure(input));
        };
        if prefix != input.tag {
            return Err(Rejection::new(
                QuarantineReason::DeviceIdentityMismatch,
                format!("syslog_tag={} log_prefix={prefix}", input.tag),
            ));
        }
        if chain != "forward" {
            return Err(Rejection::new(
                QuarantineReason::UnsupportedFormat,
                format!("chain={chain}"),
            ));
        }
        parse_fields(&mut c, event).map_err(|failure| match failure {
            Failure::Reject(rejection) => rejection,
            Failure::MissingNat => Rejection::new(
                QuarantineReason::MissingNatTranslation,
                "nat_type=snat without NAT clause",
            ),
            Failure::Grammar => grammar_failure(input),
        })
    }
}

/// Reads `<prefix> <chain>: in:`.
fn read_shape<'a>(c: &mut Cursor<'a>) -> Option<(&'a str, &'a str)> {
    let prefix = c.take_token();
    if prefix.is_empty() || !c.eat(" ") {
        return None;
    }
    let chain = c.take_until(b':')?;
    if chain.is_empty() || chain.bytes().any(|b| b.is_ascii_whitespace()) || !c.eat(": in:") {
        return None;
    }
    Some((prefix, chain))
}

fn shape_failure(input: &BodyInput<'_>) -> Rejection {
    let expected = format!("{} forward: in:", input.tag);
    if !input.body.is_empty() && expected.starts_with(input.body) {
        return truncated(input);
    }
    Rejection::new(
        QuarantineReason::UnsupportedFormat,
        "body does not match the MikroTik firewall log shape",
    )
}

fn truncated(input: &BodyInput<'_>) -> Rejection {
    Rejection::new(
        QuarantineReason::TruncatedMessage,
        format!("ends_at_byte={}", input.raw_len),
    )
}

/// A complete line ends in `len N`; anything else stopped early.
fn grammar_failure(input: &BodyInput<'_>) -> Rejection {
    let without_digits = input.body.trim_end_matches(|ch: char| ch.is_ascii_digit());
    let has_digits = without_digits.len() < input.body.len();
    let complete = has_digits
        && without_digits.strip_suffix("len ").is_some_and(|before| {
            !before
                .chars()
                .next_back()
                .is_some_and(|ch| ch.is_alphanumeric() || ch == '_')
        });
    if complete {
        Rejection::new(
            QuarantineReason::MalformedSyntax,
            "body does not match grammar mikrotik-firewall-nat v0.2",
        )
    } else {
        truncated(input)
    }
}

fn parse_fields<'a>(c: &mut Cursor<'a>, event: &mut CanonicalEvent) -> Parsed<()> {
    let input_interface = read_interface(c, false)?;
    if !c.eat(" out:") {
        return Err(Failure::Grammar);
    }
    let output_interface = read_interface(c, true)?;
    if !c.eat(", ") {
        return Err(Failure::Grammar);
    }
    let options = read_options(c)?;
    let connection = options.connection.ok_or(Failure::Grammar)?;
    let (state, nat) = match connection.split_once(',') {
        Some((state, nat)) => (state, Some(nat)),
        None => (connection, None),
    };
    match nat {
        Some("snat") => {}
        Some(other) => {
            return Err(Rejection::new(
                QuarantineReason::UnsupportedFormat,
                format!("nat_type={other}"),
            )
            .into());
        }
        None => {
            return Err(
                Rejection::new(QuarantineReason::UnsupportedFormat, "nat_type=none").into(),
            );
        }
    }
    let connection_state = connection_state(state)?;
    let (protocol, protocol_number, transport) = read_protocol(c)?;
    reject_ipv6(c)?;
    let tuple = read_tuple(c, matches!(transport, Transport::Icmp { .. }))?;

    event.event_type = EventType::NatTranslation as i32;
    event.event_category = EventCategory::Network as i32;
    event.ip_family = IpFamily::Ipv4 as i32;
    event.protocol = protocol as i32;
    event.protocol_number = Some(protocol_number);
    event.source_ip = tuple.source_ip.to_owned();
    event.source_port = tuple.source_port;
    event.destination_ip = tuple.destination_ip.to_owned();
    event.destination_port = tuple.destination_port;
    event.nat_type = NatType::Snat as i32;
    event.private_ip = tuple.source_ip.to_owned();
    event.private_port = tuple.source_port;
    event.public_ip = tuple.public_ip.to_owned();
    event.public_port = tuple.public_port;
    event.translation_direction = TranslationDirection::Outbound as i32;
    event.connection_state = connection_state as i32;
    event.input_interface = input_interface.to_owned();
    event.output_interface = output_interface.to_owned();
    event.firewall_chain = "forward".to_owned();
    event.packet_mark = options.packet_mark.unwrap_or_default().to_owned();
    event.source_mac = options
        .source_mac
        .map(str::to_ascii_uppercase)
        .unwrap_or_default();
    event.packet_length = Some(tuple.packet_length);
    match transport {
        Transport::Tcp(Some(flags)) => event.tcp_flags = tcp_flags(flags)?,
        Transport::Icmp {
            icmp_type,
            icmp_code,
        } => {
            event.icmp_type = Some(icmp_type);
            event.icmp_code = Some(icmp_code);
        }
        Transport::Tcp(None) | Transport::Udp => {}
    }

    event.subscriber_ref_source = SubscriberRefSource::None as i32;
    if let Some(name) = input_interface.strip_prefix("pppoe-") {
        let trimmed = name.trim();
        if !trimmed.is_empty() {
            event.subscriber_ref = trimmed.to_owned();
            event.subscriber_ref_source = SubscriberRefSource::PppoeInterface as i32;
            if trimmed.len() != name.len() {
                event
                    .validation_flags
                    .push(ValidationFlag::SubscriberRefTrimmed as i32);
            }
        }
    }
    for (key, value) in options.extra {
        event.extensions.insert(
            format!("mikrotik.{}", key.replace('-', "_")),
            value.to_owned(),
        );
    }
    if let Some(priority) = tuple.priority
        && event
            .extensions
            .insert("mikrotik.prio".to_owned(), priority.to_owned())
            .is_some()
    {
        return Err(Failure::Grammar);
    }
    Ok(())
}

/// `<dynamic name>` keeps inner spaces. A plain `in:` name ends at whitespace. A plain `out:` name
/// ends at the comma and may contain single spaces, as real routers log (`uplink 2`).
fn read_interface<'a>(c: &mut Cursor<'a>, stop_at_comma: bool) -> Parsed<&'a str> {
    if c.eat("<") {
        let inner = c.take_until(b'>').ok_or(Failure::Grammar)?;
        c.eat(">");
        return Ok(inner);
    }
    let name = if stop_at_comma {
        c.take_while(|b| b != b',')
    } else {
        c.take_while(|b| !b.is_ascii_whitespace())
    };
    if name.is_empty() || (stop_at_comma && !valid_out_name(name)) {
        return Err(Failure::Grammar);
    }
    Ok(name)
}

/// A name with spaces must be plain words, so a missing comma cannot swallow the next field.
fn valid_out_name(name: &str) -> bool {
    !name.bytes().any(|b| b.is_ascii_whitespace())
        || name.split(' ').all(|word| {
            !word.is_empty()
                && word
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
        })
}

/// The optional `, prio A->B` clause between the NAT clause and `len`.
fn read_priority<'a>(c: &mut Cursor<'a>) -> Parsed<Option<&'a str>> {
    if !c.eat(", prio ") {
        return Ok(None);
    }
    let value = c.take_while(|b| b.is_ascii_digit() || b == b'-' || b == b'>');
    let small =
        |text: &str| (1..=3).contains(&text.len()) && text.bytes().all(|b| b.is_ascii_digit());
    match value.split_once("->") {
        Some((from, to)) if small(from) && small(to) => Ok(Some(value)),
        _ => Err(Failure::Grammar),
    }
}

/// Optional tokens before `proto`, in any order. Unknown `key:value` tokens are preserved.
fn read_options<'a>(c: &mut Cursor<'a>) -> Parsed<Options<'a>> {
    let mut options = Options::default();
    loop {
        if c.eat("proto ") {
            return Ok(options);
        }
        if c.eat("src-mac ") {
            let mac = c.take_until(b',').ok_or(Failure::Grammar)?;
            if options.source_mac.is_some() || !c.eat(", ") {
                return Err(Failure::Grammar);
            }
            options.source_mac = Some(mac);
            continue;
        }
        let token = c.take_until(b' ').ok_or(Failure::Grammar)?;
        c.eat(" ");
        let (key, value) = token.split_once(':').ok_or(Failure::Grammar)?;
        if key.is_empty() || value.is_empty() {
            return Err(Failure::Grammar);
        }
        let slot = match key {
            "packet-mark" => &mut options.packet_mark,
            "connection-state" => &mut options.connection,
            _ => {
                if options.extra.iter().any(|(k, _)| *k == key) {
                    return Err(Failure::Grammar);
                }
                if options.extra.len() >= MAX_EXTENSIONS {
                    return Err(
                        Rejection::new(QuarantineReason::FieldTooLong, "field=extensions").into(),
                    );
                }
                options.extra.push((key, value));
                continue;
            }
        };
        if slot.replace(value).is_some() {
            return Err(Failure::Grammar);
        }
    }
}

fn connection_state(state: &str) -> Parsed<ConnectionState> {
    Ok(match state {
        "new" => ConnectionState::New,
        "established" => ConnectionState::Established,
        "related" => ConnectionState::Related,
        "invalid" => ConnectionState::Invalid,
        "untracked" => ConnectionState::Untracked,
        other => {
            return Err(Rejection::new(
                QuarantineReason::InvalidField,
                format!("field=connection_state value={other}"),
            )
            .into());
        }
    })
}

fn read_protocol<'a>(c: &mut Cursor<'a>) -> Parsed<(Protocol, u32, Transport<'a>)> {
    let name = c.take_while(|b| b.is_ascii_uppercase() || b.is_ascii_digit());
    if name.is_empty() {
        return Err(Failure::Grammar);
    }
    let detail = if c.eat(" (") {
        let detail = c.take_until(b')').ok_or(Failure::Grammar)?;
        c.eat(")");
        Some(detail)
    } else {
        None
    };
    if !c.eat(", ") {
        return Err(Failure::Grammar);
    }
    match (name, detail) {
        ("TCP", detail) => Ok((Protocol::Tcp, 6, Transport::Tcp(detail))),
        ("UDP", None) => Ok((Protocol::Udp, 17, Transport::Udp)),
        ("ICMP", Some(detail)) => {
            let (icmp_type, icmp_code) = icmp_detail(detail).ok_or(Failure::Grammar)?;
            Ok((
                Protocol::Icmp,
                1,
                Transport::Icmp {
                    icmp_type,
                    icmp_code,
                },
            ))
        }
        ("UDP" | "ICMP", _) => Err(Failure::Grammar),
        (other, _) => Err(Rejection::new(
            QuarantineReason::InvalidField,
            format!("field=protocol value={other}"),
        )
        .into()),
    }
}

fn icmp_detail(detail: &str) -> Option<(u32, u32)> {
    let (t, code) = detail.split_once(", code ")?;
    let t = t.strip_prefix("type ")?;
    Some((digits_u32(t)?, digits_u32(code)?))
}

fn digits_u32(text: &str) -> Option<u32> {
    if text.is_empty() || !text.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    text.parse().ok()
}

fn tcp_flags(flags: &str) -> Parsed<Vec<i32>> {
    let mut out = Vec::with_capacity(4);
    for flag in flags.split(',') {
        let value = match flag {
            "SYN" => TcpFlag::Syn,
            "ACK" => TcpFlag::Ack,
            "FIN" => TcpFlag::Fin,
            "RST" => TcpFlag::Rst,
            "PSH" => TcpFlag::Psh,
            "URG" => TcpFlag::Urg,
            "ECE" => TcpFlag::Ece,
            "CWR" => TcpFlag::Cwr,
            other => {
                return Err(Rejection::new(
                    QuarantineReason::InvalidField,
                    format!("field=tcp_flags value={other}"),
                )
                .into());
            }
        };
        out.push(value as i32);
    }
    Ok(out)
}

fn reject_ipv6(c: &Cursor<'_>) -> Parsed<()> {
    let head = c.rest().split([',', ' ']).next().unwrap_or_default();
    if head.starts_with('[') || head.contains("::") {
        return Err(Rejection::new(QuarantineReason::UnsupportedFormat, "ip_family=ipv6").into());
    }
    Ok(())
}

fn read_address<'a>(c: &mut Cursor<'a>) -> Parsed<&'a str> {
    let address = c.take_while(|b| b.is_ascii_digit() || b == b'.');
    if address.is_empty() {
        return Err(Failure::Grammar);
    }
    Ok(address)
}

fn read_port<'a>(c: &mut Cursor<'a>, with_port: bool) -> Parsed<Option<&'a str>> {
    if !with_port {
        return Ok(None);
    }
    if !c.eat(":") {
        return Err(Failure::Grammar);
    }
    let port = c.take_while(|b| b.is_ascii_digit());
    if port.is_empty() {
        return Err(Failure::Grammar);
    }
    Ok(Some(port))
}

fn check_ip(field: &str, value: &str) -> Parsed<()> {
    if value.parse::<Ipv4Addr>().is_err() {
        return Err(Rejection::new(
            QuarantineReason::InvalidIpAddress,
            format!("field={field} value={value}"),
        )
        .into());
    }
    Ok(())
}

fn check_port(field: &str, value: Option<&str>) -> Parsed<Option<u32>> {
    let Some(value) = value else {
        return Ok(None);
    };
    match value.parse::<u32>() {
        Ok(port) if port <= MAX_PORT => Ok(Some(port)),
        _ => Err(Rejection::new(
            QuarantineReason::InvalidPort,
            format!("field={field} value={value}"),
        )
        .into()),
    }
}

/// `A:p->B:q, NAT (A:p->X:r)->B:q[, prio F->T], len N`, or the same without ports for ICMP.
fn read_tuple<'a>(c: &mut Cursor<'a>, icmp: bool) -> Parsed<Tuple<'a>> {
    let with_port = !icmp;
    let source_ip = read_address(c)?;
    let source_port = read_port(c, with_port)?;
    if !c.eat("->") {
        return Err(Failure::Grammar);
    }
    let destination_ip = read_address(c)?;
    let destination_port = read_port(c, with_port)?;
    if c.rest().starts_with(", len ") {
        return Err(Failure::MissingNat);
    }
    if !c.eat(", NAT (") {
        return Err(Failure::Grammar);
    }
    let nat_source_ip = read_address(c)?;
    let nat_source_port = read_port(c, with_port)?;
    if !c.eat("->") {
        return Err(Failure::Grammar);
    }
    let public_ip = read_address(c)?;
    let public_port = read_port(c, with_port)?;
    if !c.eat(")->") {
        return Err(Failure::Grammar);
    }
    let nat_destination_ip = read_address(c)?;
    let nat_destination_port = read_port(c, with_port)?;
    let priority = read_priority(c)?;
    if !c.eat(", len ") {
        return Err(Failure::Grammar);
    }
    let length = c.take_while(|b| b.is_ascii_digit());
    if length.is_empty() || !c.is_empty() {
        return Err(Failure::Grammar);
    }

    check_ip("source_ip", source_ip)?;
    check_ip("destination_ip", destination_ip)?;
    check_ip("nat.source_ip", nat_source_ip)?;
    check_ip("public_ip", public_ip)?;
    check_ip("nat.destination_ip", nat_destination_ip)?;
    let source = check_port("source_port", source_port)?;
    let destination = check_port("destination_port", destination_port)?;
    let nat_source = check_port("nat.source_port", nat_source_port)?;
    let public = check_port("public_port", public_port)?;
    let nat_destination = check_port("nat.destination_port", nat_destination_port)?;
    if nat_source_ip != source_ip
        || nat_destination_ip != destination_ip
        || nat_source != source
        || nat_destination != destination
    {
        return Err(Rejection::new(
            QuarantineReason::MalformedSyntax,
            "NAT clause does not match packet tuple",
        )
        .into());
    }
    let packet_length = length.parse::<u32>().map_err(|_| {
        Rejection::new(
            QuarantineReason::InvalidField,
            format!("field=packet_length value={length}"),
        )
    })?;
    Ok(Tuple {
        source_ip,
        source_port: source,
        destination_ip,
        destination_port: destination,
        public_ip,
        public_port: public,
        priority,
        packet_length,
    })
}
