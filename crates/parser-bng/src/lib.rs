//! Parser for BNG NAT session log lines (`bng-nat-session`), ADR 0033.
//!
//! A line is RFC 5424 with the APP-NAME `NAT`, the MSGID `SADD` (session added) or `SDEL` (session
//! deleted), one structured-data element `[nsess KEY="value" ...]` and the message
//! `time='YYYY-MM-DD HH:MM:SS'`, optionally followed by a full stop. By field names:
//!
//! `TRIG PROTO SSUBIX IATYP USERNAME ISADDR IDADDR ISPORT IDPORT XATYP XSADDR XDADDR XSPORT XDPORT`
//!
//! The format comes from one real sample (counts only, never copied). Shapes not seen there are
//! quarantined with a reason, never guessed: IPv6 (D-41), protocols other than TCP, UDP and ICMP,
//! other structured-data elements.
//!
//! Each SADD and SDEL is its own record. They are paired at search time, not here, so this parser
//! keeps no state between lines.

#![deny(unsafe_code, clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::borrow::Cow;
use std::net::Ipv4Addr;

use common::canonical::v1::{
    CanonicalEvent, EventCategory, EventType, IpFamily, NatEventAction, NatType, ParseStatus,
    Protocol, QuarantineReason, SubscriberRefSource, TranslationDirection, ValidationFlag,
};
use common::validation::{MAX_PORT, MAX_TEXT_BYTES};
use parser_core::time::local_to_utc;
use parser_core::{BodyInput, Parser, Rejection};
use pbjson_types::Timestamp;

/// Parser id used by the device inventory.
pub const PARSER_ID: &str = "bng-nat-session";
/// Version of this adapter.
pub const PARSER_VERSION: &str = "0.1.0";
/// The APP-NAME of every NAT line.
pub const APP_NAME: &str = "NAT";
/// The structured-data element of a session record.
pub const SD_ID: &str = "nsess";
/// The only address type parsed so far (D-41: IPv6 is not seen yet).
pub const IPV4: &str = "IPv4";
/// How far the `time` field may be from the header time (owner, 9 Dec 2026): an SDEL's end in
/// either direction, an SADD's start only after it. A wrong device zone shifts by whole hours.
pub const TIME_CROSS_CHECK_SECONDS: i64 = 300;
/// The longest USERNAME stored (the schema's text limit).
pub const MAX_USERNAME_BYTES: usize = MAX_TEXT_BYTES;

/// The structured-data fields of a session record, in the order the device writes them.
pub const FIELDS: [&str; 14] = [
    "TRIG", "PROTO", "SSUBIX", "IATYP", "USERNAME", "ISADDR", "IDADDR", "ISPORT", "IDPORT",
    "XATYP", "XSADDR", "XDADDR", "XSPORT", "XDPORT",
];

const TRIG: usize = 0;
const PROTO: usize = 1;
const SSUBIX: usize = 2;
const IATYP: usize = 3;
const USERNAME: usize = 4;
const ISADDR: usize = 5;
const IDADDR: usize = 6;
const ISPORT: usize = 7;
const IDPORT: usize = 8;
const XATYP: usize = 9;
const XSADDR: usize = 10;
const XDADDR: usize = 11;
const XSPORT: usize = 12;
const XDPORT: usize = 13;

/// The BNG NAT session adapter.
#[derive(Debug, Clone, Copy, Default)]
pub struct BngParser;

fn reject(reason: QuarantineReason, detail: impl Into<String>) -> Rejection {
    Rejection::new(reason, detail)
}

/// Field values never appear in a rejection detail: only field names and counts (ADR 0033).
fn field(reason: QuarantineReason, index: usize) -> Rejection {
    let name = FIELDS.get(index).copied().unwrap_or("unknown");
    reject(reason, format!("field={name}"))
}

/// The parameters of one `[nsess ...]` element.
struct Params<'a> {
    values: [Option<Cow<'a, str>>; FIELDS.len()],
    unknown: usize,
}

impl Params<'_> {
    fn get(&self, index: usize) -> Result<&str, Rejection> {
        self.values
            .get(index)
            .and_then(Option::as_deref)
            .ok_or_else(|| field(QuarantineReason::MalformedSyntax, index))
    }
}

/// Reads `[nsess KEY="value" ...]`. RFC 5424 escapes (`\"`, `\\`, `\]`) are undone.
fn read_params(sd: &str) -> Result<Params<'_>, Rejection> {
    let malformed = || reject(QuarantineReason::MalformedSyntax, "structured data");
    let rest = sd.strip_prefix('[').ok_or_else(malformed)?;
    let id_end = rest.find([' ', ']']).ok_or_else(malformed)?;
    if rest.get(..id_end) != Some(SD_ID) {
        return Err(reject(
            QuarantineReason::UnsupportedFormat,
            "structured data is not an nsess element",
        ));
    }
    let mut params = Params {
        values: Default::default(),
        unknown: 0,
    };
    let bytes = rest.as_bytes();
    let mut i = id_end;
    loop {
        match bytes.get(i) {
            Some(b']') => break,
            Some(b' ') => i += 1,
            _ => return Err(malformed()),
        }
        let name_start = i;
        while bytes
            .get(i)
            .is_some_and(|b| !matches!(b, b'=' | b' ' | b']' | b'"'))
        {
            i += 1;
        }
        let name = rest.get(name_start..i).ok_or_else(malformed)?;
        if name.is_empty() || name.len() > 32 || bytes.get(i) != Some(&b'=') {
            return Err(malformed());
        }
        i += 1;
        if bytes.get(i) != Some(&b'"') {
            return Err(malformed());
        }
        i += 1;
        let value_start = i;
        let mut escaped = false;
        loop {
            match bytes.get(i) {
                None => return Err(malformed()),
                Some(b'\\') => {
                    escaped = true;
                    i += 2;
                }
                Some(b'"') => break,
                Some(_) => i += 1,
            }
        }
        let raw = rest.get(value_start..i).ok_or_else(malformed)?;
        i += 1;
        let value = if escaped {
            Cow::Owned(unescape(raw))
        } else {
            Cow::Borrowed(raw)
        };
        match FIELDS.iter().position(|f| *f == name) {
            Some(index) => {
                let slot = params.values.get_mut(index).ok_or_else(malformed)?;
                if slot.is_some() {
                    return Err(reject(
                        QuarantineReason::MalformedSyntax,
                        format!("duplicate field={name}"),
                    ));
                }
                *slot = Some(value);
            }
            None => params.unknown += 1,
        }
    }
    // Exactly one element: anything after its closing bracket is another element.
    if rest.len() != i + 1 {
        return Err(reject(
            QuarantineReason::UnsupportedFormat,
            "more than one structured-data element",
        ));
    }
    if let Some(missing) = params.values.iter().position(Option::is_none) {
        return Err(reject(
            QuarantineReason::MalformedSyntax,
            format!(
                "missing field={}",
                FIELDS.get(missing).copied().unwrap_or("?")
            ),
        ));
    }
    Ok(params)
}

/// RFC 5424 section 6.3.3: `\"`, `\\` and `\]` stand for the character; any other backslash is
/// kept as written.
fn unescape(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    let mut chars = raw.chars();
    while let Some(c) = chars.next() {
        if c != '\\' {
            out.push(c);
            continue;
        }
        match chars.next() {
            Some(next @ ('"' | '\\' | ']')) => out.push(next),
            Some(next) => {
                out.push('\\');
                out.push(next);
            }
            None => out.push('\\'),
        }
    }
    out
}

/// The local time text from `time='YYYY-MM-DD HH:MM:SS'`, with an optional full stop after it.
fn read_time(body: &str) -> Result<&str, Rejection> {
    const OPEN: &str = "time='";
    let cut = || reject(QuarantineReason::TruncatedMessage, "time field cut short");
    let Some(rest) = body.strip_prefix(OPEN) else {
        return Err(if OPEN.starts_with(body) {
            cut()
        } else {
            reject(QuarantineReason::MalformedSyntax, "no time field")
        });
    };
    let close = rest.find('\'').ok_or_else(cut)?;
    let (value, after) = (
        rest.get(..close).unwrap_or(""),
        rest.get(close + 1..).unwrap_or(""),
    );
    if !(after.is_empty() || after == ".") {
        return Err(reject(
            QuarantineReason::MalformedSyntax,
            "text after the time field",
        ));
    }
    Ok(value)
}

/// A local date (year, month, day) and clock time (hour, minute, second).
type Civil = ((i32, u32, u32), (u32, u32, u32));

/// Splits `YYYY-MM-DD HH:MM:SS` strictly.
fn civil(text: &str) -> Option<Civil> {
    let b = text.as_bytes();
    if b.len() != 19
        || b.get(4) != Some(&b'-')
        || b.get(7) != Some(&b'-')
        || b.get(10) != Some(&b' ')
        || b.get(13) != Some(&b':')
        || b.get(16) != Some(&b':')
    {
        return None;
    }
    let number = |from: usize, to: usize| -> Option<u32> {
        let part = text.get(from..to)?;
        part.bytes()
            .all(|c| c.is_ascii_digit())
            .then(|| part.parse().ok())
            .flatten()
    };
    let year = i32::try_from(number(0, 4)?).ok()?;
    Some((
        (year, number(5, 7)?, number(8, 10)?),
        (number(11, 13)?, number(14, 16)?, number(17, 19)?),
    ))
}

/// A dotted-quad IPv4 address in canonical form (no leading zeros).
fn ipv4(params: &Params<'_>, index: usize) -> Result<String, Rejection> {
    let text = params.get(index)?;
    match text.parse::<Ipv4Addr>() {
        Ok(address) if address.to_string() == text => Ok(text.to_owned()),
        _ => Err(field(QuarantineReason::InvalidIpAddress, index)),
    }
}

/// A port: decimal, no leading zeros, 0 to 65535.
fn port(params: &Params<'_>, index: usize) -> Result<u32, Rejection> {
    let text = params.get(index)?;
    let valid = !text.is_empty()
        && text.len() <= 5
        && text.bytes().all(|b| b.is_ascii_digit())
        && (text == "0" || !text.starts_with('0'));
    valid
        .then(|| text.parse::<u32>().ok())
        .flatten()
        .filter(|p| *p <= MAX_PORT)
        .ok_or_else(|| field(QuarantineReason::InvalidPort, index))
}

fn seconds(t: &Timestamp) -> i64 {
    t.seconds
}

impl Parser for BngParser {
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
        if input.tag != APP_NAME {
            return Err(reject(
                QuarantineReason::UnsupportedFormat,
                "app_name is not NAT",
            ));
        }
        let action = match input.msgid {
            Some("SADD") => NatEventAction::Create,
            Some("SDEL") => NatEventAction::Delete,
            _ => {
                return Err(reject(
                    QuarantineReason::UnsupportedFormat,
                    "msgid is not SADD or SDEL",
                ));
            }
        };
        let sd = input
            .structured_data
            .ok_or_else(|| reject(QuarantineReason::MalformedSyntax, "no structured data"))?;
        let params = read_params(sd)?;

        // Address types first: an IPv6 session is flagged before its addresses are read (D-41).
        for index in [IATYP, XATYP] {
            if params.get(index)? != IPV4 {
                return Err(reject(
                    QuarantineReason::UnsupportedFormat,
                    format!("field={} address type is not IPv4", FIELDS[index]),
                ));
            }
        }
        let proto = params.get(PROTO)?;
        let number: u32 =
            (!proto.is_empty() && proto.len() <= 3 && proto.bytes().all(|b| b.is_ascii_digit()))
                .then(|| proto.parse().ok())
                .flatten()
                .filter(|n| *n <= 255)
                .ok_or_else(|| field(QuarantineReason::InvalidField, PROTO))?;
        let protocol = match number {
            6 => Protocol::Tcp,
            17 => Protocol::Udp,
            1 => Protocol::Icmp,
            _ => {
                return Err(reject(
                    QuarantineReason::UnsupportedFormat,
                    "field=PROTO protocol is not TCP, UDP or ICMP",
                ));
            }
        };
        let trig = params.get(TRIG)?;
        if trig.is_empty()
            || trig.len() > 16
            || !trig
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
        {
            return Err(field(QuarantineReason::InvalidField, TRIG));
        }
        let ssubix = params.get(SSUBIX)?;
        if ssubix.is_empty() || ssubix.len() > 10 || !ssubix.bytes().all(|b| b.is_ascii_digit()) {
            return Err(field(QuarantineReason::InvalidField, SSUBIX));
        }
        let username = params.get(USERNAME)?;
        if username.chars().any(char::is_control) {
            return Err(field(QuarantineReason::InvalidField, USERNAME));
        }
        let trimmed = username.trim();
        if trimmed.len() > MAX_USERNAME_BYTES {
            return Err(field(QuarantineReason::FieldTooLong, USERNAME));
        }
        let inside = ipv4(&params, ISADDR)?;
        let destination = ipv4(&params, IDADDR)?;
        let public = ipv4(&params, XSADDR)?;
        let translated_destination = ipv4(&params, XDADDR)?;
        let (inside_port, destination_port) = (port(&params, ISPORT)?, port(&params, IDPORT)?);
        let (public_port, translated_port) = (port(&params, XSPORT)?, port(&params, XDPORT)?);

        // Session start (SADD) or end (SDEL), in the device's zone, checked against the header.
        let text = read_time(input.body)?;
        let (date, clock) =
            civil(text).ok_or_else(|| reject(QuarantineReason::InvalidTimestamp, "field=time"))?;
        let zone = input.timezone.ok_or_else(|| {
            reject(
                QuarantineReason::AmbiguousTimestamp,
                "field=time device timezone not configured",
            )
        })?;
        let time = local_to_utc(text, zone, date, clock)?;
        let header = event
            .event_time_utc
            .as_ref()
            .map(seconds)
            .ok_or_else(|| reject(QuarantineReason::InvalidTimestamp, "no header time"))?;
        let difference = seconds(&time) - header;
        let out_of_range = match action {
            NatEventAction::Delete => difference.abs() > TIME_CROSS_CHECK_SECONDS,
            _ => difference > TIME_CROSS_CHECK_SECONDS,
        };
        if out_of_range {
            return Err(reject(
                QuarantineReason::InvalidTimestamp,
                format!("field=time differs from the header time by {difference} s"),
            ));
        }

        event.event_type = EventType::NatSession as i32;
        event.event_category = EventCategory::Network as i32;
        event.vendor_event_code = input.msgid.unwrap_or_default().to_owned();
        event.ip_family = IpFamily::Ipv4 as i32;
        event.protocol = protocol as i32;
        event.protocol_number = Some(number);
        event.nat_type = NatType::Snat as i32;
        event.translation_direction = TranslationDirection::Outbound as i32;
        event.source_ip.clone_from(&inside);
        event.private_ip = inside;
        event.destination_ip.clone_from(&destination);
        event.public_ip = public;
        event.nat_event_action = action as i32;
        if action == NatEventAction::Create {
            event.session_start_utc = Some(time);
        } else {
            event.session_end_utc = Some(time);
        }

        let extensions = &mut event.extensions;
        extensions.insert("bng.trig".to_owned(), trig.to_owned());
        extensions.insert("bng.ssubix".to_owned(), ssubix.to_owned());
        extensions.insert(
            "bng.time_zone".to_owned(),
            zone.iana_name().unwrap_or("fixed offset").to_owned(),
        );
        if translated_destination != destination {
            extensions.insert("bng.xdaddr".to_owned(), translated_destination);
        }
        if protocol == Protocol::Icmp {
            // Schema v1 has no ports for ICMP. The BNG writes the ICMP query id in the inside and
            // outside source ports; they are kept here, so an ICMP session is found by public IP,
            // protocol and time, not by port.
            extensions.insert("bng.icmp_inside_id".to_owned(), inside_port.to_string());
            extensions.insert("bng.icmp_outside_id".to_owned(), public_port.to_string());
        } else {
            event.source_port = Some(inside_port);
            event.private_port = Some(inside_port);
            event.destination_port = Some(destination_port);
            event.public_port = Some(public_port);
            if translated_port != destination_port {
                extensions.insert("bng.xdport".to_owned(), translated_port.to_string());
            }
        }

        // USERNAME is personal data: stored, never put in a detail, a log or a metric (ADR 0033).
        if trimmed.is_empty() {
            event.subscriber_ref_source = SubscriberRefSource::None as i32;
        } else {
            trimmed.clone_into(&mut event.subscriber_ref);
            event.subscriber_ref_source = SubscriberRefSource::BngUsername as i32;
            if trimmed.len() != username.len() {
                event
                    .validation_flags
                    .push(ValidationFlag::SubscriberRefTrimmed as i32);
            }
        }
        if params.unknown > 0 {
            event.warnings.push(format!(
                "bng: {} unknown structured-data field(s) ignored",
                params.unknown
            ));
            event.parse_status = ParseStatus::OkWithWarnings as i32;
        }
        Ok(())
    }
}
