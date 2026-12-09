//! Parser trait, registry and the shared record pipeline.
//!
//! [`process_record`] turns one raw record into exactly one [`ParseOutcome`]: a validated
//! `CanonicalEvent` or a `QuarantineRecord` that keeps the original bytes. It handles everything
//! common to all vendors (limits, encoding, syslog header, device lookup, time, collapsed repeats,
//! final validation). A vendor adapter only parses the message body.
//!
//! This crate is pure: no I/O, no global state, and no panics on input data.

#![deny(unsafe_code, clippy::unwrap_used, clippy::expect_used, clippy::panic)]

pub mod admission;
pub mod cursor;
pub mod envelope;
pub mod time;

use std::collections::HashMap;
use std::fmt;

use common::SCHEMA_VERSION;
use common::canonical::v1::{
    CanonicalEvent, IngestRef, ParseStatus, QuarantineReason, QuarantineRecord, ValidationFlag,
    Vendor,
};
use common::validation::{
    MAX_REASON_DETAIL_BYTES, ValidationLimits, is_canonical_ip, is_valid_timestamp, validate_event,
};
use jiff::tz::TimeZone;
use pbjson_types::Timestamp;

use crate::admission::{AdmissionLimits, AdmissionPolicy};
use crate::cursor::Cursor;
use crate::envelope::parse_header;
use crate::time::resolve_event_time;

/// Size and time limits from the platform configuration (`ingest` section).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ParserLimits {
    /// `ingest.max_message_bytes`.
    pub max_message_bytes: usize,
    /// `ingest.quarantine_payload_limit_bytes`.
    pub quarantine_payload_limit_bytes: usize,
    /// `ingest.allowed_lateness_seconds`.
    pub allowed_lateness_seconds: i64,
}

impl Default for ParserLimits {
    fn default() -> Self {
        Self {
            max_message_bytes: 8192,
            quarantine_payload_limit_bytes: 8192,
            allowed_lateness_seconds: 300,
        }
    }
}

/// Where and when a record was received.
#[derive(Debug, Clone, Copy)]
pub struct IngestContext<'a> {
    /// Stream identity (ADR 0008).
    pub stream: &'a str,
    /// Offset within the stream.
    pub position: u64,
    /// Receive time from the trusted envelope.
    pub receive_time_utc: Timestamp,
    /// Sender address from the trusted envelope.
    pub source_address: &'a str,
    /// Collector that received the record.
    pub collector_id: &'a str,
}

/// A device from the inventory.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeviceContext {
    /// Owning tenant.
    pub tenant_id: String,
    /// Device id.
    pub device_id: String,
    /// Trusted hostname.
    pub hostname: String,
    /// Vendor.
    pub vendor: Vendor,
    /// Model, if known.
    pub model: String,
    /// Assigned parser id (empty for a disabled placeholder).
    pub parser_id: String,
    /// Assigned parser version (empty for a disabled placeholder).
    pub parser_version: String,
    /// Zone for timestamps without an offset. `None` means such records are quarantined.
    pub timezone: Option<TimeZone>,
    /// Allowed clock skew, in seconds.
    pub clock_skew_tolerance_seconds: i64,
    /// NAT pools and subscriber ranges for the L5 checks.
    pub admission: AdmissionPolicy,
}

/// What the inventory knows about a sender address.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SourceInfo<'a> {
    /// Tenant that owns this source.
    pub tenant_id: &'a str,
    /// Vendor expected from this source.
    pub vendor: Vendor,
}

/// Result of matching a source address and reported router name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeviceLookup<'a> {
    /// An enabled device matched.
    Found(&'a DeviceContext),
    /// The device is disabled.
    Disabled(&'a DeviceContext),
    /// The source is known, but the name matches no device behind it.
    Mismatch,
    /// The reported name is not in the inventory. Used for archive input, which has no sender.
    Unknown,
}

/// Which header field carries a device's reported name (ADR 0010, ADR 0033).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum NameField {
    /// The tag (RFC 3164) or APP-NAME (RFC 5424). MikroTik reports its router name here (D-11).
    #[default]
    Tag,
    /// The header hostname. A BNG writes the APP-NAME `NAT` on every device, so it is identified
    /// by its hostname instead (owner, 9 Dec 2026). The source address is still checked first.
    Hostname,
}

/// The names a record reports in its header. Untrusted claims, checked against the inventory.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReportedNames<'a> {
    /// Tag or APP-NAME.
    pub tag: &'a str,
    /// Header hostname.
    pub hostname: &'a str,
}

impl<'a> ReportedNames<'a> {
    /// Names from a parsed header.
    #[must_use]
    pub fn from_header(header: &envelope::SyslogHeader<'a>) -> Self {
        Self {
            tag: header.tag,
            hostname: header.hostname,
        }
    }

    /// Only a tag, as in a record whose hostname is not known.
    #[must_use]
    pub fn tag_only(tag: &'a str) -> Self {
        Self { tag, hostname: "" }
    }

    /// The name in the given field.
    #[must_use]
    pub fn get(&self, field: NameField) -> &'a str {
        match field {
            NameField::Tag => self.tag,
            NameField::Hostname => self.hostname,
        }
    }
}

/// Device inventory, as seen by the pipeline.
pub trait DeviceDirectory: Send + Sync {
    /// Looks up a sender address. `None` means it is not in the inventory.
    fn source(&self, source_address: &str) -> Option<SourceInfo<'_>>;
    /// Matches a known source and the names its record reported. Each device is matched on its own
    /// name field ([`NameField`]).
    fn device(&self, source_address: &str, names: ReportedNames<'_>) -> DeviceLookup<'_>;
    /// The only device behind this source, if there is exactly one. It lets a line in a format
    /// we cannot read yet still be attributed to its device.
    fn sole_device(&self, _source_address: &str) -> Option<DeviceLookup<'_>> {
        None
    }
}

/// Why a record was not accepted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Rejection {
    /// Quarantine reason.
    pub reason: QuarantineReason,
    /// Machine-readable detail.
    pub detail: String,
}

impl Rejection {
    /// Creates a rejection.
    pub fn new(reason: QuarantineReason, detail: impl Into<String>) -> Self {
        Self {
            reason,
            detail: detail.into(),
        }
    }
}

/// The message body handed to a vendor adapter.
#[derive(Debug, Clone, Copy)]
pub struct BodyInput<'a> {
    /// Message after the syslog header, with any collector repeat wrapper removed.
    pub body: &'a str,
    /// Router name reported in the header.
    pub tag: &'a str,
    /// RFC 5424 MSGID, if any.
    pub msgid: Option<&'a str>,
    /// RFC 5424 structured data exactly as written, if any.
    pub structured_data: Option<&'a str>,
    /// The device's configured time zone, for times written in the body without an offset.
    pub timezone: Option<&'a TimeZone>,
    /// Length in bytes of the complete raw record.
    pub raw_len: usize,
}

/// A vendor/format adapter.
pub trait Parser: Send + Sync {
    /// Stable id used by the device inventory.
    fn parser_id(&self) -> &'static str;
    /// Semantic version of this adapter.
    fn parser_version(&self) -> &'static str;
    /// Fills the vendor-specific fields of `event` from the body.
    ///
    /// # Errors
    /// Returns the reason the body cannot be accepted.
    fn parse_body(
        &self,
        input: &BodyInput<'_>,
        event: &mut CanonicalEvent,
    ) -> Result<(), Rejection>;
}

/// Returned when two parsers use the same id.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DuplicateParser(pub &'static str);

impl fmt::Display for DuplicateParser {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "parser id {} is already registered", self.0)
    }
}

impl std::error::Error for DuplicateParser {}

/// Parsers keyed by `parser_id`. The inventory chooses the parser; content is never used to guess.
#[derive(Default)]
pub struct ParserRegistry {
    parsers: HashMap<&'static str, Box<dyn Parser>>,
}

impl ParserRegistry {
    /// Creates an empty registry.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds a parser.
    ///
    /// # Errors
    /// Fails if a parser with the same id is already registered.
    pub fn register(&mut self, parser: Box<dyn Parser>) -> Result<(), DuplicateParser> {
        let id = parser.parser_id();
        if self.parsers.contains_key(id) {
            return Err(DuplicateParser(id));
        }
        self.parsers.insert(id, parser);
        Ok(())
    }

    /// Finds a parser by id.
    #[must_use]
    pub fn get(&self, parser_id: &str) -> Option<&dyn Parser> {
        self.parsers.get(parser_id).map(AsRef::as_ref)
    }
}

/// The result of processing one record. Every record yields exactly one outcome.
#[derive(Debug, Clone, PartialEq)]
pub enum ParseOutcome {
    /// A validated canonical event.
    Event(Box<CanonicalEvent>),
    /// A quarantined record with its reason and original bytes.
    Quarantine(Box<QuarantineRecord>),
}

/// Identity available when a record is quarantined.
#[derive(Clone, Copy)]
struct Owner<'a> {
    tenant_id: &'a str,
    vendor: Vendor,
    device: Option<&'a DeviceContext>,
}

fn quarantine(
    raw: &[u8],
    ingest: &IngestContext<'_>,
    limits: &ParserLimits,
    owner: Owner<'_>,
    rejection: Rejection,
) -> ParseOutcome {
    quarantine_with_length(raw, raw.len() as u64, ingest, limits, owner, rejection)
}

/// `raw` may be only the start of a longer record whose full size is `raw_length`.
fn quarantine_with_length(
    raw: &[u8],
    raw_length: u64,
    ingest: &IngestContext<'_>,
    limits: &ParserLimits,
    owner: Owner<'_>,
    rejection: Rejection,
) -> ParseOutcome {
    let kept = raw
        .get(..limits.quarantine_payload_limit_bytes)
        .unwrap_or(raw);
    let truncated = (kept.len() as u64) < raw_length;
    let mut detail = rejection.detail;
    detail.truncate(detail.floor_char_boundary(MAX_REASON_DETAIL_BYTES));
    let (device_id, parser_id, parser_version) = owner.device.map_or_else(
        || (String::new(), String::new(), String::new()),
        |d| {
            (
                d.device_id.clone(),
                d.parser_id.clone(),
                d.parser_version.clone(),
            )
        },
    );
    let envelope_ok = rejection.reason != QuarantineReason::InvalidEnvelope;
    ParseOutcome::Quarantine(Box::new(QuarantineRecord {
        quarantine_id: format!("{}@{}", ingest.stream, ingest.position),
        tenant_id: owner.tenant_id.to_owned(),
        schema_version: SCHEMA_VERSION,
        receive_time_utc: (envelope_ok || is_valid_timestamp(&ingest.receive_time_utc))
            .then_some(ingest.receive_time_utc),
        device_id,
        source_address: if envelope_ok || is_canonical_ip(ingest.source_address) {
            ingest.source_address.to_owned()
        } else {
            String::new()
        },
        collector_id: ingest.collector_id.to_owned(),
        vendor: owner.vendor as i32,
        parser_id,
        parser_version,
        reason: rejection.reason as i32,
        reason_detail: detail,
        raw_payload: kept.to_vec(),
        raw_payload_truncated: truncated,
        raw_length,
        raw_archive_ref: if truncated {
            format!("{}@{}+{}", ingest.stream, ingest.position, raw_length)
        } else {
            String::new()
        },
        ingest_ref: Some(IngestRef {
            stream: ingest.stream.to_owned(),
            position: ingest.position,
        }),
        // Set by the ingest worker from the envelope (ADR 0023).
        ingest_id: String::new(),
    }))
}

/// Quarantines a record whose transport envelope is unusable. `raw` holds the original line when
/// the envelope could still be decoded, otherwise the record's bytes. Nothing about the sender is
/// trusted, so the record has no tenant or device.
#[must_use]
pub fn quarantine_invalid_envelope(
    raw: &[u8],
    raw_length: u64,
    ingest: &IngestContext<'_>,
    limits: &ParserLimits,
    detail: &str,
) -> ParseOutcome {
    let owner = Owner {
        tenant_id: "",
        vendor: Vendor::Unspecified,
        device: None,
    };
    let rejection = Rejection::new(QuarantineReason::InvalidEnvelope, detail);
    quarantine_with_length(raw, raw_length, ingest, limits, owner, rejection)
}

/// Quarantines a record too large to hold in memory. `prefix` is its start and `total_len` its
/// full size. A reader uses this so that one huge line cannot exhaust memory.
#[must_use]
pub fn process_oversized(
    prefix: &[u8],
    total_len: u64,
    ingest: &IngestContext<'_>,
    directory: &dyn DeviceDirectory,
    limits: &ParserLimits,
) -> ParseOutcome {
    let unresolved = Owner {
        tenant_id: "",
        vendor: Vendor::Unspecified,
        device: None,
    };
    if !is_canonical_ip(ingest.source_address) || !is_valid_timestamp(&ingest.receive_time_utc) {
        let rejection = Rejection::new(
            QuarantineReason::InvalidEnvelope,
            "source address or receive time is missing or invalid",
        );
        return quarantine_with_length(prefix, total_len, ingest, limits, unresolved, rejection);
    }
    let Some(source) = directory.source(ingest.source_address) else {
        let rejection = Rejection::new(
            QuarantineReason::UnknownDevice,
            format!("source={}", ingest.source_address),
        );
        return quarantine_with_length(prefix, total_len, ingest, limits, unresolved, rejection);
    };
    let owner = Owner {
        tenant_id: source.tenant_id,
        vendor: source.vendor,
        device: None,
    };
    let detail = format!("length={total_len} limit={}", limits.max_message_bytes);
    quarantine_with_length(
        prefix,
        total_len,
        ingest,
        limits,
        owner,
        Rejection::new(QuarantineReason::MessageTooLarge, detail),
    )
}

/// Removes a collector `message repeated N times: [ ... ]` wrapper. Returns (count, inner body).
fn unwrap_repeat(body: &str, raw_len: usize) -> Result<(u32, &str), Rejection> {
    let Some(rest) = body.strip_prefix("message repeated ") else {
        return Ok((1, body));
    };
    let mut c = Cursor::new(rest);
    let digits = c.take_while(|b| b.is_ascii_digit());
    if digits.is_empty() || !c.eat(" times: [") {
        return Err(Rejection::new(
            QuarantineReason::MalformedSyntax,
            "malformed repeat wrapper",
        ));
    }
    c.eat(" ");
    let Some(inner) = c.rest().strip_suffix(']') else {
        return Err(Rejection::new(
            QuarantineReason::TruncatedMessage,
            format!("ends_at_byte={raw_len}"),
        ));
    };
    match digits.parse::<u32>() {
        Ok(0) => Err(Rejection::new(
            QuarantineReason::MalformedSyntax,
            "repeat_count=0",
        )),
        Ok(count) => Ok((count, inner)),
        Err(_) => Err(Rejection::new(
            QuarantineReason::InvalidField,
            "field=repeat_count",
        )),
    }
}

fn nanos(t: &Timestamp) -> i128 {
    i128::from(t.seconds) * 1_000_000_000 + i128::from(t.nanos)
}

/// Processes one raw record (without its line terminator) into exactly one outcome.
#[must_use]
pub fn process_record(
    raw: &[u8],
    ingest: &IngestContext<'_>,
    directory: &dyn DeviceDirectory,
    registry: &ParserRegistry,
    limits: &ParserLimits,
) -> ParseOutcome {
    match process_inner(raw, ingest, directory, registry, limits) {
        Ok((event, _)) => ParseOutcome::Event(event),
        Err(quarantined) => quarantined,
    }
}

/// [`process_record`], also returning the device an accepted event was matched to.
fn process_inner<'d>(
    raw: &[u8],
    ingest: &IngestContext<'_>,
    directory: &'d dyn DeviceDirectory,
    registry: &ParserRegistry,
    limits: &ParserLimits,
) -> Result<(Box<CanonicalEvent>, &'d DeviceContext), ParseOutcome> {
    let unresolved = Owner {
        tenant_id: "",
        vendor: Vendor::Unspecified,
        device: None,
    };
    if !is_canonical_ip(ingest.source_address) || !is_valid_timestamp(&ingest.receive_time_utc) {
        let rejection = Rejection::new(
            QuarantineReason::InvalidEnvelope,
            "source address or receive time is missing or invalid",
        );
        return Err(quarantine(raw, ingest, limits, unresolved, rejection));
    }
    let Some(source) = directory.source(ingest.source_address) else {
        let rejection = Rejection::new(
            QuarantineReason::UnknownDevice,
            format!("source={}", ingest.source_address),
        );
        return Err(quarantine(raw, ingest, limits, unresolved, rejection));
    };
    let known = Owner {
        tenant_id: source.tenant_id,
        vendor: source.vendor,
        device: None,
    };
    let reject = |owner: Owner<'_>, rejection: Rejection| {
        Err(quarantine(raw, ingest, limits, owner, rejection))
    };

    if raw.is_empty() {
        return reject(
            known,
            Rejection::new(QuarantineReason::EmptyMessage, "length=0"),
        );
    }
    if raw.len() > limits.max_message_bytes {
        let detail = format!("length={} limit={}", raw.len(), limits.max_message_bytes);
        return reject(
            known,
            Rejection::new(QuarantineReason::MessageTooLarge, detail),
        );
    }
    let text = match std::str::from_utf8(raw) {
        Ok(text) => text,
        Err(err) => {
            let detail = format!("byte_offset={}", err.valid_up_to());
            return reject(known, Rejection::new(QuarantineReason::InvalidUtf8, detail));
        }
    };
    let Some(header) = parse_header(text) else {
        let attributed = |device: &'_ DeviceContext, reason, detail: String| {
            let owner = Owner {
                tenant_id: &device.tenant_id,
                vendor: device.vendor,
                device: Some(device),
            };
            Err(quarantine(
                raw,
                ingest,
                limits,
                owner,
                Rejection::new(reason, detail),
            ))
        };
        match directory.sole_device(ingest.source_address) {
            Some(DeviceLookup::Disabled(device)) => {
                let detail = format!("device={}", device.device_id);
                return attributed(device, QuarantineReason::DeviceDisabled, detail);
            }
            Some(DeviceLookup::Found(device)) if device.parser_id.is_empty() => {
                let detail = format!("device={} has no parser assigned", device.device_id);
                return attributed(device, QuarantineReason::NoParser, detail);
            }
            _ => {}
        }
        return reject(
            known,
            Rejection::new(
                QuarantineReason::MissingSyslogHeader,
                "no RFC 3164 or RFC 5424 header",
            ),
        );
    };

    let device = match directory.device(ingest.source_address, ReportedNames::from_header(&header))
    {
        DeviceLookup::Found(device) => device,
        DeviceLookup::Disabled(device) => {
            let owner = Owner {
                device: Some(device),
                ..known
            };
            let detail = format!("device={}", device.device_id);
            return reject(
                owner,
                Rejection::new(QuarantineReason::DeviceDisabled, detail),
            );
        }
        DeviceLookup::Mismatch => {
            let detail = format!(
                "source={} reported_name={}",
                ingest.source_address, header.tag
            );
            return reject(
                known,
                Rejection::new(QuarantineReason::DeviceIdentityMismatch, detail),
            );
        }
        DeviceLookup::Unknown => {
            // An unknown sender has no trusted tenant (ADR 0010).
            let detail = format!("reported_name={}", header.tag);
            return reject(
                unresolved,
                Rejection::new(QuarantineReason::UnknownDevice, detail),
            );
        }
    };
    let owner = Owner {
        tenant_id: &device.tenant_id,
        vendor: device.vendor,
        device: Some(device),
    };

    let parser = match registry.get(&device.parser_id) {
        Some(parser) if parser.parser_version() == device.parser_version => parser,
        _ => {
            let detail = if device.parser_id.is_empty() {
                format!("device={} has no parser assigned", device.device_id)
            } else {
                format!(
                    "parser={} version={} not available",
                    device.parser_id, device.parser_version
                )
            };
            return reject(owner, Rejection::new(QuarantineReason::NoParser, detail));
        }
    };
    if header.truncated {
        // The record ends inside its structured data, so it was cut short on the way.
        let detail = format!("ends_at_byte={} inside structured data", raw.len());
        return reject(
            owner,
            Rejection::new(QuarantineReason::TruncatedMessage, detail),
        );
    }

    let time = match resolve_event_time(
        &header.time,
        device.timezone.as_ref(),
        &ingest.receive_time_utc,
    ) {
        Ok(time) => time,
        Err(rejection) => return reject(owner, rejection),
    };
    let (repeat_count, body) = match unwrap_repeat(header.body, raw.len()) {
        Ok(result) => result,
        Err(rejection) => return reject(owner, rejection),
    };
    // With RouterOS topics, the tag is repeated inside the collapsed-message wrapper.
    let body = if header.topics.is_some() && header.body.starts_with("message repeated ") {
        body.strip_prefix(header.tag)
            .and_then(|inner| inner.strip_prefix(": "))
            .unwrap_or(body)
    } else {
        body
    };

    let mut event = CanonicalEvent {
        tenant_id: device.tenant_id.clone(),
        event_id: format!("{}@{}", ingest.stream, ingest.position),
        schema_version: SCHEMA_VERSION,
        event_time_utc: Some(time.event_time),
        source_timestamp: header.time.text().to_owned(),
        source_timezone: time.source_timezone.unwrap_or_default().to_owned(),
        receive_time_utc: Some(ingest.receive_time_utc),
        device_id: device.device_id.clone(),
        device_hostname: device.hostname.clone(),
        vendor: device.vendor as i32,
        model: device.model.clone(),
        source_address: ingest.source_address.to_owned(),
        collector_id: ingest.collector_id.to_owned(),
        syslog_tag: header.tag.to_owned(),
        parser_id: device.parser_id.clone(),
        parser_version: device.parser_version.clone(),
        repeat_count,
        raw_message: text.to_owned(),
        ingest_ref: Some(IngestRef {
            stream: ingest.stream.to_owned(),
            position: ingest.position,
        }),
        parse_status: ParseStatus::Ok as i32,
        ..CanonicalEvent::default()
    };
    if let Some(pri) = header.pri {
        event
            .extensions
            .insert("syslog.facility".to_owned(), (pri / 8).to_string());
        event
            .extensions
            .insert("syslog.severity".to_owned(), (pri % 8).to_string());
    }
    if let Some(topics) = header.topics {
        event
            .extensions
            .insert("syslog.topics".to_owned(), topics.to_owned());
    }

    let input = BodyInput {
        body,
        tag: header.tag,
        msgid: header.msgid,
        structured_data: header.structured_data,
        timezone: device.timezone.as_ref(),
        raw_len: raw.len(),
    };
    if let Err(rejection) = parser.parse_body(&input, &mut event) {
        // A name disagreement means the device identity cannot be trusted (ADR 0010).
        let owner = if rejection.reason == QuarantineReason::DeviceIdentityMismatch {
            known
        } else {
            owner
        };
        return reject(owner, rejection);
    }

    add_common_flags(&mut event, &time, &ingest.receive_time_utc, device, limits);

    let validation = ValidationLimits {
        max_message_bytes: limits.max_message_bytes,
        quarantine_payload_limit_bytes: limits.quarantine_payload_limit_bytes,
    };
    if let Err(violations) = validate_event(&event, &validation)
        && let Some(first) = violations.first()
    {
        let detail = format!("field={} rule={:?}", first.field, first.rule);
        return reject(
            owner,
            Rejection::new(first.rule.quarantine_reason(), detail),
        );
    }
    Ok((Box::new(event), device))
}

/// Processes one raw record and applies the content admission checks (layer L5) to it.
///
/// Identity and format checks (L3, L4) are in [`process_record`].
#[must_use]
pub fn process_admitted(
    raw: &[u8],
    ingest: &IngestContext<'_>,
    directory: &dyn DeviceDirectory,
    registry: &ParserRegistry,
    limits: &ParserLimits,
    admission: &AdmissionLimits,
) -> ParseOutcome {
    // The admission checks use the device the record was matched to, never a second lookup.
    match process_inner(raw, ingest, directory, registry, limits) {
        Ok((event, device)) => admission::admit(event, ingest, device, limits, admission),
        Err(quarantined) => quarantined,
    }
}

fn add_common_flags(
    event: &mut CanonicalEvent,
    time: &time::ResolvedTime<'_>,
    receive: &Timestamp,
    device: &DeviceContext,
    limits: &ParserLimits,
) {
    let flags = &mut event.validation_flags;
    if time.inferred {
        flags.push(ValidationFlag::YearInferred as i32);
        flags.push(ValidationFlag::TimezoneFromDeviceConfig as i32);
    }
    if event.repeat_count > 1 {
        flags.push(ValidationFlag::RepeatedMessageCollapsed as i32);
    }
    if !event.public_ip.is_empty()
        && event.source_ip == event.public_ip
        && event.public_ip == event.destination_ip
    {
        flags.push(ValidationFlag::Hairpin as i32);
    }
    let lag = nanos(receive) - nanos(&time.event_time);
    if lag > i128::from(limits.allowed_lateness_seconds) * 1_000_000_000 {
        flags.push(ValidationFlag::LateArrival as i32);
    }
    if -lag > i128::from(device.clock_skew_tolerance_seconds) * 1_000_000_000 {
        flags.push(ValidationFlag::EventTimeInFuture as i32);
    }
    flags.sort_unstable();
    flags.dedup();
}
