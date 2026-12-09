//! Shared validation of canonical records (`docs/schema/canonical-v1.md`, ADR 0016).
//!
//! These checks run on the **producer side**: a parser validates what it built, and a record that
//! fails goes to quarantine. Consumers must not use them to reject stored records, because the
//! evolution rules require consumers to tolerate enum values added by newer schema versions.
//!
//! The functions never panic, report at most [`MAX_VIOLATIONS`] problems, and never copy field
//! values into a [`Violation`], so subscriber data cannot leak into logs through validation errors.

use std::fmt;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

use pbjson_types::Timestamp;

use crate::SCHEMA_VERSION;
use crate::canonical::v1::{
    CanonicalEvent, ConnectionState, EventCategory, EventType, IngestRef, IpFamily, NatEventAction,
    NatType, ParseStatus, Protocol, QuarantineReason, QuarantineRecord, SubscriberRefSource,
    TcpFlag, TranslationDirection, ValidationFlag, Vendor,
};

/// Maximum number of violations reported for one record.
pub const MAX_VIOLATIONS: usize = 32;
/// Earliest accepted timestamp: 2000-01-01T00:00:00Z. Catches routers with an unset clock.
pub const MIN_TIMESTAMP_SECONDS: i64 = 946_684_800;
/// First rejected timestamp: 2100-01-01T00:00:00Z.
pub const MAX_TIMESTAMP_SECONDS: i64 = 4_102_444_800;
/// Highest valid TCP/UDP port.
pub const MAX_PORT: u32 = 65_535;
/// Maximum length in bytes of ordinary text fields.
pub const MAX_TEXT_BYTES: usize = 256;
/// Maximum length in bytes of `session_id`.
pub const MAX_SESSION_ID_BYTES: usize = 128;
/// Maximum length in bytes of `vrf`.
pub const MAX_VRF_BYTES: usize = 64;
/// Maximum length in bytes of `raw_archive_ref`.
pub const MAX_ARCHIVE_REF_BYTES: usize = 1024;
/// Maximum length in bytes of `QuarantineRecord.reason_detail`.
pub const MAX_REASON_DETAIL_BYTES: usize = 512;
/// Maximum number of `warnings`.
pub const MAX_WARNINGS: usize = 8;
/// Maximum number of `extensions` entries.
pub const MAX_EXTENSIONS: usize = 16;
/// Maximum length in bytes of one extension key.
pub const MAX_EXTENSION_KEY_BYTES: usize = 64;

const MAX_PACKET_LENGTH_IPV4: u32 = 65_535;
const MAX_PACKET_LENGTH_IPV6: u32 = 65_575; // 65,535-byte payload + 40-byte header

/// Limits that come from the platform configuration (`ingest` section).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ValidationLimits {
    /// `ingest.max_message_bytes`.
    pub max_message_bytes: usize,
    /// `ingest.quarantine_payload_limit_bytes`.
    pub quarantine_payload_limit_bytes: usize,
}

impl Default for ValidationLimits {
    fn default() -> Self {
        Self {
            max_message_bytes: 8192,
            quarantine_payload_limit_bytes: 8192,
        }
    }
}

/// The kind of rule a field broke.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Rule {
    /// The field must be set.
    Required,
    /// The field must not be set for this kind of record.
    MustBeAbsent,
    /// Not a canonical IP address.
    InvalidIp,
    /// IP family differs from `ip_family`, or from what the protocol requires.
    WrongIpFamily,
    /// Port outside 0-65535.
    InvalidPort,
    /// Timestamp malformed or outside the accepted range.
    InvalidTimestamp,
    /// Numeric value outside its allowed range.
    OutOfRange,
    /// Enum number not defined by this schema.
    InvalidEnum,
    /// Text does not have the required format.
    InvalidFormat,
    /// Text or list exceeds its bound.
    TooLong,
    /// The field contradicts another field.
    Inconsistent,
}

impl Rule {
    /// The quarantine reason a parser should use when this rule fails.
    #[must_use]
    pub fn quarantine_reason(self) -> QuarantineReason {
        match self {
            Self::InvalidIp | Self::WrongIpFamily => QuarantineReason::InvalidIpAddress,
            Self::InvalidPort => QuarantineReason::InvalidPort,
            Self::InvalidTimestamp => QuarantineReason::InvalidTimestamp,
            Self::TooLong => QuarantineReason::FieldTooLong,
            Self::OutOfRange | Self::InvalidEnum | Self::InvalidFormat => {
                QuarantineReason::InvalidField
            }
            Self::Required | Self::MustBeAbsent | Self::Inconsistent => {
                QuarantineReason::MalformedSyntax
            }
        }
    }
}

/// One broken rule. Holds no field value, so it is safe to log.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Violation {
    /// Proto field name.
    pub field: &'static str,
    /// The rule that failed.
    pub rule: Rule,
}

impl fmt::Display for Violation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {:?}", self.field, self.rule)
    }
}

#[derive(Default)]
struct Report(Vec<Violation>);

impl Report {
    fn add(&mut self, field: &'static str, rule: Rule) {
        if self.0.len() < MAX_VIOLATIONS {
            self.0.push(Violation { field, rule });
        }
    }

    fn finish(self) -> Result<(), Vec<Violation>> {
        if self.0.is_empty() {
            Ok(())
        } else {
            Err(self.0)
        }
    }
}

/// The event model selected by `event_type`.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Model {
    PerPacketNat,
    Firewall,
    Session,
    PortBlock,
    Unknown,
}

impl Model {
    fn from_event_type(event_type: Option<EventType>) -> Self {
        match event_type {
            Some(EventType::NatTranslation) => Self::PerPacketNat,
            Some(EventType::FirewallConnection) => Self::Firewall,
            Some(EventType::NatSession) => Self::Session,
            Some(EventType::NatPortBlock) => Self::PortBlock,
            _ => Self::Unknown,
        }
    }

    fn is_per_packet(self) -> bool {
        matches!(self, Self::PerPacketNat | Self::Firewall)
    }

    fn is_lifecycle(self) -> bool {
        matches!(self, Self::Session | Self::PortBlock)
    }

    fn is_nat(self) -> bool {
        matches!(self, Self::PerPacketNat | Self::Session | Self::PortBlock)
    }
}

/// Validates a [`CanonicalEvent`] built by a parser.
///
/// # Errors
/// Returns the broken rules (at most [`MAX_VIOLATIONS`]).
pub fn validate_event(e: &CanonicalEvent, limits: &ValidationLimits) -> Result<(), Vec<Violation>> {
    let mut r = Report::default();
    let event_type = required_enum(&mut r, "event_type", e.event_type, EventType::Unspecified);
    let model = Model::from_event_type(event_type);
    let family = required_enum(&mut r, "ip_family", e.ip_family, IpFamily::Unspecified);

    check_identity(&mut r, e);
    check_times(&mut r, e);
    check_source(&mut r, e);
    check_classification(&mut r, e);
    let protocol = check_protocol(&mut r, e, model);
    check_network(&mut r, e, model, protocol, family);
    check_nat(&mut r, e, model, protocol, family);
    check_lifecycle(&mut r, e, model);
    check_connection(&mut r, e, model, protocol);
    check_subscriber(&mut r, e);
    check_traffic(&mut r, e, family);
    check_provenance(&mut r, e, limits);
    check_quality(&mut r, e);
    check_extensions(&mut r, e);
    r.finish()
}

fn check_identity(r: &mut Report, e: &CanonicalEvent) {
    if e.schema_version != SCHEMA_VERSION {
        r.add("schema_version", Rule::OutOfRange);
    }
    check_tenant_or_device(r, "tenant_id", &e.tenant_id);
    if e.event_id.is_empty() {
        r.add("event_id", Rule::Required);
    }
    check_ingest(r, "event_id", &e.event_id, e.ingest_ref.as_ref());
}

fn check_times(r: &mut Report, e: &CanonicalEvent) {
    check_required_time(r, "event_time_utc", e.event_time_utc.as_ref());
    check_required_time(r, "receive_time_utc", e.receive_time_utc.as_ref());
    check_required_text(r, "source_timestamp", &e.source_timestamp);
    check_text(r, "source_timezone", &e.source_timezone);
}

fn check_source(r: &mut Report, e: &CanonicalEvent) {
    check_tenant_or_device(r, "device_id", &e.device_id);
    check_required_text(r, "device_hostname", &e.device_hostname);
    required_enum(r, "vendor", e.vendor, Vendor::Unspecified);
    check_text(r, "model", &e.model);
    if e.source_address.is_empty() {
        r.add("source_address", Rule::Required);
    } else if canonical_ip(&e.source_address).is_none() {
        r.add("source_address", Rule::InvalidIp);
    }
    check_ident(r, "collector_id", &e.collector_id);
    check_text(r, "syslog_tag", &e.syslog_tag);
}

fn check_classification(r: &mut Report, e: &CanonicalEvent) {
    required_enum(
        r,
        "event_category",
        e.event_category,
        EventCategory::Unspecified,
    );
    check_text(r, "vendor_event_code", &e.vendor_event_code);
    check_ident(r, "parser_id", &e.parser_id);
    if e.parser_version.is_empty() {
        r.add("parser_version", Rule::Required);
    } else if !is_semver(&e.parser_version) {
        r.add("parser_version", Rule::InvalidFormat);
    }
}

fn check_protocol(r: &mut Report, e: &CanonicalEvent, model: Model) -> Option<Protocol> {
    // A port-block record may not log a protocol (ADR 0016).
    let protocol = if model == Model::PortBlock {
        known_enum::<Protocol>(r, "protocol", e.protocol)
    } else {
        required_enum(r, "protocol", e.protocol, Protocol::Unspecified)
    };
    if e.protocol_number.is_some_and(|n| n > 255) {
        r.add("protocol_number", Rule::OutOfRange);
    }
    if let Some(p) = protocol {
        let expected = match p {
            Protocol::Tcp => Some(6),
            Protocol::Udp => Some(17),
            Protocol::Icmp => Some(1),
            Protocol::Icmpv6 => Some(58),
            Protocol::Gre => Some(47),
            Protocol::Esp => Some(50),
            Protocol::Sctp => Some(132),
            Protocol::Other | Protocol::Unspecified => None,
        };
        if let (Some(want), Some(got)) = (expected, e.protocol_number)
            && want != got
        {
            r.add("protocol_number", Rule::Inconsistent);
        }
        if p == Protocol::Other && e.protocol_number.is_none() {
            r.add("protocol_number", Rule::Required);
        }
    }
    protocol
}

fn is_tcp_udp(protocol: Option<Protocol>) -> bool {
    matches!(protocol, Some(Protocol::Tcp | Protocol::Udp))
}

fn is_icmp(protocol: Option<Protocol>) -> bool {
    matches!(protocol, Some(Protocol::Icmp | Protocol::Icmpv6))
}

fn check_network(
    r: &mut Report,
    e: &CanonicalEvent,
    model: Model,
    protocol: Option<Protocol>,
    family: Option<IpFamily>,
) {
    check_required_ip(r, "source_ip", &e.source_ip, family);
    if e.destination_ip.is_empty() {
        if model.is_per_packet() {
            r.add("destination_ip", Rule::Required);
        }
        if e.destination_port.is_some() {
            r.add("destination_port", Rule::Inconsistent);
        }
    } else {
        check_ip(r, "destination_ip", &e.destination_ip, family);
    }
    check_port(r, "source_port", e.source_port);
    check_port(r, "destination_port", e.destination_port);

    if is_tcp_udp(protocol) {
        if (model.is_per_packet() || model == Model::Session) && e.source_port.is_none() {
            r.add("source_port", Rule::Required);
        }
        if model.is_per_packet() && e.destination_port.is_none() {
            r.add("destination_port", Rule::Required);
        }
    }

    if is_icmp(protocol) {
        if e.source_port.is_some() {
            r.add("source_port", Rule::MustBeAbsent);
        }
        if e.destination_port.is_some() {
            r.add("destination_port", Rule::MustBeAbsent);
        }
        if model.is_per_packet() && e.icmp_type.is_none() {
            r.add("icmp_type", Rule::Required);
        }
        let want = if protocol == Some(Protocol::Icmp) {
            IpFamily::Ipv4
        } else {
            IpFamily::Ipv6
        };
        if family.is_some_and(|f| f != want) {
            r.add("protocol", Rule::WrongIpFamily);
        }
    } else if protocol.is_some() {
        if e.icmp_type.is_some() {
            r.add("icmp_type", Rule::MustBeAbsent);
        }
        if e.icmp_code.is_some() {
            r.add("icmp_code", Rule::MustBeAbsent);
        }
    }
    if e.icmp_type.is_some_and(|v| v > 255) {
        r.add("icmp_type", Rule::OutOfRange);
    }
    if e.icmp_code.is_some_and(|v| v > 255) {
        r.add("icmp_code", Rule::OutOfRange);
    }
}

fn check_nat(
    r: &mut Report,
    e: &CanonicalEvent,
    model: Model,
    protocol: Option<Protocol>,
    family: Option<IpFamily>,
) {
    let nat_type = required_enum(r, "nat_type", e.nat_type, NatType::Unspecified);
    let direction =
        known_enum::<TranslationDirection>(r, "translation_direction", e.translation_direction);
    check_port(r, "private_port", e.private_port);
    check_port(r, "public_port", e.public_port);
    check_port(r, "public_port_start", e.public_port_start);
    check_port(r, "public_port_end", e.public_port_end);
    check_port_block(r, e, model);

    if model == Model::Firewall {
        if nat_type.is_some_and(|t| t != NatType::None) {
            r.add("nat_type", Rule::Inconsistent);
        }
        for (field, absent) in [
            ("private_ip", e.private_ip.is_empty()),
            ("public_ip", e.public_ip.is_empty()),
            ("private_port", e.private_port.is_none()),
            ("public_port", e.public_port.is_none()),
            (
                "translation_direction",
                direction.is_none_or(|d| d == TranslationDirection::Unspecified),
            ),
        ] {
            if !absent {
                r.add(field, Rule::MustBeAbsent);
            }
        }
        return;
    }
    if !model.is_nat() {
        return;
    }

    check_required_ip(r, "private_ip", &e.private_ip, family);
    check_required_ip(r, "public_ip", &e.public_ip, family);
    if model == Model::PortBlock {
        if e.public_port.is_some() {
            r.add("public_port", Rule::MustBeAbsent);
        }
    } else if is_tcp_udp(protocol) && e.public_port.is_none() {
        r.add("public_port", Rule::Required);
    }
    if is_icmp(protocol) {
        if e.private_port.is_some() {
            r.add("private_port", Rule::MustBeAbsent);
        }
        if e.public_port.is_some() {
            r.add("public_port", Rule::MustBeAbsent);
        }
    }

    match nat_type {
        Some(NatType::Snat) => {
            if e.private_ip != e.source_ip {
                r.add("private_ip", Rule::Inconsistent);
            }
            if e.private_port != e.source_port {
                r.add("private_port", Rule::Inconsistent);
            }
            if direction.is_some_and(|d| d != TranslationDirection::Outbound) {
                r.add("translation_direction", Rule::Inconsistent);
            }
        }
        Some(NatType::Dnat) => {
            if model == Model::PortBlock {
                r.add("nat_type", Rule::Inconsistent);
            }
            if !e.destination_ip.is_empty() {
                if e.public_ip != e.destination_ip {
                    r.add("public_ip", Rule::Inconsistent);
                }
                if e.public_port != e.destination_port {
                    r.add("public_port", Rule::Inconsistent);
                }
            }
            if direction.is_some_and(|d| d != TranslationDirection::Inbound) {
                r.add("translation_direction", Rule::Inconsistent);
            }
        }
        Some(_) => r.add("nat_type", Rule::Inconsistent),
        None => {}
    }
}

fn check_port_block(r: &mut Report, e: &CanonicalEvent, model: Model) {
    if model == Model::PortBlock {
        if e.public_port_start.is_none() {
            r.add("public_port_start", Rule::Required);
        }
        if e.public_port_end.is_none() {
            r.add("public_port_end", Rule::Required);
        }
        if let (Some(start), Some(end)) = (e.public_port_start, e.public_port_end)
            && start > end
        {
            r.add("public_port_end", Rule::Inconsistent);
        }
    } else if model != Model::Unknown {
        if e.public_port_start.is_some() {
            r.add("public_port_start", Rule::MustBeAbsent);
        }
        if e.public_port_end.is_some() {
            r.add("public_port_end", Rule::MustBeAbsent);
        }
    }
}

fn check_lifecycle(r: &mut Report, e: &CanonicalEvent, model: Model) {
    if model.is_lifecycle() {
        required_enum(
            r,
            "nat_event_action",
            e.nat_event_action,
            NatEventAction::Unspecified,
        );
    } else {
        let action = known_enum::<NatEventAction>(r, "nat_event_action", e.nat_event_action);
        if model != Model::Unknown {
            if action.is_some_and(|a| a != NatEventAction::Unspecified) {
                r.add("nat_event_action", Rule::MustBeAbsent);
            }
            if e.session_id.is_some() {
                r.add("session_id", Rule::MustBeAbsent);
            }
            if e.session_start_utc.is_some() {
                r.add("session_start_utc", Rule::MustBeAbsent);
            }
            if e.session_end_utc.is_some() {
                r.add("session_end_utc", Rule::MustBeAbsent);
            }
        }
    }
    if let Some(id) = &e.session_id {
        if id.is_empty() {
            r.add("session_id", Rule::InvalidFormat);
        } else if id.len() > MAX_SESSION_ID_BYTES {
            r.add("session_id", Rule::TooLong);
        }
    }
    if let Some(t) = &e.session_start_utc {
        check_time(r, "session_start_utc", t);
    }
    if let Some(t) = &e.session_end_utc {
        check_time(r, "session_end_utc", t);
    }
    if let (Some(start), Some(end)) = (&e.session_start_utc, &e.session_end_utc)
        && (start.seconds, start.nanos) > (end.seconds, end.nanos)
    {
        r.add("session_end_utc", Rule::Inconsistent);
    }
    if e.vrf.len() > MAX_VRF_BYTES {
        r.add("vrf", Rule::TooLong);
    }
}

fn check_connection(r: &mut Report, e: &CanonicalEvent, model: Model, protocol: Option<Protocol>) {
    // Session and port-block logs may not report a connection state.
    if model.is_per_packet() {
        required_enum(
            r,
            "connection_state",
            e.connection_state,
            ConnectionState::Unspecified,
        );
    } else {
        known_enum::<ConnectionState>(r, "connection_state", e.connection_state);
    }
    if !e.tcp_flags.is_empty() && protocol.is_some() && protocol != Some(Protocol::Tcp) {
        r.add("tcp_flags", Rule::MustBeAbsent);
    }
    if e.tcp_flags.len() > 8 {
        r.add("tcp_flags", Rule::TooLong);
    }
    if e.tcp_flags
        .iter()
        .any(|f| !matches!(TcpFlag::try_from(*f), Ok(v) if v != TcpFlag::Unspecified))
    {
        r.add("tcp_flags", Rule::InvalidEnum);
    }
    check_text(r, "input_interface", &e.input_interface);
    check_text(r, "output_interface", &e.output_interface);
    check_text(r, "firewall_chain", &e.firewall_chain);
    check_text(r, "packet_mark", &e.packet_mark);
    if !e.source_mac.is_empty() && !is_canonical_mac(&e.source_mac) {
        r.add("source_mac", Rule::InvalidFormat);
    }
}

fn check_subscriber(r: &mut Report, e: &CanonicalEvent) {
    let source = required_enum(
        r,
        "subscriber_ref_source",
        e.subscriber_ref_source,
        SubscriberRefSource::Unspecified,
    );
    check_text(r, "subscriber_ref", &e.subscriber_ref);
    if let Some(s) = source
        && e.subscriber_ref.is_empty()
            == matches!(
                s,
                SubscriberRefSource::PppoeInterface | SubscriberRefSource::BngUsername
            )
    {
        r.add("subscriber_ref", Rule::Inconsistent);
    }
    if e.subscriber_ref.trim() != e.subscriber_ref {
        r.add("subscriber_ref", Rule::InvalidFormat);
    }
}

fn check_traffic(r: &mut Report, e: &CanonicalEvent, family: Option<IpFamily>) {
    let max = if family == Some(IpFamily::Ipv6) {
        MAX_PACKET_LENGTH_IPV6
    } else {
        MAX_PACKET_LENGTH_IPV4
    };
    if e.packet_length.is_some_and(|n| n > max) {
        r.add("packet_length", Rule::OutOfRange);
    }
    if e.repeat_count < 1 {
        r.add("repeat_count", Rule::OutOfRange);
    }
}

fn check_provenance(r: &mut Report, e: &CanonicalEvent, limits: &ValidationLimits) {
    if e.raw_message.is_empty() && e.raw_archive_ref.is_empty() {
        r.add("raw_message", Rule::Required);
    }
    if e.raw_message.len() > limits.max_message_bytes {
        r.add("raw_message", Rule::TooLong);
    }
    if e.raw_archive_ref.len() > MAX_ARCHIVE_REF_BYTES {
        r.add("raw_archive_ref", Rule::TooLong);
    }
}

fn check_quality(r: &mut Report, e: &CanonicalEvent) {
    let status = required_enum(r, "parse_status", e.parse_status, ParseStatus::Unspecified);
    if e.warnings.len() > MAX_WARNINGS || e.warnings.iter().any(|w| w.len() > MAX_TEXT_BYTES) {
        r.add("warnings", Rule::TooLong);
    }
    if let Some(s) = status
        && (s == ParseStatus::OkWithWarnings) == e.warnings.is_empty()
    {
        r.add("parse_status", Rule::Inconsistent);
    }

    let flags = &e.validation_flags;
    if flags
        .iter()
        .any(|f| !matches!(ValidationFlag::try_from(*f), Ok(v) if v != ValidationFlag::Unspecified))
    {
        r.add("validation_flags", Rule::InvalidEnum);
    }
    if flags.windows(2).any(|w| w[0] >= w[1]) {
        r.add("validation_flags", Rule::InvalidFormat);
    }
    let has = |flag: ValidationFlag| flags.contains(&(flag as i32));
    if has(ValidationFlag::RepeatedMessageCollapsed) != (e.repeat_count > 1) {
        r.add("validation_flags", Rule::Inconsistent);
    }
    if has(ValidationFlag::TimezoneFromDeviceConfig) == e.source_timezone.is_empty() {
        r.add("source_timezone", Rule::Inconsistent);
    }
    let hairpin =
        !e.public_ip.is_empty() && e.source_ip == e.public_ip && e.public_ip == e.destination_ip;
    if has(ValidationFlag::Hairpin) != hairpin {
        r.add("validation_flags", Rule::Inconsistent);
    }
}

fn check_extensions(r: &mut Report, e: &CanonicalEvent) {
    if e.extensions.len() > MAX_EXTENSIONS {
        r.add("extensions", Rule::TooLong);
    }
    for (key, value) in &e.extensions {
        if key.len() > MAX_EXTENSION_KEY_BYTES || value.len() > MAX_TEXT_BYTES {
            r.add("extensions", Rule::TooLong);
        }
        let valid = key.bytes().next().is_some_and(|b| b.is_ascii_lowercase())
            && key
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'.');
        if !valid {
            r.add("extensions", Rule::InvalidFormat);
        }
    }
}

/// Validates a [`QuarantineRecord`].
///
/// # Errors
/// Returns the broken rules (at most [`MAX_VIOLATIONS`]).
pub fn validate_quarantine(
    q: &QuarantineRecord,
    limits: &ValidationLimits,
) -> Result<(), Vec<Violation>> {
    let mut r = Report::default();
    if q.schema_version != SCHEMA_VERSION {
        r.add("schema_version", Rule::OutOfRange);
    }
    if q.quarantine_id.is_empty() {
        r.add("quarantine_id", Rule::Required);
    }
    check_ingest(
        &mut r,
        "quarantine_id",
        &q.quarantine_id,
        q.ingest_ref.as_ref(),
    );
    check_ident(&mut r, "collector_id", &q.collector_id);

    let reason = required_enum(&mut r, "reason", q.reason, QuarantineReason::Unspecified);
    // A broken envelope may be exactly what lost the receive time.
    if reason == Some(QuarantineReason::InvalidEnvelope) {
        if let Some(t) = &q.receive_time_utc {
            check_time(&mut r, "receive_time_utc", t);
        }
    } else {
        check_required_time(&mut r, "receive_time_utc", q.receive_time_utc.as_ref());
    }
    check_quarantine_identity(&mut r, q, reason);

    if q.reason_detail.len() > MAX_REASON_DETAIL_BYTES {
        r.add("reason_detail", Rule::TooLong);
    }
    if q.raw_archive_ref.len() > MAX_ARCHIVE_REF_BYTES {
        r.add("raw_archive_ref", Rule::TooLong);
    }
    check_quarantine_payload(&mut r, q, reason, limits);
    r.finish()
}

fn check_quarantine_identity(
    r: &mut Report,
    q: &QuarantineRecord,
    reason: Option<QuarantineReason>,
) {
    use QuarantineReason as R;

    // These two are rejected before any tenant or device can be trusted (ADR 0010).
    let unresolved = matches!(reason, Some(R::UnknownDevice | R::InvalidEnvelope));
    if unresolved {
        for (field, value) in [
            ("tenant_id", &q.tenant_id),
            ("device_id", &q.device_id),
            ("parser_id", &q.parser_id),
            ("parser_version", &q.parser_version),
        ] {
            if !value.is_empty() {
                r.add(field, Rule::MustBeAbsent);
            }
        }
        known_enum::<Vendor>(r, "vendor", q.vendor);
    } else {
        check_tenant_or_device(r, "tenant_id", &q.tenant_id);
        required_enum(r, "vendor", q.vendor, Vendor::Unspecified);
    }

    // Only a broken envelope may have no usable source address.
    if q.source_address.is_empty() {
        if reason != Some(R::InvalidEnvelope) {
            r.add("source_address", Rule::Required);
        }
    } else if canonical_ip(&q.source_address).is_none() {
        r.add("source_address", Rule::InvalidIp);
    }

    let device_required = matches!(
        reason,
        Some(R::DeviceDisabled | R::NatPoolMismatch | R::ClockSkew | R::NoParser)
    );
    if device_required && q.device_id.is_empty() {
        r.add("device_id", Rule::Required);
    }
    // A disabled or not-yet-supported device may have no parser assigned.
    let parser_optional = matches!(reason, Some(R::DeviceDisabled | R::NoParser));
    if !parser_optional && q.device_id.is_empty() != q.parser_id.is_empty() {
        r.add("device_id", Rule::Inconsistent);
    }
    if q.parser_id.is_empty() != q.parser_version.is_empty() {
        r.add("parser_id", Rule::Inconsistent);
    }
    if !q.device_id.is_empty() {
        check_tenant_or_device(r, "device_id", &q.device_id);
    }
    if !q.parser_id.is_empty() {
        check_ident(r, "parser_id", &q.parser_id);
    }
    if !q.parser_version.is_empty() && !is_semver(&q.parser_version) {
        r.add("parser_version", Rule::InvalidFormat);
    }
}

fn check_quarantine_payload(
    r: &mut Report,
    q: &QuarantineRecord,
    reason: Option<QuarantineReason>,
    limits: &ValidationLimits,
) {
    let payload = q.raw_payload.len() as u64;
    let limit = limits.quarantine_payload_limit_bytes as u64;
    if payload > limit {
        r.add("raw_payload", Rule::TooLong);
    }
    if q.raw_payload_truncated {
        if payload != limit || q.raw_length <= payload {
            r.add("raw_payload_truncated", Rule::Inconsistent);
        }
        if q.raw_archive_ref.is_empty() {
            r.add("raw_archive_ref", Rule::Required);
        }
    } else if payload != q.raw_length {
        r.add("raw_length", Rule::Inconsistent);
    }
    match reason {
        Some(QuarantineReason::EmptyMessage) if q.raw_length != 0 => {
            r.add("raw_length", Rule::Inconsistent);
        }
        Some(QuarantineReason::MessageTooLarge)
            if q.raw_length <= limits.max_message_bytes as u64 =>
        {
            r.add("raw_length", Rule::Inconsistent);
        }
        _ => {}
    }
}

// ---- field helpers ----------------------------------------------------------------------------

fn known_enum<T: TryFrom<i32>>(r: &mut Report, field: &'static str, raw: i32) -> Option<T> {
    if let Ok(value) = T::try_from(raw) {
        Some(value)
    } else {
        r.add(field, Rule::InvalidEnum);
        None
    }
}

fn required_enum<T: TryFrom<i32> + PartialEq>(
    r: &mut Report,
    field: &'static str,
    raw: i32,
    unspecified: T,
) -> Option<T> {
    let value = known_enum::<T>(r, field, raw)?;
    if value == unspecified {
        r.add(field, Rule::Required);
        None
    } else {
        Some(value)
    }
}

fn check_required_text(r: &mut Report, field: &'static str, value: &str) {
    if value.is_empty() {
        r.add(field, Rule::Required);
    }
    check_text(r, field, value);
}

fn check_text(r: &mut Report, field: &'static str, value: &str) {
    if value.len() > MAX_TEXT_BYTES {
        r.add(field, Rule::TooLong);
    }
}

/// The reserved tenant and device id of the deployment self-test (ADR 0028). Only the inventory loader's
/// deploy-owned `selftest.yaml` can bring it in; an operator's inventory may not use any id starting with `_`.
pub const SELFTEST_ID: &str = "_selftest";

/// True for a tenant or device id: an [`is_ident`] id, or exactly [`SELFTEST_ID`]. Collector and parser ids stay
/// [`is_ident`] only.
#[must_use]
pub fn is_tenant_or_device_id(value: &str) -> bool {
    value == SELFTEST_ID || is_ident(value)
}

fn check_tenant_or_device(r: &mut Report, field: &'static str, value: &str) {
    if value.is_empty() {
        r.add(field, Rule::Required);
    } else if !is_tenant_or_device_id(value) {
        r.add(field, Rule::InvalidFormat);
    }
}

fn check_ident(r: &mut Report, field: &'static str, value: &str) {
    if value.is_empty() {
        r.add(field, Rule::Required);
    } else if !is_ident(value) {
        r.add(field, Rule::InvalidFormat);
    }
}

/// True for a device, tenant or collector id: `^[a-z][a-z0-9-]{1,62}$`.
#[must_use]
pub fn is_ident(value: &str) -> bool {
    let bytes = value.as_bytes();
    (2..=63).contains(&bytes.len())
        && bytes.first().is_some_and(u8::is_ascii_lowercase)
        && bytes
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'-')
}

/// `MAJOR.MINOR.PATCH`, numeric, without leading zeros.
fn is_semver(value: &str) -> bool {
    let mut count = 0;
    for part in value.split('.') {
        count += 1;
        let digits = !part.is_empty() && part.bytes().all(|b| b.is_ascii_digit());
        if !digits || (part.len() > 1 && part.starts_with('0')) {
            return false;
        }
    }
    count == 3
}

/// Upper-case colon form `AA:BB:CC:DD:EE:FF`.
fn is_canonical_mac(value: &str) -> bool {
    value.len() == 17
        && value.bytes().enumerate().all(|(i, b)| {
            if i % 3 == 2 {
                b == b':'
            } else {
                b.is_ascii_digit() || (b'A'..=b'F').contains(&b)
            }
        })
}

/// True if `value` is a canonical IP address in the contract's text form.
#[must_use]
pub fn is_canonical_ip(value: &str) -> bool {
    canonical_ip(value).is_some()
}

/// True if `t` is well formed and inside the accepted time range.
#[must_use]
pub fn is_valid_timestamp(t: &Timestamp) -> bool {
    (MIN_TIMESTAMP_SECONDS..MAX_TIMESTAMP_SECONDS).contains(&t.seconds)
        && (0..=999_999_999).contains(&t.nanos)
}

/// Parses a canonical address: dotted-quad IPv4, or RFC 5952 IPv6 that is not IPv4-mapped.
fn canonical_ip(value: &str) -> Option<IpAddr> {
    if !value.contains(':') {
        // The standard parser accepts only canonical dotted quads (no leading zeros).
        return value.parse::<Ipv4Addr>().ok().map(IpAddr::V4);
    }
    let v6 = value.parse::<Ipv6Addr>().ok()?;
    if v6.to_ipv4_mapped().is_some() || v6.to_string() != value {
        return None;
    }
    Some(IpAddr::V6(v6))
}

fn check_required_ip(r: &mut Report, field: &'static str, value: &str, family: Option<IpFamily>) {
    if value.is_empty() {
        r.add(field, Rule::Required);
    } else {
        check_ip(r, field, value, family);
    }
}

fn check_ip(r: &mut Report, field: &'static str, value: &str, family: Option<IpFamily>) {
    match canonical_ip(value) {
        None => r.add(field, Rule::InvalidIp),
        Some(ip) => {
            let actual = if ip.is_ipv4() {
                IpFamily::Ipv4
            } else {
                IpFamily::Ipv6
            };
            if family.is_some_and(|f| f != actual) {
                r.add(field, Rule::WrongIpFamily);
            }
        }
    }
}

fn check_port(r: &mut Report, field: &'static str, value: Option<u32>) {
    if value.is_some_and(|p| p > MAX_PORT) {
        r.add(field, Rule::InvalidPort);
    }
}

fn check_required_time(r: &mut Report, field: &'static str, value: Option<&Timestamp>) {
    match value {
        None => r.add(field, Rule::Required),
        Some(t) => check_time(r, field, t),
    }
}

fn check_time(r: &mut Report, field: &'static str, t: &Timestamp) {
    if !is_valid_timestamp(t) {
        r.add(field, Rule::InvalidTimestamp);
    }
}

/// `id` must equal `<stream>@<position>` from the ingest reference.
fn check_ingest(r: &mut Report, field: &'static str, id: &str, ingest: Option<&IngestRef>) {
    let Some(ingest) = ingest else {
        r.add("ingest_ref", Rule::Required);
        return;
    };
    if ingest.stream.is_empty() {
        r.add("ingest_ref", Rule::Required);
    }
    if ingest.stream.len() > MAX_ARCHIVE_REF_BYTES {
        r.add("ingest_ref", Rule::TooLong);
    }
    let matches = id.rsplit_once('@').is_some_and(|(stream, position)| {
        let canonical = !position.is_empty()
            && position.bytes().all(|b| b.is_ascii_digit())
            && (position.len() == 1 || !position.starts_with('0'));
        stream == ingest.stream && canonical && position.parse() == Ok(ingest.position)
    });
    if !matches {
        r.add(field, Rule::Inconsistent);
    }
}
