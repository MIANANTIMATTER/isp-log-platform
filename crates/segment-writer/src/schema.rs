//! Segment format v2: how a `CanonicalEvent` maps to typed Parquet columns.
//!
//! Documented in `docs/schema/segment-v1.md` (columns) and ADR 0021 (v2 row order). Any change needs
//! an ADR, a version bump and tests.
//! `event_id` is not stored: it is always `<ingest_stream>@<ingest_position>` (ADR 0008).

use std::collections::BTreeMap;
use std::net::{IpAddr, Ipv6Addr};
use std::sync::{Arc, LazyLock};

use arrow_array::types::{Int32Type, UInt8Type, UInt16Type, UInt32Type, UInt64Type};
use arrow_array::{
    Array, ArrayRef, FixedSizeBinaryArray, PrimitiveArray, RecordBatch, StringArray,
    TimestampNanosecondArray,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use common::canonical::v1::{CanonicalEvent, IngestRef, TcpFlag};
use pbjson_types::Timestamp;

use crate::SegmentError;

/// Version of this column layout.
pub const SEGMENT_FORMAT_VERSION: u32 = 2;
/// Oldest format this build can read. v1 has the same columns and a different row order.
pub const MIN_READABLE_FORMAT_VERSION: u32 = 1;
/// The event time column.
pub const TIME_COLUMN: &str = "event_time_utc";
/// Row order inside each row group (ADR 0021): NAT IP, NAT port, protocol, event time.
pub const SORT_COLUMNS: [&str; 4] = ["public_ip", "public_port", "protocol", TIME_COLUMN];

const NANOS: i64 = 1_000_000_000;
const IP_BYTES: i32 = 16;

fn format_error(message: impl Into<String>) -> SegmentError {
    SegmentError::Format(message.into())
}

fn ts_type() -> DataType {
    DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into()))
}

/// Timestamp as nanoseconds since the epoch.
#[must_use]
pub fn to_nanos(t: &Timestamp) -> i64 {
    t.seconds
        .saturating_mul(NANOS)
        .saturating_add(i64::from(t.nanos))
}

fn from_nanos(value: i64) -> Result<Timestamp, SegmentError> {
    let nanos = i32::try_from(value.rem_euclid(NANOS))
        .map_err(|_| format_error("timestamp out of range"))?;
    Ok(Timestamp {
        seconds: value.div_euclid(NANOS),
        nanos,
    })
}

/// Sort key for [`SORT_COLUMNS`], with empty values last.
pub type SortKey = (bool, [u8; 16], bool, u32, i32, i64);

/// The row's position in the v2 sort order.
#[must_use]
pub fn sort_key(e: &CanonicalEvent) -> SortKey {
    let ip = encode_ip(&e.public_ip).ok().flatten();
    (
        ip.is_none(),
        ip.unwrap_or_default(),
        e.public_port.is_none(),
        e.public_port.unwrap_or(0),
        e.protocol,
        e.event_time_utc.as_ref().map_or(i64::MAX, to_nanos),
    )
}

fn encode_ip(value: &str) -> Result<Option<[u8; 16]>, SegmentError> {
    if value.is_empty() {
        return Ok(None);
    }
    let ip: IpAddr = value
        .parse()
        .map_err(|_| format_error("invalid IP address in a validated event"))?;
    Ok(Some(match ip {
        IpAddr::V4(v4) => v4.to_ipv6_mapped().octets(),
        IpAddr::V6(v6) => v6.octets(),
    }))
}

/// The contract never uses IPv4-mapped IPv6, so mapped bytes always mean IPv4.
fn decode_ip(bytes: &[u8]) -> Result<String, SegmentError> {
    let octets: [u8; 16] = bytes
        .try_into()
        .map_err(|_| format_error("IP column is not 16 bytes"))?;
    let v6 = Ipv6Addr::from(octets);
    Ok(v6
        .to_ipv4_mapped()
        .map_or_else(|| v6.to_string(), |v4| v4.to_string()))
}

fn text(events: &[CanonicalEvent], f: impl Fn(&CanonicalEvent) -> &str) -> ArrayRef {
    Arc::new(StringArray::from_iter_values(events.iter().map(f)))
}

fn opt_text(events: &[CanonicalEvent], f: impl Fn(&CanonicalEvent) -> &str) -> ArrayRef {
    Arc::new(
        events
            .iter()
            .map(|e| {
                let value = f(e);
                (!value.is_empty()).then_some(value)
            })
            .collect::<StringArray>(),
    )
}

fn opt_owned(events: &[CanonicalEvent], f: impl Fn(&CanonicalEvent) -> Option<String>) -> ArrayRef {
    Arc::new(events.iter().map(f).collect::<StringArray>())
}

fn int32(events: &[CanonicalEvent], f: impl Fn(&CanonicalEvent) -> i32) -> ArrayRef {
    Arc::new(PrimitiveArray::<Int32Type>::from_iter_values(
        events.iter().map(f),
    ))
}

fn uint32(events: &[CanonicalEvent], f: impl Fn(&CanonicalEvent) -> u32) -> ArrayRef {
    Arc::new(PrimitiveArray::<UInt32Type>::from_iter_values(
        events.iter().map(f),
    ))
}

fn uint64(events: &[CanonicalEvent], f: impl Fn(&CanonicalEvent) -> u64) -> ArrayRef {
    Arc::new(PrimitiveArray::<UInt64Type>::from_iter_values(
        events.iter().map(f),
    ))
}

fn opt_u8(
    events: &[CanonicalEvent],
    f: impl Fn(&CanonicalEvent) -> Option<u32>,
) -> Result<ArrayRef, SegmentError> {
    let values = events
        .iter()
        .map(|e| {
            f(e).map(u8::try_from)
                .transpose()
                .map_err(|_| format_error("value does not fit in UInt8"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Arc::new(PrimitiveArray::<UInt8Type>::from(values)))
}

fn opt_u16(
    events: &[CanonicalEvent],
    f: impl Fn(&CanonicalEvent) -> Option<u32>,
) -> Result<ArrayRef, SegmentError> {
    let values = events
        .iter()
        .map(|e| {
            f(e).map(u16::try_from)
                .transpose()
                .map_err(|_| format_error("port does not fit in UInt16"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Arc::new(PrimitiveArray::<UInt16Type>::from(values)))
}

fn opt_u32(events: &[CanonicalEvent], f: impl Fn(&CanonicalEvent) -> Option<u32>) -> ArrayRef {
    Arc::new(PrimitiveArray::<UInt32Type>::from(
        events.iter().map(f).collect::<Vec<_>>(),
    ))
}

fn opt_u64(events: &[CanonicalEvent], f: impl Fn(&CanonicalEvent) -> Option<u64>) -> ArrayRef {
    Arc::new(PrimitiveArray::<UInt64Type>::from(
        events.iter().map(f).collect::<Vec<_>>(),
    ))
}

fn ip(
    events: &[CanonicalEvent],
    f: impl Fn(&CanonicalEvent) -> &str,
) -> Result<ArrayRef, SegmentError> {
    let values = events
        .iter()
        .map(|e| encode_ip(f(e)))
        .collect::<Result<Vec<_>, _>>()?;
    let array = FixedSizeBinaryArray::try_from_sparse_iter_with_size(values.into_iter(), IP_BYTES)
        .map_err(|e| format_error(format!("cannot build IP column: {e}")))?;
    Ok(Arc::new(array))
}

fn time(events: &[CanonicalEvent], f: impl Fn(&CanonicalEvent) -> Option<&Timestamp>) -> ArrayRef {
    let values: Vec<Option<i64>> = events.iter().map(|e| f(e).map(to_nanos)).collect();
    Arc::new(TimestampNanosecondArray::from(values).with_timezone("UTC"))
}

fn tcp_flags(e: &CanonicalEvent) -> Option<String> {
    if e.tcp_flags.is_empty() {
        return None;
    }
    let names: Vec<&str> = e
        .tcp_flags
        .iter()
        .filter_map(|f| TcpFlag::try_from(*f).ok())
        .map(|f| f.as_str_name().trim_start_matches("TCP_FLAG_"))
        .collect();
    Some(names.join(","))
}

/// `validation_flags` are sorted and unique, so a bitmask keeps them exactly.
fn flag_mask(e: &CanonicalEvent) -> u64 {
    e.validation_flags
        .iter()
        .filter(|f| (1..64).contains(*f))
        .fold(0, |mask, f| mask | (1u64 << *f))
}

fn json_list(items: &[String]) -> Option<String> {
    if items.is_empty() {
        return None;
    }
    serde_json::to_string(items).ok()
}

fn json_map(map: &std::collections::HashMap<String, String>) -> Option<String> {
    if map.is_empty() {
        return None;
    }
    let sorted: BTreeMap<&String, &String> = map.iter().collect();
    serde_json::to_string(&sorted).ok()
}

fn stream(e: &CanonicalEvent) -> &str {
    e.ingest_ref.as_ref().map_or("", |r| r.stream.as_str())
}

/// Every column, defined once: name, type, nullability and how to read it from an event.
fn columns(events: &[CanonicalEvent]) -> Result<Vec<(Field, ArrayRef)>, SegmentError> {
    let ip_type = DataType::FixedSizeBinary(IP_BYTES);
    let c = |name: &str, kind: DataType, nullable: bool, array: ArrayRef| {
        (Field::new(name, kind, nullable), array)
    };
    use DataType::{Int32, UInt8, UInt16, UInt32, UInt64, Utf8};
    Ok(vec![
        // Identity
        c("tenant_id", Utf8, false, text(events, |e| &e.tenant_id)),
        c(
            "schema_version",
            UInt32,
            false,
            uint32(events, |e| e.schema_version),
        ),
        // Time
        c(
            "event_time_utc",
            ts_type(),
            false,
            time(events, |e| e.event_time_utc.as_ref()),
        ),
        c(
            "source_timestamp",
            Utf8,
            false,
            text(events, |e| &e.source_timestamp),
        ),
        c(
            "source_timezone",
            Utf8,
            true,
            opt_text(events, |e| &e.source_timezone),
        ),
        c(
            "receive_time_utc",
            ts_type(),
            false,
            time(events, |e| e.receive_time_utc.as_ref()),
        ),
        // Source
        c("device_id", Utf8, false, text(events, |e| &e.device_id)),
        c(
            "device_hostname",
            Utf8,
            false,
            text(events, |e| &e.device_hostname),
        ),
        c("vendor", Int32, false, int32(events, |e| e.vendor)),
        c("model", Utf8, true, opt_text(events, |e| &e.model)),
        c(
            "source_address",
            Utf8,
            false,
            text(events, |e| &e.source_address),
        ),
        c(
            "collector_id",
            Utf8,
            false,
            text(events, |e| &e.collector_id),
        ),
        c(
            "syslog_tag",
            Utf8,
            true,
            opt_text(events, |e| &e.syslog_tag),
        ),
        // Classification
        c("event_type", Int32, false, int32(events, |e| e.event_type)),
        c(
            "event_category",
            Int32,
            false,
            int32(events, |e| e.event_category),
        ),
        c(
            "vendor_event_code",
            Utf8,
            true,
            opt_text(events, |e| &e.vendor_event_code),
        ),
        c("parser_id", Utf8, false, text(events, |e| &e.parser_id)),
        c(
            "parser_version",
            Utf8,
            false,
            text(events, |e| &e.parser_version),
        ),
        // Network
        c("ip_family", Int32, false, int32(events, |e| e.ip_family)),
        c("protocol", Int32, false, int32(events, |e| e.protocol)),
        c(
            "protocol_number",
            UInt8,
            true,
            opt_u8(events, |e| e.protocol_number)?,
        ),
        c(
            "source_ip",
            ip_type.clone(),
            false,
            ip(events, |e| &e.source_ip)?,
        ),
        c(
            "source_port",
            UInt16,
            true,
            opt_u16(events, |e| e.source_port)?,
        ),
        c(
            "destination_ip",
            ip_type.clone(),
            true,
            ip(events, |e| &e.destination_ip)?,
        ),
        c(
            "destination_port",
            UInt16,
            true,
            opt_u16(events, |e| e.destination_port)?,
        ),
        c("icmp_type", UInt8, true, opt_u8(events, |e| e.icmp_type)?),
        c("icmp_code", UInt8, true, opt_u8(events, |e| e.icmp_code)?),
        // NAT
        c("nat_type", Int32, false, int32(events, |e| e.nat_type)),
        c(
            "private_ip",
            ip_type.clone(),
            true,
            ip(events, |e| &e.private_ip)?,
        ),
        c(
            "private_port",
            UInt16,
            true,
            opt_u16(events, |e| e.private_port)?,
        ),
        c(
            "public_ip",
            ip_type.clone(),
            true,
            ip(events, |e| &e.public_ip)?,
        ),
        c(
            "public_port",
            UInt16,
            true,
            opt_u16(events, |e| e.public_port)?,
        ),
        c(
            "translation_direction",
            Int32,
            false,
            int32(events, |e| e.translation_direction),
        ),
        // Connection
        c(
            "connection_state",
            Int32,
            false,
            int32(events, |e| e.connection_state),
        ),
        c("tcp_flags", Utf8, true, opt_owned(events, tcp_flags)),
        c(
            "input_interface",
            Utf8,
            true,
            opt_text(events, |e| &e.input_interface),
        ),
        c(
            "output_interface",
            Utf8,
            true,
            opt_text(events, |e| &e.output_interface),
        ),
        c(
            "firewall_chain",
            Utf8,
            true,
            opt_text(events, |e| &e.firewall_chain),
        ),
        c(
            "packet_mark",
            Utf8,
            true,
            opt_text(events, |e| &e.packet_mark),
        ),
        c(
            "source_mac",
            Utf8,
            true,
            opt_text(events, |e| &e.source_mac),
        ),
        // Subscriber
        c(
            "subscriber_ref",
            Utf8,
            true,
            opt_text(events, |e| &e.subscriber_ref),
        ),
        c(
            "subscriber_ref_source",
            Int32,
            false,
            int32(events, |e| e.subscriber_ref_source),
        ),
        // Traffic
        c(
            "packet_length",
            UInt32,
            true,
            opt_u32(events, |e| e.packet_length),
        ),
        c("bytes", UInt64, true, opt_u64(events, |e| e.bytes)),
        c("packets", UInt64, true, opt_u64(events, |e| e.packets)),
        c(
            "repeat_count",
            UInt32,
            false,
            uint32(events, |e| e.repeat_count),
        ),
        // Provenance
        c(
            "raw_message",
            Utf8,
            true,
            opt_text(events, |e| &e.raw_message),
        ),
        c(
            "raw_archive_ref",
            Utf8,
            true,
            opt_text(events, |e| &e.raw_archive_ref),
        ),
        c("ingest_stream", Utf8, false, text(events, stream)),
        c(
            "ingest_position",
            UInt64,
            false,
            uint64(events, |e| e.ingest_ref.as_ref().map_or(0, |r| r.position)),
        ),
        // Quality
        c(
            "parse_status",
            Int32,
            false,
            int32(events, |e| e.parse_status),
        ),
        c("validation_flags", UInt64, false, uint64(events, flag_mask)),
        c(
            "warnings_json",
            Utf8,
            true,
            opt_owned(events, |e| json_list(&e.warnings)),
        ),
        c(
            "extensions_json",
            Utf8,
            true,
            opt_owned(events, |e| json_map(&e.extensions)),
        ),
        // NAT lifecycle (ADR 0016)
        c(
            "nat_event_action",
            Int32,
            false,
            int32(events, |e| e.nat_event_action),
        ),
        c(
            "session_id",
            Utf8,
            true,
            opt_text(events, |e| e.session_id.as_deref().unwrap_or_default()),
        ),
        c(
            "session_start_utc",
            ts_type(),
            true,
            time(events, |e| e.session_start_utc.as_ref()),
        ),
        c(
            "session_end_utc",
            ts_type(),
            true,
            time(events, |e| e.session_end_utc.as_ref()),
        ),
        c(
            "public_port_start",
            UInt16,
            true,
            opt_u16(events, |e| e.public_port_start)?,
        ),
        c(
            "public_port_end",
            UInt16,
            true,
            opt_u16(events, |e| e.public_port_end)?,
        ),
        c("vrf", Utf8, true, opt_text(events, |e| &e.vrf)),
    ])
}

static SCHEMA: LazyLock<Result<SchemaRef, String>> = LazyLock::new(|| {
    let fields = columns(&[]).map_err(|e| e.to_string())?;
    Ok(Arc::new(Schema::new(
        fields.into_iter().map(|(f, _)| f).collect::<Vec<_>>(),
    )))
});

/// The Arrow schema of segment format v1.
///
/// # Errors
/// Fails only if the column table is inconsistent.
pub fn segment_schema() -> Result<SchemaRef, SegmentError> {
    SCHEMA.clone().map_err(SegmentError::Format)
}

/// Converts validated events to a record batch.
///
/// # Errors
/// Fails if a value cannot be represented in its column.
pub fn encode(events: &[CanonicalEvent]) -> Result<RecordBatch, SegmentError> {
    let arrays: Vec<ArrayRef> = columns(events)?.into_iter().map(|(_, a)| a).collect();
    RecordBatch::try_new(segment_schema()?, arrays)
        .map_err(|e| format_error(format!("cannot build record batch: {e}")))
}

struct Columns<'a>(&'a RecordBatch);

impl<'a> Columns<'a> {
    fn get<T: Array + 'static>(&self, name: &str) -> Result<&'a T, SegmentError> {
        self.0
            .column_by_name(name)
            .and_then(|c| c.as_any().downcast_ref::<T>())
            .ok_or_else(|| format_error(format!("column {name} is missing or has the wrong type")))
    }

    fn text(&self, name: &str) -> Result<&'a StringArray, SegmentError> {
        self.get(name)
    }

    fn int(&self, name: &str) -> Result<&'a PrimitiveArray<Int32Type>, SegmentError> {
        self.get(name)
    }

    fn u8s(&self, name: &str) -> Result<&'a PrimitiveArray<UInt8Type>, SegmentError> {
        self.get(name)
    }

    fn u16s(&self, name: &str) -> Result<&'a PrimitiveArray<UInt16Type>, SegmentError> {
        self.get(name)
    }

    fn u32s(&self, name: &str) -> Result<&'a PrimitiveArray<UInt32Type>, SegmentError> {
        self.get(name)
    }

    fn u64s(&self, name: &str) -> Result<&'a PrimitiveArray<UInt64Type>, SegmentError> {
        self.get(name)
    }

    fn times(&self, name: &str) -> Result<&'a TimestampNanosecondArray, SegmentError> {
        self.get(name)
    }

    fn ips(&self, name: &str) -> Result<&'a FixedSizeBinaryArray, SegmentError> {
        self.get(name)
    }
}

fn s(a: &StringArray, i: usize) -> String {
    if a.is_null(i) {
        String::new()
    } else {
        a.value(i).to_owned()
    }
}

fn opt<T: arrow_array::ArrowPrimitiveType>(a: &PrimitiveArray<T>, i: usize) -> Option<T::Native> {
    (!a.is_null(i)).then(|| a.value(i))
}

fn opt_port(a: &PrimitiveArray<UInt16Type>, i: usize) -> Option<u32> {
    opt(a, i).map(u32::from)
}

fn opt_byte(a: &PrimitiveArray<UInt8Type>, i: usize) -> Option<u32> {
    opt(a, i).map(u32::from)
}

fn opt_time(a: &TimestampNanosecondArray, i: usize) -> Result<Option<Timestamp>, SegmentError> {
    opt(a, i).map(from_nanos).transpose()
}

fn ip_text(a: &FixedSizeBinaryArray, i: usize) -> Result<String, SegmentError> {
    if a.is_null(i) {
        Ok(String::new())
    } else {
        decode_ip(a.value(i))
    }
}

fn decode_tcp_flags(a: &StringArray, i: usize) -> Result<Vec<i32>, SegmentError> {
    if a.is_null(i) {
        return Ok(Vec::new());
    }
    a.value(i)
        .split(',')
        .map(|name| {
            TcpFlag::from_str_name(&format!("TCP_FLAG_{name}"))
                .map(|f| f as i32)
                .ok_or_else(|| format_error("unknown TCP flag in segment"))
        })
        .collect()
}

fn decode_flags(mask: u64) -> Vec<i32> {
    (1..64)
        .filter(|bit| mask & (1u64 << *bit) != 0)
        .map(|bit: i32| bit)
        .collect()
}

/// Converts a record batch back to events, exactly as they were written.
///
/// # Errors
/// Fails if a column is missing or holds an invalid value.
#[allow(clippy::too_many_lines)]
pub fn decode(batch: &RecordBatch) -> Result<Vec<CanonicalEvent>, SegmentError> {
    let c = Columns(batch);
    let (tenant, schema_version) = (c.text("tenant_id")?, c.u32s("schema_version")?);
    let (event_time, source_ts) = (c.times("event_time_utc")?, c.text("source_timestamp")?);
    let (source_tz, receive) = (c.text("source_timezone")?, c.times("receive_time_utc")?);
    let (device, hostname, vendor) = (
        c.text("device_id")?,
        c.text("device_hostname")?,
        c.int("vendor")?,
    );
    let (model, source_address) = (c.text("model")?, c.text("source_address")?);
    let (collector, tag) = (c.text("collector_id")?, c.text("syslog_tag")?);
    let (event_type, category) = (c.int("event_type")?, c.int("event_category")?);
    let (code, parser_id, parser_version) = (
        c.text("vendor_event_code")?,
        c.text("parser_id")?,
        c.text("parser_version")?,
    );
    let (family, protocol, number) = (
        c.int("ip_family")?,
        c.int("protocol")?,
        c.u8s("protocol_number")?,
    );
    let (src_ip, src_port) = (c.ips("source_ip")?, c.u16s("source_port")?);
    let (dst_ip, dst_port) = (c.ips("destination_ip")?, c.u16s("destination_port")?);
    let (icmp_type, icmp_code) = (c.u8s("icmp_type")?, c.u8s("icmp_code")?);
    let nat = c.int("nat_type")?;
    let (private_ip, private_port) = (c.ips("private_ip")?, c.u16s("private_port")?);
    let (public_ip, public_port) = (c.ips("public_ip")?, c.u16s("public_port")?);
    let (direction, state) = (c.int("translation_direction")?, c.int("connection_state")?);
    let (flags, input, output) = (
        c.text("tcp_flags")?,
        c.text("input_interface")?,
        c.text("output_interface")?,
    );
    let (chain, mark, mac) = (
        c.text("firewall_chain")?,
        c.text("packet_mark")?,
        c.text("source_mac")?,
    );
    let (subscriber, subscriber_source) =
        (c.text("subscriber_ref")?, c.int("subscriber_ref_source")?);
    let (length, bytes, packets, repeat) = (
        c.u32s("packet_length")?,
        c.u64s("bytes")?,
        c.u64s("packets")?,
        c.u32s("repeat_count")?,
    );
    let (raw, archive_ref) = (c.text("raw_message")?, c.text("raw_archive_ref")?);
    let (stream, position) = (c.text("ingest_stream")?, c.u64s("ingest_position")?);
    let (status, validation) = (c.int("parse_status")?, c.u64s("validation_flags")?);
    let (warnings, extensions) = (c.text("warnings_json")?, c.text("extensions_json")?);
    let (action, session) = (c.int("nat_event_action")?, c.text("session_id")?);
    let (session_start, session_end) = (c.times("session_start_utc")?, c.times("session_end_utc")?);
    let (port_start, port_end) = (c.u16s("public_port_start")?, c.u16s("public_port_end")?);
    let vrf = c.text("vrf")?;

    let mut events = Vec::with_capacity(batch.num_rows());
    for i in 0..batch.num_rows() {
        let stream_name = s(stream, i);
        let warning_list = if warnings.is_null(i) {
            Vec::new()
        } else {
            serde_json::from_str(warnings.value(i))
                .map_err(|_| format_error("invalid warnings_json"))?
        };
        let extension_map = if extensions.is_null(i) {
            std::collections::HashMap::new()
        } else {
            serde_json::from_str(extensions.value(i))
                .map_err(|_| format_error("invalid extensions_json"))?
        };
        events.push(CanonicalEvent {
            tenant_id: s(tenant, i),
            event_id: format!("{stream_name}@{}", position.value(i)),
            schema_version: schema_version.value(i),
            event_time_utc: opt_time(event_time, i)?,
            source_timestamp: s(source_ts, i),
            source_timezone: s(source_tz, i),
            receive_time_utc: opt_time(receive, i)?,
            device_id: s(device, i),
            device_hostname: s(hostname, i),
            vendor: vendor.value(i),
            model: s(model, i),
            source_address: s(source_address, i),
            collector_id: s(collector, i),
            syslog_tag: s(tag, i),
            event_type: event_type.value(i),
            event_category: category.value(i),
            vendor_event_code: s(code, i),
            parser_id: s(parser_id, i),
            parser_version: s(parser_version, i),
            ip_family: family.value(i),
            protocol: protocol.value(i),
            protocol_number: opt_byte(number, i),
            source_ip: ip_text(src_ip, i)?,
            source_port: opt_port(src_port, i),
            destination_ip: ip_text(dst_ip, i)?,
            destination_port: opt_port(dst_port, i),
            icmp_type: opt_byte(icmp_type, i),
            icmp_code: opt_byte(icmp_code, i),
            nat_type: nat.value(i),
            private_ip: ip_text(private_ip, i)?,
            private_port: opt_port(private_port, i),
            public_ip: ip_text(public_ip, i)?,
            public_port: opt_port(public_port, i),
            translation_direction: direction.value(i),
            connection_state: state.value(i),
            tcp_flags: decode_tcp_flags(flags, i)?,
            input_interface: s(input, i),
            output_interface: s(output, i),
            firewall_chain: s(chain, i),
            packet_mark: s(mark, i),
            source_mac: s(mac, i),
            subscriber_ref: s(subscriber, i),
            subscriber_ref_source: subscriber_source.value(i),
            packet_length: opt(length, i),
            bytes: opt(bytes, i),
            packets: opt(packets, i),
            repeat_count: repeat.value(i),
            raw_message: s(raw, i),
            raw_archive_ref: s(archive_ref, i),
            ingest_ref: Some(IngestRef {
                stream: stream_name,
                position: position.value(i),
            }),
            parse_status: status.value(i),
            validation_flags: decode_flags(validation.value(i)),
            warnings: warning_list,
            extensions: extension_map,
            nat_event_action: action.value(i),
            session_id: (!session.is_null(i)).then(|| session.value(i).to_owned()),
            session_start_utc: opt_time(session_start, i)?,
            session_end_utc: opt_time(session_end, i)?,
            public_port_start: opt_port(port_start, i),
            public_port_end: opt_port(port_end, i),
            vrf: s(vrf, i),
        });
    }
    Ok(events)
}
