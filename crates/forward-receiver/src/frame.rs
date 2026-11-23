//! The forward frame written by rsyslog:
//! `v1 <ingest id> <sender address> <receive time UTC> <the exact line the archive stores>`.

use std::net::IpAddr;

use common::envelope::parse_ingest_id;
use common::validation::{is_canonical_ip, is_valid_timestamp};
use jiff::Timestamp as JiffTimestamp;
use pbjson_types::Timestamp;

/// A frame with a valid prefix.
#[derive(Debug, Clone, PartialEq)]
pub struct Frame<'a> {
    /// The ingest id rsyslog assigned before the retry boundary.
    pub ingest_id: u128,
    /// The sender address in canonical form.
    pub source_address: String,
    /// When rsyslog received the line.
    pub receive_time: Timestamp,
    /// The line, exactly as received.
    pub payload: &'a [u8],
}

/// Cuts `count` space-separated ASCII fields from the start, leaving the bytes after them whole.
fn fields<const N: usize>(mut bytes: &[u8]) -> Option<([&str; N], &[u8])> {
    let mut out = [""; N];
    for slot in &mut out {
        let end = bytes.iter().position(|b| *b == b' ')?;
        let (field, rest) = bytes.split_at(end);
        if field.is_empty() || !field.is_ascii() {
            return None;
        }
        *slot = std::str::from_utf8(field).ok()?;
        bytes = rest.get(1..)?;
    }
    Some((out, bytes))
}

fn canonical_source(text: &str) -> Option<String> {
    if is_canonical_ip(text) {
        return Some(text.to_owned());
    }
    // A dual-stack socket reports an IPv4 sender as an IPv4-mapped address.
    let address = text.parse::<IpAddr>().ok()?.to_canonical().to_string();
    is_canonical_ip(&address).then_some(address)
}

fn parse_time(text: &str) -> Option<Timestamp> {
    let time: JiffTimestamp = text.parse().ok()?;
    let out = Timestamp {
        seconds: time.as_second(),
        nanos: time.subsec_nanosecond(),
    };
    is_valid_timestamp(&out).then_some(out)
}

/// Parses a frame. `None` means it is malformed and must go to quarantine with its bytes kept.
#[must_use]
pub fn parse(frame: &[u8]) -> Option<Frame<'_>> {
    let ([version, id, source, time], payload) = fields::<4>(frame)?;
    if version != "v1" {
        return None;
    }
    Some(Frame {
        ingest_id: parse_ingest_id(&id.to_ascii_lowercase())?,
        source_address: canonical_source(source)?,
        receive_time: parse_time(time)?,
        payload,
    })
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;

    const ID: &str = "0123456789ABCDEF0123456789ABCDEF";
    const TIME: &str = "2026-11-19T00:00:00.123456+00:00";

    fn frame(id: &str, source: &str, time: &str, line: &[u8]) -> Vec<u8> {
        let mut out = format!("v1 {id} {source} {time} ").into_bytes();
        out.extend_from_slice(line);
        out
    }

    #[test]
    fn a_good_frame_keeps_the_exact_line() {
        let bytes = frame(
            ID,
            "192.0.2.101",
            TIME,
            b"Nov 19 00:00:00  h  t: a  b \xff\x1a",
        );
        let parsed = parse(&bytes).expect("frame");
        assert_eq!(parsed.ingest_id, 0x0123_4567_89ab_cdef_0123_4567_89ab_cdef);
        assert_eq!(parsed.source_address, "192.0.2.101");
        assert_eq!(parsed.receive_time.nanos, 123_456_000);
        assert_eq!(parsed.payload, b"Nov 19 00:00:00  h  t: a  b \xff\x1a");
    }

    #[test]
    fn an_ipv4_mapped_sender_is_canonicalized() {
        let bytes = frame(ID, "::ffff:192.0.2.7", TIME, b"x");
        assert_eq!(parse(&bytes).expect("frame").source_address, "192.0.2.7");
    }

    #[test]
    fn an_empty_line_is_still_a_frame() {
        let bytes = frame(ID, "192.0.2.1", TIME, b"");
        assert_eq!(parse(&bytes).expect("frame").payload, b"");
    }

    #[test]
    fn malformed_frames_are_rejected() {
        let good_time = TIME;
        for bad in [
            b"".to_vec(),
            b"not an envelope".to_vec(),
            format!("v2 {ID} 192.0.2.1 {good_time} x").into_bytes(),
            frame("short", "192.0.2.1", good_time, b"x"),
            frame(
                "0123456789abcdef0123456789abcdeg",
                "192.0.2.1",
                good_time,
                b"x",
            ),
            frame(ID, "not-an-ip", good_time, b"x"),
            frame(ID, "192.0.2.1", "not-a-time", b"x"),
            frame(ID, "192.0.2.1", "1000-01-01T00:00:00Z", b"x"),
            format!("v1 {ID} 192.0.2.1 {good_time}").into_bytes(),
            b"v1 \xff\xfe 192.0.2.1 x y".to_vec(),
        ] {
            assert!(parse(&bad).is_none(), "{}", String::from_utf8_lossy(&bad));
        }
    }
}
