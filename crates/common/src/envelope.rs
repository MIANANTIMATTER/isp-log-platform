//! The `raw.syslog` record format (ADR 0019): one received line and where it came from.
//!
//! A record is bounded before it is decoded. A record that fails here must go to quarantine as
//! `INVALID_ENVELOPE`, never be dropped. Error text never quotes the record.

use std::fmt;

use prost::Message;

use crate::canonical::v1::IngestEnvelope;
use crate::validation::{is_canonical_ip, is_ident, is_tenant_or_device_id, is_valid_timestamp};

/// The envelope format this build reads and writes.
pub const ENVELOPE_VERSION: u32 = 1;
/// Room for the envelope fields around the raw line.
pub const ENVELOPE_OVERHEAD_BYTES: usize = 1024;
/// Length of an ingest id in hex digits.
pub const INGEST_ID_HEX_LEN: usize = 32;

/// Why an envelope was rejected.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EnvelopeError {
    /// The encoded record is larger than the limit.
    TooLarge,
    /// The bytes are not a valid envelope.
    Undecodable,
    /// A version this build cannot read.
    UnsupportedVersion(u32),
    /// A field is missing or invalid.
    InvalidField(&'static str),
}

impl fmt::Display for EnvelopeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TooLarge => f.write_str("envelope is too large"),
            Self::Undecodable => f.write_str("envelope cannot be decoded"),
            Self::UnsupportedVersion(v) => write!(f, "unsupported envelope version {v}"),
            Self::InvalidField(field) => write!(f, "invalid envelope field {field}"),
        }
    }
}

impl std::error::Error for EnvelopeError {}

/// Parses an ingest id: exactly 32 lowercase hex digits.
#[must_use]
pub fn parse_ingest_id(text: &str) -> Option<u128> {
    let valid = text.len() == INGEST_ID_HEX_LEN
        && text
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b));
    if valid {
        u128::from_str_radix(text, 16).ok()
    } else {
        None
    }
}

/// Formats an ingest id in its canonical text form.
#[must_use]
pub fn format_ingest_id(id: u128) -> String {
    format!("{id:032x}")
}

/// Checks an envelope. `max_message_bytes` is `ingest.max_message_bytes`.
///
/// # Errors
/// Returns the first rule the envelope breaks.
pub fn validate_envelope(
    envelope: &IngestEnvelope,
    max_message_bytes: usize,
) -> Result<(), EnvelopeError> {
    if envelope.envelope_version != ENVELOPE_VERSION {
        return Err(EnvelopeError::UnsupportedVersion(envelope.envelope_version));
    }
    if !envelope
        .receive_time_utc
        .as_ref()
        .is_some_and(is_valid_timestamp)
    {
        return Err(EnvelopeError::InvalidField("receive_time_utc"));
    }
    if !is_ident(&envelope.collector_id) {
        return Err(EnvelopeError::InvalidField("collector_id"));
    }
    if !is_canonical_ip(&envelope.source_address) {
        return Err(EnvelopeError::InvalidField("source_address"));
    }
    // An unknown sender has neither. A known sender has both.
    let unresolved = envelope.device_id.is_empty() && envelope.tenant_id.is_empty();
    if !unresolved
        && !(is_tenant_or_device_id(&envelope.device_id)
            && is_tenant_or_device_id(&envelope.tenant_id))
    {
        return Err(EnvelopeError::InvalidField("device_id"));
    }
    if envelope.raw_payload.len() > max_message_bytes {
        return Err(EnvelopeError::InvalidField("raw_payload"));
    }
    if envelope.raw_length < envelope.raw_payload.len() as u64 {
        return Err(EnvelopeError::InvalidField("raw_length"));
    }
    if !envelope.ingest_id.is_empty() && parse_ingest_id(&envelope.ingest_id).is_none() {
        return Err(EnvelopeError::InvalidField("ingest_id"));
    }
    // A replay (ADR 0023) names what it replays, and only a replay does.
    let replay = envelope.replay_generation > 0;
    if replay
        && (envelope.ingest_id.is_empty()
            || envelope.replay_of.is_empty()
            || envelope.replay_of.len() > MAX_REPLAY_OF_BYTES)
    {
        return Err(EnvelopeError::InvalidField("replay_of"));
    }
    if !replay && !envelope.replay_of.is_empty() {
        return Err(EnvelopeError::InvalidField("replay_of"));
    }
    Ok(())
}

/// Longest `replay_of`: a quarantine id, `<stream>@<position>`.
pub const MAX_REPLAY_OF_BYTES: usize = 600;

/// The identity of one receipt (ADR 0023): the ingest id for an original line, and for its *n*-th replay the
/// first 128 bits of SHA-256 over the ingest id and *n*. The worker's repeat check, its seeding and
/// reconciliation all use it, so a replay is never taken for its original and two copies of one replay are one.
#[must_use]
pub fn receipt_key(ingest_id: &str, replay_generation: u32) -> Option<u128> {
    let id = parse_ingest_id(ingest_id)?;
    if replay_generation == 0 {
        return Some(id);
    }
    use sha2::{Digest, Sha256};
    let digest = Sha256::new()
        .chain_update(b"isp-replay\x1f")
        .chain_update(id.to_be_bytes())
        .chain_update(replay_generation.to_be_bytes())
        .finalize();
    let mut first = [0u8; 16];
    first.copy_from_slice(&digest[..16]);
    Some(u128::from_be_bytes(first))
}

/// Encodes a valid envelope.
///
/// # Errors
/// Fails if the envelope breaks a rule.
pub fn encode_envelope(
    envelope: &IngestEnvelope,
    max_message_bytes: usize,
) -> Result<Vec<u8>, EnvelopeError> {
    validate_envelope(envelope, max_message_bytes)?;
    Ok(envelope.encode_to_vec())
}

/// Decodes and checks a record, refusing an oversized one before it allocates anything.
///
/// # Errors
/// Fails if the record is too large, undecodable or invalid.
pub fn decode_envelope(
    bytes: &[u8],
    max_message_bytes: usize,
) -> Result<IngestEnvelope, EnvelopeError> {
    if bytes.len() > max_message_bytes.saturating_add(ENVELOPE_OVERHEAD_BYTES) {
        return Err(EnvelopeError::TooLarge);
    }
    let envelope = IngestEnvelope::decode(bytes).map_err(|_| EnvelopeError::Undecodable)?;
    validate_envelope(&envelope, max_message_bytes)?;
    Ok(envelope)
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use pbjson_types::Timestamp;

    use super::*;

    const LIMIT: usize = 8192;

    fn good() -> IngestEnvelope {
        IngestEnvelope {
            envelope_version: ENVELOPE_VERSION,
            receive_time_utc: Some(Timestamp {
                seconds: 1_795_029_601,
                nanos: 5,
            }),
            collector_id: "collector-dev-01".to_owned(),
            source_address: "192.0.2.12".to_owned(),
            device_id: "dev-bras-r6".to_owned(),
            tenant_id: "tenant-example".to_owned(),
            raw_payload: b"line with a bad byte \xff and \x1a inside".to_vec(),
            raw_length: 35,
            ingest_id: "0123456789abcdef0123456789abcdef".to_owned(),
            replay_generation: 0,
            replay_of: String::new(),
        }
    }

    #[test]
    fn the_reserved_selftest_id_is_a_valid_tenant_and_device_but_no_other_underscore_id_is() {
        use crate::validation::{SELFTEST_ID, is_ident, is_tenant_or_device_id};
        let mut selftest = good();
        selftest.tenant_id = SELFTEST_ID.to_owned();
        selftest.device_id = SELFTEST_ID.to_owned();
        assert_eq!(validate_envelope(&selftest, LIMIT), Ok(()));
        for bad in ["_other", "_", "_selftest2", "_SELFTEST"] {
            assert!(!is_tenant_or_device_id(bad), "{bad}");
            let mut other = good();
            other.tenant_id = bad.to_owned();
            assert!(validate_envelope(&other, LIMIT).is_err(), "{bad}");
        }
        // Collector ids keep the strict rule.
        assert!(!is_ident(SELFTEST_ID));
        let mut collector = good();
        collector.collector_id = SELFTEST_ID.to_owned();
        assert!(validate_envelope(&collector, LIMIT).is_err());
    }

    #[test]
    fn a_replay_has_its_own_receipt_key_and_names_what_it_replays() {
        let id = "0123456789abcdef0123456789abcdef";
        let original = receipt_key(id, 0).expect("original");
        assert_eq!(Some(original), parse_ingest_id(id));
        let first = receipt_key(id, 1).expect("first replay");
        let second = receipt_key(id, 2).expect("second replay");
        assert!(original != first && first != second && original != second);
        assert_eq!(
            receipt_key(id, 1),
            Some(first),
            "a resent replay keeps its key"
        );
        assert_eq!(receipt_key("not an id", 1), None);
        let mut replay = good();
        replay.replay_generation = 1;
        assert_eq!(
            validate_envelope(&replay, LIMIT),
            Err(EnvelopeError::InvalidField("replay_of"))
        );
        replay.replay_of = "kafka:raw.syslog:topic-id/3@12".to_owned();
        assert_eq!(validate_envelope(&replay, LIMIT), Ok(()));
        replay.ingest_id.clear();
        assert!(
            validate_envelope(&replay, LIMIT).is_err(),
            "a replay needs its ingest id"
        );
        let mut stray = good();
        stray.replay_of = "x".to_owned();
        assert!(
            validate_envelope(&stray, LIMIT).is_err(),
            "only a replay names what it replays"
        );
    }

    #[test]
    fn round_trip_keeps_exact_bytes() {
        let original = good();
        let bytes = encode_envelope(&original, LIMIT).expect("encode");
        assert_eq!(decode_envelope(&bytes, LIMIT).expect("decode"), original);
    }

    #[test]
    fn an_unknown_sender_is_valid_without_identity() {
        let mut e = good();
        e.device_id.clear();
        e.tenant_id.clear();
        assert_eq!(validate_envelope(&e, LIMIT), Ok(()));
    }

    #[test]
    fn a_line_at_the_size_limit_fits() {
        let mut e = good();
        e.raw_payload = vec![0xff; LIMIT];
        e.raw_length = 500_000;
        let bytes = encode_envelope(&e, LIMIT).expect("encode");
        assert!(bytes.len() <= LIMIT + ENVELOPE_OVERHEAD_BYTES);
        assert_eq!(decode_envelope(&bytes, LIMIT).expect("decode"), e);
    }

    #[test]
    fn broken_envelopes_are_rejected() {
        type Case = (fn(&mut IngestEnvelope), EnvelopeError);
        let cases: Vec<Case> = vec![
            (
                |e| e.envelope_version = 0,
                EnvelopeError::UnsupportedVersion(0),
            ),
            (
                |e| e.envelope_version = 2,
                EnvelopeError::UnsupportedVersion(2),
            ),
            (
                |e| e.receive_time_utc = None,
                EnvelopeError::InvalidField("receive_time_utc"),
            ),
            (
                |e| {
                    e.receive_time_utc = Some(Timestamp {
                        seconds: i64::MAX,
                        nanos: 0,
                    });
                },
                EnvelopeError::InvalidField("receive_time_utc"),
            ),
            (
                |e| e.collector_id.clear(),
                EnvelopeError::InvalidField("collector_id"),
            ),
            (
                |e| e.collector_id = "Bad Collector".to_owned(),
                EnvelopeError::InvalidField("collector_id"),
            ),
            (
                |e| e.source_address.clear(),
                EnvelopeError::InvalidField("source_address"),
            ),
            (
                |e| e.source_address = "192.0.2.300".to_owned(),
                EnvelopeError::InvalidField("source_address"),
            ),
            (
                |e| e.source_address = "::ffff:192.0.2.1".to_owned(),
                EnvelopeError::InvalidField("source_address"),
            ),
            (
                |e| e.device_id.clear(),
                EnvelopeError::InvalidField("device_id"),
            ),
            (
                |e| e.tenant_id.clear(),
                EnvelopeError::InvalidField("device_id"),
            ),
            (
                |e| e.device_id = "../etc".to_owned(),
                EnvelopeError::InvalidField("device_id"),
            ),
            (
                |e| {
                    e.raw_payload = vec![b'x'; LIMIT + 1];
                    e.raw_length = (LIMIT + 1) as u64;
                },
                EnvelopeError::InvalidField("raw_payload"),
            ),
            (
                |e| e.raw_length = 1,
                EnvelopeError::InvalidField("raw_length"),
            ),
        ];
        for (index, (change, expected)) in cases.into_iter().enumerate() {
            let mut e = good();
            change(&mut e);
            assert_eq!(validate_envelope(&e, LIMIT), Err(expected), "case {index}");
            assert_eq!(
                decode_envelope(&e.encode_to_vec(), LIMIT + 2048)
                    .err()
                    .is_some(),
                index != 12,
                "case {index}"
            );
        }
    }

    #[test]
    fn garbage_and_oversized_records_never_panic() {
        assert_eq!(
            decode_envelope(&vec![0u8; LIMIT + ENVELOPE_OVERHEAD_BYTES + 1], LIMIT),
            Err(EnvelopeError::TooLarge)
        );
        assert_eq!(
            decode_envelope(&[0xff; 32], LIMIT),
            Err(EnvelopeError::Undecodable)
        );
        assert_eq!(
            decode_envelope(&[], LIMIT),
            Err(EnvelopeError::UnsupportedVersion(0))
        );
        let mut state = 0x9E37_79B9_u32;
        for length in 0..512 {
            let bytes: Vec<u8> = (0..length)
                .map(|_| {
                    state ^= state << 13;
                    state ^= state >> 17;
                    state ^= state << 5;
                    state.to_le_bytes()[0]
                })
                .collect();
            let _ = decode_envelope(&bytes, LIMIT);
        }
    }

    #[test]
    fn errors_never_quote_the_record() {
        let mut e = good();
        e.source_address = "secret-value".to_owned();
        let error = validate_envelope(&e, LIMIT).expect_err("invalid");
        assert!(!error.to_string().contains("secret-value"));
    }

    #[test]
    fn ingest_ids_are_strict_and_round_trip() {
        let id = 0x0123_4567_89ab_cdef_fedc_ba98_7654_3210_u128;
        assert_eq!(parse_ingest_id(&format_ingest_id(id)), Some(id));
        assert_eq!(format_ingest_id(1).len(), INGEST_ID_HEX_LEN);
        for bad in [
            "",
            "abc",
            "0123456789ABCDEF0123456789ABCDEF",
            "0123456789abcdef0123456789abcdeg",
            "0123456789abcdef0123456789abcdef0",
            "+123456789abcdef0123456789abcdef",
        ] {
            assert_eq!(parse_ingest_id(bad), None, "{bad}");
        }
    }

    #[test]
    fn an_empty_ingest_id_is_accepted_and_a_bad_one_is_not() {
        let mut envelope = good();
        envelope.ingest_id.clear();
        assert_eq!(validate_envelope(&envelope, LIMIT), Ok(()));
        envelope.ingest_id = "not-an-id".to_owned();
        assert_eq!(
            validate_envelope(&envelope, LIMIT),
            Err(EnvelopeError::InvalidField("ingest_id"))
        );
    }
}
