//! `raw_archive_ref`: where a row's exact original line is in the rsyslog archive (ADR 0020, D-20).
//!
//! Format: `rsyslog-archive:v1:<YYYY/MM/DD/HH/MM.log>:sha256:<hash of the exact line bytes>`.
//!
//! The live forward cannot know a line's number in the file, because rsyslog writes the archive
//! separately. The reference names the minute file and the exact bytes. Retrieval finds the line
//! number. rsyslog picks the file when it writes, so retrieval also checks the next and previous
//! minute. Identical lines have identical bytes, so any matching copy is valid evidence.

use std::fmt::Write as _;

use jiff::Timestamp;
use jiff::civil::DateTime;
use jiff::tz::TimeZone;
use pbjson_types::Timestamp as ProtoTimestamp;
use sha2::{Digest, Sha256};

const PREFIX: &str = "rsyslog-archive:v1:";
const HASH_MARK: &str = ":sha256:";
const HASH_HEX: usize = 64;

/// A parsed archive reference.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArchiveRef {
    /// Path below the archive root.
    pub file: String,
    /// SHA-256 of the exact line, in lowercase hex.
    pub sha256: String,
}

/// SHA-256 of a line, in lowercase hex.
#[must_use]
pub fn line_hash(line: &[u8]) -> String {
    let digest = Sha256::digest(line);
    let mut out = String::with_capacity(HASH_HEX);
    for byte in digest {
        let _ = write!(out, "{byte:02x}");
    }
    out
}

/// Builds the reference for a line received at `receive`. `None` for an invalid timestamp.
#[must_use]
pub fn build(receive: &ProtoTimestamp, zone: &TimeZone, line: &[u8]) -> Option<String> {
    let time = Timestamp::new(receive.seconds, receive.nanos).ok()?;
    let d = zone.to_datetime(time);
    Some(format!(
        "{PREFIX}{:04}/{:02}/{:02}/{:02}/{:02}.log{HASH_MARK}{}",
        d.year(),
        d.month(),
        d.day(),
        d.hour(),
        d.minute(),
        line_hash(line)
    ))
}

fn parse_minute(file: &str) -> Option<DateTime> {
    let stem = file.strip_suffix(".log")?;
    let mut parts = stem.split('/');
    let mut next = |len: usize| {
        parts
            .next()
            .filter(|p| p.len() == len && p.bytes().all(|b| b.is_ascii_digit()))
    };
    let year: i16 = next(4)?.parse().ok()?;
    let month: i8 = next(2)?.parse().ok()?;
    let day: i8 = next(2)?.parse().ok()?;
    let hour: i8 = next(2)?.parse().ok()?;
    let minute: i8 = next(2)?.parse().ok()?;
    if parts.next().is_some() {
        return None;
    }
    DateTime::new(year, month, day, hour, minute, 0, 0).ok()
}

/// Parses a reference. `None` if it is not in the expected form.
#[must_use]
pub fn parse(text: &str) -> Option<ArchiveRef> {
    let rest = text.strip_prefix(PREFIX)?;
    let (file, hash) = rest.split_once(HASH_MARK)?;
    parse_minute(file)?;
    if hash.len() != HASH_HEX
        || !hash
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return None;
    }
    Some(ArchiveRef {
        file: file.to_owned(),
        sha256: hash.to_owned(),
    })
}

/// The file itself, then the minute after and the minute before.
#[must_use]
pub fn candidate_files(file: &str) -> Vec<String> {
    let mut out = vec![file.to_owned()];
    let Some(minute) = parse_minute(file) else {
        return out;
    };
    for step in [1i64, -1] {
        if let Ok(other) = minute.checked_add(jiff::SignedDuration::from_mins(step)) {
            out.push(format!(
                "{:04}/{:02}/{:02}/{:02}/{:02}.log",
                other.year(),
                other.month(),
                other.day(),
                other.hour(),
                other.minute()
            ));
        }
    }
    out
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;

    fn at(seconds: i64) -> ProtoTimestamp {
        ProtoTimestamp { seconds, nanos: 0 }
    }

    #[test]
    fn the_file_uses_the_archive_timezone() {
        let zone = TimeZone::get("Asia/Karachi").expect("zone");
        // 2026-11-18T19:20:00Z is 00:20 on the 19th in UTC+5.
        let text = build(&at(1_795_029_600), &zone, b"line").expect("reference");
        let parsed = parse(&text).expect("parse");
        assert_eq!(parsed.file, "2026/11/19/00/20.log");
        assert_eq!(parsed.sha256, line_hash(b"line"));
    }

    #[test]
    fn different_bytes_give_a_different_hash() {
        assert_ne!(line_hash(b"line"), line_hash(b"line "));
    }

    #[test]
    fn malformed_references_are_refused() {
        let hash = line_hash(b"x");
        for bad in [
            String::new(),
            format!("other:v1:2026/11/19/00/20.log:sha256:{hash}"),
            format!("rsyslog-archive:v1:../../etc/20.log:sha256:{hash}"),
            format!("rsyslog-archive:v1:2026/11/19/00/20.log/x.log:sha256:{hash}"),
            "rsyslog-archive:v1:2026/11/19/00/20.log:sha256:abc".to_owned(),
            format!("rsyslog-archive:v1:2026/13/19/00/20.log:sha256:{hash}"),
        ] {
            assert_eq!(parse(&bad), None, "{bad}");
        }
    }

    #[test]
    fn neighbouring_minutes_cross_an_hour() {
        assert_eq!(
            candidate_files("2026/11/19/00/59.log"),
            [
                "2026/11/19/00/59.log",
                "2026/11/19/01/00.log",
                "2026/11/19/00/58.log"
            ]
        );
    }
}
