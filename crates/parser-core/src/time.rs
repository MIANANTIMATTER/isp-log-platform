//! Event-time interpretation (ADR 0009).

use common::canonical::v1::QuarantineReason;
use jiff::civil::{Date, Time};
use jiff::tz::{AmbiguousOffset, Offset, TimeZone};
use pbjson_types::Timestamp;

use crate::Rejection;
use crate::cursor::Cursor;
use crate::envelope::HeaderTime;

/// A header timestamp converted to UTC.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedTime<'a> {
    /// Event time in UTC.
    pub event_time: Timestamp,
    /// IANA zone applied, when the record carried no offset.
    pub source_timezone: Option<&'a str>,
    /// True when the year and zone were inferred.
    pub inferred: bool,
}

fn invalid(text: &str) -> Rejection {
    Rejection::new(QuarantineReason::InvalidTimestamp, format!("value={text}"))
}

fn to_timestamp(t: jiff::Timestamp) -> Timestamp {
    Timestamp {
        seconds: t.as_second(),
        nanos: t.subsec_nanosecond(),
    }
}

/// Converts a header timestamp to UTC.
///
/// # Errors
/// `INVALID_TIMESTAMP` for impossible values. `AMBIGUOUS_TIMESTAMP` when there is no offset and no
/// device timezone, or the local time occurs twice (DST change).
pub fn resolve_event_time<'a>(
    time: &HeaderTime<'_>,
    timezone: Option<&'a TimeZone>,
    receive: &Timestamp,
) -> Result<ResolvedTime<'a>, Rejection> {
    match *time {
        HeaderTime::Rfc5424 { text } => resolve_rfc5424(text),
        HeaderTime::Rfc3164 {
            text,
            month,
            day,
            hour,
            minute,
            second,
        } => {
            let Some(tz) = timezone else {
                if month.is_none() {
                    return Err(invalid(text));
                }
                return Err(Rejection::new(
                    QuarantineReason::AmbiguousTimestamp,
                    format!("value={text} device timezone not configured"),
                ));
            };
            let month = month.ok_or_else(|| invalid(text))?;
            let received =
                jiff::Timestamp::new(receive.seconds, receive.nanos).map_err(|_| invalid(text))?;
            let local_now = tz.to_datetime(received);
            let year = infer_year(
                month,
                i32::from(local_now.year()),
                u32::try_from(local_now.month()).map_err(|_| invalid(text))?,
            );
            let event_time = local_to_utc(text, tz, (year, month, day), (hour, minute, second))?;
            Ok(ResolvedTime {
                event_time,
                source_timezone: tz.iana_name(),
                inferred: true,
            })
        }
    }
}

/// Converts a local wall-clock time written without an offset to UTC, in the device's zone.
/// `text` is the time as written, for the rejection detail.
///
/// # Errors
/// `INVALID_TIMESTAMP` for an impossible date or time, or a local time skipped by a DST change.
/// `AMBIGUOUS_TIMESTAMP` for a local time that occurs twice (DST change).
pub fn local_to_utc(
    text: &str,
    tz: &TimeZone,
    (year, month, day): (i32, u32, u32),
    (hour, minute, second): (u32, u32, u32),
) -> Result<Timestamp, Rejection> {
    let date = civil_date(year, month, day).ok_or_else(|| invalid(text))?;
    let clock = civil_time(hour, minute, second, 0).ok_or_else(|| invalid(text))?;
    let ambiguous = tz.to_ambiguous_timestamp(date.to_datetime(clock));
    match ambiguous.offset() {
        AmbiguousOffset::Unambiguous { .. } => {}
        AmbiguousOffset::Fold { .. } => {
            return Err(Rejection::new(
                QuarantineReason::AmbiguousTimestamp,
                format!("value={text} local time occurs twice"),
            ));
        }
        AmbiguousOffset::Gap { .. } => return Err(invalid(text)),
    }
    let utc = ambiguous.unambiguous().map_err(|_| invalid(text))?;
    Ok(to_timestamp(utc))
}

fn civil_date(year: i32, month: u32, day: u32) -> Option<Date> {
    Date::new(
        i16::try_from(year).ok()?,
        i8::try_from(month).ok()?,
        i8::try_from(day).ok()?,
    )
    .ok()
}

fn civil_time(hour: u32, minute: u32, second: u32, nanos: i32) -> Option<Time> {
    Time::new(
        i8::try_from(hour).ok()?,
        i8::try_from(minute).ok()?,
        i8::try_from(second).ok()?,
        nanos,
    )
    .ok()
}

/// An RFC 3339 timestamp read strictly. `offset` is `None` when the text has no offset.
struct Rfc3339 {
    date: Date,
    time: Time,
    offset: Option<Offset>,
}

fn digits(c: &mut Cursor<'_>, count: usize) -> Option<u32> {
    let text = c.rest().get(..count)?;
    if !text.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    c.advance(count).then_some(())?;
    text.parse().ok()
}

fn parse_rfc3339(text: &str) -> Option<Rfc3339> {
    let mut c = Cursor::new(text);
    let year = i32::try_from(digits(&mut c, 4)?).ok()?;
    c.eat("-").then_some(())?;
    let month = digits(&mut c, 2)?;
    c.eat("-").then_some(())?;
    let day = digits(&mut c, 2)?;
    c.eat("T").then_some(())?;
    let hour = digits(&mut c, 2)?;
    c.eat(":").then_some(())?;
    let minute = digits(&mut c, 2)?;
    c.eat(":").then_some(())?;
    let second = digits(&mut c, 2)?;

    let mut nanos = 0i32;
    if c.eat(".") {
        let fraction = c.take_while(|b| b.is_ascii_digit());
        if fraction.is_empty() || fraction.len() > 9 {
            return None;
        }
        let value: i32 = fraction.parse().ok()?;
        let scale = 10i32.checked_pow(u32::try_from(9 - fraction.len()).ok()?)?;
        nanos = value.checked_mul(scale)?;
    }

    let offset = if c.is_empty() {
        None
    } else if c.eat("Z") {
        Some(Offset::UTC)
    } else {
        let sign = if c.eat("+") {
            1
        } else if c.eat("-") {
            -1
        } else {
            return None;
        };
        let hours = digits(&mut c, 2)?;
        c.eat(":").then_some(())?;
        let minutes = digits(&mut c, 2)?;
        if hours > 23 || minutes > 59 {
            return None;
        }
        let seconds = i32::try_from(hours * 3600 + minutes * 60).ok()?;
        Some(Offset::from_seconds(sign * seconds).ok()?)
    };
    if !c.is_empty() {
        return None;
    }
    Some(Rfc3339 {
        date: civil_date(year, month, day)?,
        time: civil_time(hour, minute, second, nanos)?,
        offset,
    })
}

fn resolve_rfc5424(text: &str) -> Result<ResolvedTime<'static>, Rejection> {
    let parsed = parse_rfc3339(text).ok_or_else(|| invalid(text))?;
    let Some(offset) = parsed.offset else {
        return Err(Rejection::new(
            QuarantineReason::AmbiguousTimestamp,
            format!("value={text}"),
        ));
    };
    let utc = offset
        .to_timestamp(parsed.date.to_datetime(parsed.time))
        .map_err(|_| invalid(text))?;
    Ok(ResolvedTime {
        event_time: to_timestamp(utc),
        source_timezone: None,
        inferred: false,
    })
}

/// Year from the receive time, handling the December/January rollover in both directions.
fn infer_year(event_month: u32, receive_year: i32, receive_month: u32) -> i32 {
    if event_month > receive_month + 1 {
        receive_year - 1
    } else if event_month + 10 < receive_month {
        receive_year + 1
    } else {
        receive_year
    }
}

#[cfg(test)]
mod tests {
    use super::{infer_year, parse_rfc3339};

    #[test]
    fn year_rollover() {
        assert_eq!(infer_year(11, 2026, 11), 2026);
        assert_eq!(
            infer_year(12, 2027, 1),
            2026,
            "December record read in January"
        );
        assert_eq!(
            infer_year(1, 2026, 12),
            2027,
            "January record from a fast clock"
        );
        assert_eq!(
            infer_year(12, 2026, 11),
            2026,
            "one month ahead stays in the year"
        );
        assert_eq!(infer_year(2, 2027, 1), 2027);
    }

    #[test]
    fn rfc3339_is_strict() {
        for ok in [
            "2026-11-19T00:20:00Z",
            "2026-11-19T00:20:00+05:00",
            "2026-11-19T00:20:00.5-03:30",
            "2026-11-19T00:20:00.123456789Z",
            "2026-11-19T00:20:00",
        ] {
            assert!(parse_rfc3339(ok).is_some(), "{ok}");
        }
        for bad in [
            "",
            "2026-11-19",
            "2026-11-19 00:20:00Z",
            "2026-11-19t00:20:00Z",
            "2026-13-19T00:20:00Z",
            "2026-02-29T00:20:00Z",
            "2026-11-19T24:00:00Z",
            "2026-11-19T00:20:60Z",
            "2026-11-19T00:20:00.Z",
            "2026-11-19T00:20:00.1234567890Z",
            "2026-11-19T00:20:00+0500",
            "2026-11-19T00:20:00+24:00",
            "2026-11-19T00:20:00Z trailing",
            "٢٠٢٦-11-19T00:20:00Z",
        ] {
            assert!(parse_rfc3339(bad).is_none(), "{bad}");
        }
    }
}
