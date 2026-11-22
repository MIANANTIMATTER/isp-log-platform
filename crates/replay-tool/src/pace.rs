//! Send-rate control.

use std::str::FromStr;
use std::time::{Duration, Instant};

use crate::ReplayError;

const GIGABYTE: u64 = 1_000_000_000;
const MEGABYTE: u64 = 1_000_000;
/// The planning peak from the capacity plan.
pub const PEAK_BYTES_PER_MINUTE: u64 = 4 * GIGABYTE;
/// A gap in the recorded timestamps longer than this is not waited for.
const MAX_RECORDED_GAP_SECONDS: u32 = 60;
const SECONDS_PER_DAY: u32 = 86_400;
/// The clock is only read once per this many lines.
const CHECK_EVERY_LINES: u32 = 64;

/// How fast to send.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Rate {
    /// As fast as the receiver accepts.
    Max,
    /// A fixed byte rate.
    BytesPerMinute(u64),
    /// Follow the timestamps in the lines, multiplied by `speed`.
    Recorded {
        /// 1.0 is real speed.
        speed: f64,
    },
}

impl FromStr for Rate {
    type Err = ReplayError;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let invalid = || {
            ReplayError::Usage(format!(
                "invalid rate {text}: use max, real, real:<speed>, 2gb-min, 4gb-min, 3x-peak, <n>mb-min or <n>gb-min"
            ))
        };
        let per_minute = |digits: &str, unit: u64| {
            digits
                .parse::<u64>()
                .ok()
                .filter(|n| *n > 0)
                .and_then(|n| n.checked_mul(unit))
                .map(Self::BytesPerMinute)
                .ok_or_else(invalid)
        };
        match text {
            "max" => Ok(Self::Max),
            "real" => Ok(Self::Recorded { speed: 1.0 }),
            "3x-peak" => Ok(Self::BytesPerMinute(3 * PEAK_BYTES_PER_MINUTE)),
            _ => {
                if let Some(speed) = text.strip_prefix("real:") {
                    let speed: f64 = speed.parse().map_err(|_| invalid())?;
                    if speed.is_finite() && speed > 0.0 {
                        return Ok(Self::Recorded { speed });
                    }
                    return Err(invalid());
                }
                if let Some(digits) = text.strip_suffix("gb-min") {
                    return per_minute(digits, GIGABYTE);
                }
                if let Some(digits) = text.strip_suffix("mb-min") {
                    return per_minute(digits, MEGABYTE);
                }
                Err(invalid())
            }
        }
    }
}

/// Holds the sender to the chosen rate.
#[derive(Debug)]
pub struct Pacer {
    rate: Rate,
    started: Instant,
    bytes: u64,
    recorded_seconds: f64,
    last_second: Option<u32>,
    lines_since_check: u32,
}

impl Pacer {
    /// Starts the clock.
    #[must_use]
    pub fn new(rate: Rate) -> Self {
        Self {
            rate,
            started: Instant::now(),
            bytes: 0,
            recorded_seconds: 0.0,
            last_second: None,
            lines_since_check: 0,
        }
    }

    fn record(&mut self, bytes: u64, second_of_day: Option<u32>) {
        self.bytes += bytes;
        if let Some(second) = second_of_day {
            if let Some(last) = self.last_second {
                let gap = (second + SECONDS_PER_DAY - last) % SECONDS_PER_DAY;
                if gap <= MAX_RECORDED_GAP_SECONDS {
                    self.recorded_seconds += f64::from(gap);
                }
            }
            self.last_second = Some(second);
        }
    }

    /// Seconds after the start at which everything recorded so far should have been sent.
    #[must_use]
    fn target_seconds(&self) -> f64 {
        match self.rate {
            Rate::Max => 0.0,
            Rate::BytesPerMinute(rate) => self.bytes as f64 * 60.0 / rate as f64,
            Rate::Recorded { speed } => self.recorded_seconds / speed,
        }
    }

    /// Records one sent line and sleeps if the sender is ahead.
    pub fn pace(&mut self, bytes: u64, second_of_day: Option<u32>) {
        self.record(bytes, second_of_day);
        self.lines_since_check += 1;
        if self.lines_since_check < CHECK_EVERY_LINES || self.rate == Rate::Max {
            return;
        }
        self.lines_since_check = 0;
        let ahead = self.target_seconds() - self.started.elapsed().as_secs_f64();
        if ahead > 0.001 {
            std::thread::sleep(Duration::from_secs_f64(ahead));
        }
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;

    #[test]
    fn named_rates() {
        let rate = |t: &str| t.parse::<Rate>().expect(t);
        assert_eq!(rate("max"), Rate::Max);
        assert_eq!(rate("real"), Rate::Recorded { speed: 1.0 });
        assert_eq!(rate("real:10"), Rate::Recorded { speed: 10.0 });
        assert_eq!(rate("2gb-min"), Rate::BytesPerMinute(2_000_000_000));
        assert_eq!(rate("4gb-min"), Rate::BytesPerMinute(4_000_000_000));
        assert_eq!(rate("3x-peak"), Rate::BytesPerMinute(12_000_000_000));
        assert_eq!(rate("500mb-min"), Rate::BytesPerMinute(500_000_000));
    }

    #[test]
    fn invalid_rates_are_rejected() {
        for text in [
            "", "fast", "0gb-min", "real:0", "real:-1", "real:inf", "xgb-min",
        ] {
            assert!(text.parse::<Rate>().is_err(), "{text}");
        }
    }

    #[test]
    fn byte_rate_target() {
        let mut pacer = Pacer::new(Rate::BytesPerMinute(600));
        pacer.record(100, None);
        assert!((pacer.target_seconds() - 10.0).abs() < 1e-9);
    }

    #[test]
    fn recorded_time_follows_the_lines_and_ignores_jumps() {
        let mut pacer = Pacer::new(Rate::Recorded { speed: 2.0 });
        for second in [100, 100, 104, 90, 94, 5000, 5002] {
            pacer.record(1, Some(second));
        }
        // +4, backwards ignored, +4, jump ignored, +2 = 10 recorded seconds at double speed.
        assert!((pacer.target_seconds() - 5.0).abs() < 1e-9);
    }

    #[test]
    fn recorded_time_crosses_midnight() {
        let mut pacer = Pacer::new(Rate::Recorded { speed: 1.0 });
        pacer.record(1, Some(SECONDS_PER_DAY - 1));
        pacer.record(1, Some(1));
        assert!((pacer.target_seconds() - 2.0).abs() < 1e-9);
    }
}
