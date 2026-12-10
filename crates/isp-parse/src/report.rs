//! Run statistics. The printed summary contains no IPs, names or MACs, so it is safe to share.

use std::collections::{BTreeMap, HashMap};
use std::fmt::Write as _;

use common::canonical::v1::{CanonicalEvent, NatEventAction, QuarantineRecord, ValidationFlag};
use parser_core::envelope::parse_header;
use serde::Serialize;

const MAX_SHAPES: usize = 512;
const MAX_ROUTERS: usize = 8192;
const SHAPES_IN_SUMMARY: usize = 15;
const MAX_SHAPE_CHARS: usize = 220;

/// Words kept as they are in a masked line shape. Everything else is replaced.
const KEYWORDS: &[&str] = &[
    "in",
    "out",
    "forward",
    "input",
    "output",
    "srcnat",
    "dstnat",
    "prerouting",
    "postrouting",
    "connection-state",
    "packet-mark",
    "src-mac",
    "new",
    "established",
    "related",
    "invalid",
    "untracked",
    "snat",
    "snat+dstnat",
    "proto",
    "TCP",
    "UDP",
    "ICMP",
    "ICMPV6",
    "GRE",
    "ESP",
    "SCTP",
    "NAT",
    "len",
    "type",
    "code",
    "message",
    "repeated",
    "times",
    "SYN",
    "ACK",
    "FIN",
    "RST",
    "PSH",
    "URG",
    "ECE",
    "CWR",
];
const KEYED: &[&str] = &["in", "out", "connection-state", "packet-mark"];

/// Replaces every value in a line with a placeholder, keeping only its structure.
#[must_use]
pub fn line_shape(raw: &[u8]) -> String {
    let Ok(text) = std::str::from_utf8(raw) else {
        return "<invalid-utf8>".to_owned();
    };
    if text.is_empty() {
        return "<empty>".to_owned();
    }
    let Some(header) = parse_header(text) else {
        return format!("<no-header> {}", mask(text));
    };
    mask(header.body)
}

fn mask(text: &str) -> String {
    let mut out = String::with_capacity(MAX_SHAPE_CHARS.min(text.len()) + 8);
    let mut word = String::new();
    for ch in text.chars() {
        if out.len() >= MAX_SHAPE_CHARS {
            out.push_str("...");
            return out;
        }
        if ch.is_whitespace() || ",()<>[];=\"'|".contains(ch) {
            if !word.is_empty() {
                out.push_str(&mask_word(&word));
                word.clear();
            }
            if ch.is_whitespace() {
                if !out.ends_with(' ') {
                    out.push(' ');
                }
            } else {
                out.push(ch);
            }
        } else if word.len() < 128 {
            word.push(ch);
        }
    }
    if !word.is_empty() {
        out.push_str(&mask_word(&word));
    }
    out
}

fn is_ipv4(word: &str) -> bool {
    word.split('.').count() == 4
        && word
            .split('.')
            .all(|p| !p.is_empty() && p.len() <= 3 && p.bytes().all(|b| b.is_ascii_digit()))
}

fn is_digits(word: &str) -> bool {
    !word.is_empty() && word.bytes().all(|b| b.is_ascii_digit())
}

fn mask_word(word: &str) -> String {
    if KEYWORDS.contains(&word) {
        return word.to_owned();
    }
    if word.contains("->") {
        return word
            .split("->")
            .map(mask_word)
            .collect::<Vec<_>>()
            .join("->");
    }
    if let Some(head) = word.strip_suffix(':') {
        return format!("{}:", mask_word(head));
    }
    if is_digits(word) {
        return "N".to_owned();
    }
    if is_ipv4(word) {
        return "IP".to_owned();
    }
    if let Some((address, port)) = word.rsplit_once(':')
        && is_ipv4(address)
        && is_digits(port)
    {
        return "IP:N".to_owned();
    }
    let parts: Vec<&str> = word.split(':').collect();
    if parts.len() == 6
        && parts
            .iter()
            .all(|p| p.len() == 2 && p.bytes().all(|b| b.is_ascii_hexdigit()))
    {
        return "MAC".to_owned();
    }
    if parts.len() >= 3 && word.bytes().all(|b| b.is_ascii_hexdigit() || b == b':') {
        return "IP6".to_owned();
    }
    if let Some((key, value)) = word.split_once(':')
        && KEYED.contains(&key)
    {
        return format!("{key}:{}", mask_word(value));
    }
    "W".to_owned()
}

/// Line-length percentiles.
#[derive(Debug, Clone, Copy, Default, Serialize, PartialEq, Eq)]
pub struct LineBytes {
    /// Median.
    pub p50: u64,
    /// 90th percentile.
    pub p90: u64,
    /// 99th percentile.
    pub p99: u64,
    /// Longest line.
    pub max: u64,
}

/// A masked quarantine shape and how often it occurred.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct ShapeCount {
    /// Quarantine reason.
    pub reason: String,
    /// Masked line structure. Contains no field values.
    pub shape: String,
    /// Occurrences.
    pub count: u64,
}

/// Session records by action and by how far their session time is from the header time (ADR 0033). For a
/// `CREATE` written when the session closes, the distance is roughly the session's length.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct SessionOffset {
    /// `CREATE` or `DELETE`.
    pub action: String,
    /// Session time minus header time, as a range.
    pub range: String,
    /// Records.
    pub count: u64,
}

/// Ranges of session time minus header time, in seconds, upper bounds inclusive; the last is unbounded.
const OFFSET_RANGES: [(i64, &str); 9] = [
    (-86_401, "more than 1 day before"),
    (-3_601, "1 h to 1 day before"),
    (-301, "5 min to 1 h before"),
    (-61, "1 to 5 min before"),
    (-2, "2 s to 1 min before"),
    (1, "within 1 s"),
    (60, "2 s to 1 min after"),
    (300, "1 to 5 min after"),
    (i64::MAX, "more than 5 min after"),
];

fn offset_range(seconds: i64) -> usize {
    OFFSET_RANGES
        .iter()
        .position(|(upper, _)| seconds <= *upper)
        .unwrap_or(OFFSET_RANGES.len() - 1)
}

/// Lines per router. Router names are real data: this appears only in the JSON report.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct RouterCount {
    /// Reported router name.
    pub router: String,
    /// Accepted lines.
    pub parsed: u64,
    /// Quarantined lines.
    pub quarantined: u64,
}

/// The complete result of a run.
#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct Report {
    /// Tool version.
    pub version: String,
    /// Input files read.
    pub files: u64,
    /// Lines read.
    pub lines_read: u64,
    /// Lines accepted as events.
    pub parsed: u64,
    /// Lines quarantined.
    pub quarantined: u64,
    /// True if `lines_read == parsed + quarantined` and the output counts agree.
    pub reconciled: bool,
    /// Stopped by `--max-lines`.
    pub stopped_at_max_lines: bool,
    /// Stopped by `--max-output-mib`.
    pub stopped_at_output_limit: bool,
    /// Events written.
    pub events_written: u64,
    /// Quarantine records written.
    pub quarantine_written: u64,
    /// Bytes read.
    pub bytes_read: u64,
    /// Processing time.
    pub elapsed_seconds: f64,
    /// Throughput.
    pub lines_per_second: f64,
    /// Throughput in decimal MB.
    pub mb_per_second: f64,
    /// Percentage parsed.
    pub parse_rate_percent: f64,
    /// Percentage quarantined.
    pub quarantine_rate_percent: f64,
    /// Line lengths.
    pub line_bytes: LineBytes,
    /// Files in the `YYYY/MM/DD/HH/MM.log` layout.
    pub minute_files: u64,
    /// Average decimal MB per minute file.
    pub average_mb_per_minute_file: f64,
    /// Largest minute file in decimal MB.
    pub peak_mb_per_minute_file: f64,
    /// Average lines per second, over minute files.
    pub average_eps_from_minute_files: f64,
    /// Busiest minute, in lines per second.
    pub peak_eps_from_minute_files: f64,
    /// Events by protocol.
    pub protocols: BTreeMap<String, u64>,
    /// Events by validation flag.
    pub flags: BTreeMap<String, u64>,
    /// Quarantined lines by reason.
    pub quarantine_reasons: BTreeMap<String, u64>,
    /// Most common quarantined shapes.
    pub quarantine_shapes: Vec<ShapeCount>,
    /// Quarantined lines whose shape was beyond the tracking limit.
    pub shapes_not_tracked: u64,
    /// `message repeated` lines.
    pub repeated_lines: u64,
    /// Events those lines stand for.
    pub repeated_events: u64,
    /// Earliest event time.
    pub event_time_min: Option<String>,
    /// Latest event time.
    pub event_time_max: Option<String>,
    /// Distinct routers.
    pub distinct_routers: u64,
    /// Lines from routers beyond the tracking limit.
    pub router_lines_not_tracked: u64,
    /// Per-router counts.
    pub routers: Vec<RouterCount>,
    /// Files that grew or changed while being read.
    pub files_changed_during_read: u64,
    /// Files whose last line had no newline.
    pub files_without_final_newline: u64,
    /// Lines that ended in CR LF (a copy through Windows; the archive has none).
    pub lines_ending_cr: u64,
    /// Session records by action and offset range.
    pub session_offsets: Vec<SessionOffset>,
    /// Events that carry a subscriber reference (the value is never reported).
    pub with_subscriber_ref: u64,
}

/// Collects statistics during a run.
#[derive(Default)]
pub struct Stats {
    /// Input files read.
    pub files: u64,
    /// Lines accounted for.
    pub lines_read: u64,
    /// Events.
    pub parsed: u64,
    /// Quarantine records.
    pub quarantined: u64,
    /// Bytes read.
    pub bytes_read: u64,
    /// Minute-layout files.
    pub minute_files: u64,
    minute_bytes: u64,
    minute_lines: u64,
    peak_minute_bytes: u64,
    peak_minute_lines: u64,
    /// Files that changed during the read.
    pub files_changed: u64,
    /// Files with no final newline.
    pub unterminated_files: u64,
    sizes: BTreeMap<u64, u64>,
    protocols: BTreeMap<String, u64>,
    flags: BTreeMap<String, u64>,
    reasons: BTreeMap<String, u64>,
    shapes: HashMap<(String, String), u64>,
    shapes_not_tracked: u64,
    repeated_lines: u64,
    repeated_events: u64,
    time_min: Option<i64>,
    time_max: Option<i64>,
    routers: HashMap<String, (u64, u64)>,
    router_lines_not_tracked: u64,
    /// Lines that ended in CR LF.
    pub lines_ending_cr: u64,
    session_offsets: BTreeMap<(String, usize), u64>,
    with_subscriber_ref: u64,
}

fn percentile(sizes: &BTreeMap<u64, u64>, total: u64, q: f64) -> u64 {
    let target = (total as f64 * q).ceil() as u64;
    let mut seen = 0;
    for (size, count) in sizes {
        seen += count;
        if seen >= target {
            return *size;
        }
    }
    0
}

impl Stats {
    /// Records one line's size. Sizes above 64 KiB share 4 KiB buckets, keeping memory bounded.
    pub fn add_line(&mut self, length: u64, bytes_with_newline: u64) {
        let key = if length > 65_536 {
            length & !4095
        } else {
            length
        };
        *self.sizes.entry(key).or_default() += 1;
        self.bytes_read += bytes_with_newline;
        self.lines_read += 1;
    }

    fn add_router(&mut self, name: &str, parsed: bool) {
        if !self.routers.contains_key(name) {
            if self.routers.len() >= MAX_ROUTERS {
                self.router_lines_not_tracked += 1;
                return;
            }
            self.routers.insert(name.to_owned(), (0, 0));
        }
        if let Some(entry) = self.routers.get_mut(name) {
            if parsed {
                entry.0 += 1;
            } else {
                entry.1 += 1;
            }
        }
    }

    /// Records an accepted event.
    pub fn add_event(&mut self, e: &CanonicalEvent) {
        self.parsed += 1;
        *self
            .protocols
            .entry(
                e.protocol()
                    .as_str_name()
                    .trim_start_matches("PROTOCOL_")
                    .to_owned(),
            )
            .or_default() += 1;
        for flag in &e.validation_flags {
            if let Ok(flag) = ValidationFlag::try_from(*flag) {
                *self
                    .flags
                    .entry(
                        flag.as_str_name()
                            .trim_start_matches("VALIDATION_FLAG_")
                            .to_owned(),
                    )
                    .or_default() += 1;
            }
        }
        self.add_session(e);
        if e.repeat_count > 1 {
            self.repeated_lines += 1;
            self.repeated_events += u64::from(e.repeat_count);
        }
        if let Some(t) = &e.event_time_utc {
            self.time_min = Some(self.time_min.map_or(t.seconds, |m| m.min(t.seconds)));
            self.time_max = Some(self.time_max.map_or(t.seconds, |m| m.max(t.seconds)));
        }
        self.add_router(&e.syslog_tag, true);
    }

    fn add_session(&mut self, e: &CanonicalEvent) {
        if !e.subscriber_ref.is_empty() {
            self.with_subscriber_ref += 1;
        }
        let action = NatEventAction::try_from(e.nat_event_action).unwrap_or_default();
        let time = match action {
            NatEventAction::Create => e.session_start_utc.as_ref(),
            NatEventAction::Delete => e.session_end_utc.as_ref(),
            _ => return,
        };
        let (Some(time), Some(header)) = (time, e.event_time_utc.as_ref()) else {
            return;
        };
        let name = action
            .as_str_name()
            .trim_start_matches("NAT_EVENT_ACTION_")
            .to_owned();
        let range = offset_range(time.seconds.saturating_sub(header.seconds));
        *self.session_offsets.entry((name, range)).or_default() += 1;
    }

    /// Records a quarantined line. `raw` is the kept part of the line.
    pub fn add_quarantine(&mut self, q: &QuarantineRecord, raw: &[u8]) {
        self.quarantined += 1;
        let reason = q
            .reason()
            .as_str_name()
            .trim_start_matches("QUARANTINE_REASON_")
            .to_owned();
        *self.reasons.entry(reason.clone()).or_default() += 1;
        let key = (reason, line_shape(raw));
        if let Some(count) = self.shapes.get_mut(&key) {
            *count += 1;
        } else if self.shapes.len() < MAX_SHAPES {
            self.shapes.insert(key, 1);
        } else {
            self.shapes_not_tracked += 1;
        }
        if let Some(header) = std::str::from_utf8(raw).ok().and_then(parse_header) {
            self.add_router(header.tag, false);
        }
    }

    /// Records a finished file.
    pub fn finish_file(&mut self, is_minute_file: bool, bytes: u64, lines: u64) {
        self.files += 1;
        if is_minute_file {
            self.minute_files += 1;
            self.minute_bytes += bytes;
            self.minute_lines += lines;
            self.peak_minute_bytes = self.peak_minute_bytes.max(bytes);
            self.peak_minute_lines = self.peak_minute_lines.max(lines);
        }
    }

    /// Builds the report.
    #[must_use]
    pub fn finish(
        self,
        elapsed_seconds: f64,
        events_written: Option<u64>,
        quarantine_written: Option<u64>,
        stopped_at_max_lines: bool,
        stopped_at_output_limit: bool,
    ) -> Report {
        let lines = self.lines_read;
        let per_line = |n: u64| {
            if lines == 0 {
                0.0
            } else {
                n as f64 * 100.0 / lines as f64
            }
        };
        let per_second = |n: f64| {
            if elapsed_seconds > 0.0 {
                n / elapsed_seconds
            } else {
                0.0
            }
        };
        let reconciled = lines == self.parsed + self.quarantined
            && events_written.is_none_or(|n| n == self.parsed)
            && quarantine_written.is_none_or(|n| n == self.quarantined);
        let minutes = self.minute_files as f64;

        let mut quarantine_shapes: Vec<ShapeCount> = self
            .shapes
            .into_iter()
            .map(|((reason, shape), count)| ShapeCount {
                reason,
                shape,
                count,
            })
            .collect();
        quarantine_shapes.sort_by(|a, b| {
            b.count
                .cmp(&a.count)
                .then_with(|| a.reason.cmp(&b.reason))
                .then_with(|| a.shape.cmp(&b.shape))
        });
        let mut routers: Vec<RouterCount> = self
            .routers
            .into_iter()
            .map(|(router, (parsed, quarantined))| RouterCount {
                router,
                parsed,
                quarantined,
            })
            .collect();
        routers.sort_by(|a, b| {
            (b.parsed + b.quarantined)
                .cmp(&(a.parsed + a.quarantined))
                .then_with(|| a.router.cmp(&b.router))
        });
        let format_time = |seconds: Option<i64>| {
            seconds
                .and_then(|s| jiff::Timestamp::from_second(s).ok())
                .map(|t| t.to_string())
        };

        Report {
            version: env!("CARGO_PKG_VERSION").to_owned(),
            files: self.files,
            lines_read: lines,
            parsed: self.parsed,
            quarantined: self.quarantined,
            reconciled,
            stopped_at_max_lines,
            stopped_at_output_limit,
            events_written: events_written.unwrap_or(0),
            quarantine_written: quarantine_written.unwrap_or(0),
            bytes_read: self.bytes_read,
            elapsed_seconds,
            lines_per_second: per_second(lines as f64),
            mb_per_second: per_second(self.bytes_read as f64 / 1e6),
            parse_rate_percent: per_line(self.parsed),
            quarantine_rate_percent: per_line(self.quarantined),
            line_bytes: LineBytes {
                p50: percentile(&self.sizes, lines, 0.50),
                p90: percentile(&self.sizes, lines, 0.90),
                p99: percentile(&self.sizes, lines, 0.99),
                max: self.sizes.keys().next_back().copied().unwrap_or(0),
            },
            minute_files: self.minute_files,
            average_mb_per_minute_file: if minutes > 0.0 {
                self.minute_bytes as f64 / 1e6 / minutes
            } else {
                0.0
            },
            peak_mb_per_minute_file: self.peak_minute_bytes as f64 / 1e6,
            average_eps_from_minute_files: if minutes > 0.0 {
                self.minute_lines as f64 / minutes / 60.0
            } else {
                0.0
            },
            peak_eps_from_minute_files: self.peak_minute_lines as f64 / 60.0,
            protocols: self.protocols,
            flags: self.flags,
            quarantine_reasons: self.reasons,
            quarantine_shapes,
            shapes_not_tracked: self.shapes_not_tracked,
            repeated_lines: self.repeated_lines,
            repeated_events: self.repeated_events,
            event_time_min: format_time(self.time_min),
            event_time_max: format_time(self.time_max),
            distinct_routers: routers.len() as u64,
            router_lines_not_tracked: self.router_lines_not_tracked,
            routers,
            files_changed_during_read: self.files_changed,
            files_without_final_newline: self.unterminated_files,
            lines_ending_cr: self.lines_ending_cr,
            session_offsets: self
                .session_offsets
                .into_iter()
                .map(|((action, range), count)| SessionOffset {
                    action,
                    range: OFFSET_RANGES[range].1.to_owned(),
                    count,
                })
                .collect(),
            with_subscriber_ref: self.with_subscriber_ref,
        }
    }
}

impl Report {
    /// A summary with counts and masked shapes only. It holds no IPs, names or MACs.
    #[must_use]
    pub fn summary(&self) -> String {
        let mut s = String::new();
        let _ = writeln!(s, "isp-parse {}", self.version);
        let _ = writeln!(
            s,
            "files={} lines_read={} parsed={} quarantined={} reconciled={}",
            self.files, self.lines_read, self.parsed, self.quarantined, self.reconciled
        );
        let _ = writeln!(
            s,
            "parse_rate={:.4}% quarantine_rate={:.4}%",
            self.parse_rate_percent, self.quarantine_rate_percent
        );
        let _ = writeln!(
            s,
            "speed: {:.0} lines/s, {:.1} MB/s over {:.2} s",
            self.lines_per_second, self.mb_per_second, self.elapsed_seconds
        );
        let _ = writeln!(
            s,
            "line bytes: p50={} p90={} p99={} max={}",
            self.line_bytes.p50, self.line_bytes.p90, self.line_bytes.p99, self.line_bytes.max
        );
        if self.minute_files > 0 {
            let _ = writeln!(
                s,
                "minute files={} avg={:.1} MB/min peak={:.1} MB/min avg_eps={:.0} peak_eps={:.0}",
                self.minute_files,
                self.average_mb_per_minute_file,
                self.peak_mb_per_minute_file,
                self.average_eps_from_minute_files,
                self.peak_eps_from_minute_files
            );
        }
        if let (Some(first), Some(last)) = (&self.event_time_min, &self.event_time_max) {
            let _ = writeln!(s, "event time: {first} .. {last}");
        }
        let _ = writeln!(
            s,
            "routers={} repeated_lines={} repeated_events={}",
            self.distinct_routers, self.repeated_lines, self.repeated_events
        );
        let _ = writeln!(s, "protocols: {}", join(&self.protocols));
        let _ = writeln!(s, "flags: {}", join(&self.flags));
        if self.quarantined > 0 {
            let _ = writeln!(s, "quarantine reasons: {}", join(&self.quarantine_reasons));
            let _ = writeln!(s, "top quarantined shapes (values masked):");
            for shape in self.quarantine_shapes.iter().take(SHAPES_IN_SUMMARY) {
                let _ = writeln!(
                    s,
                    "  {:>10}  {}  {}",
                    shape.count, shape.reason, shape.shape
                );
            }
            if self.shapes_not_tracked > 0 {
                let _ = writeln!(s, "  shapes not tracked: {}", self.shapes_not_tracked);
            }
        }
        if !self.session_offsets.is_empty() {
            let _ = writeln!(s, "session time minus header time:");
            for offset in &self.session_offsets {
                let _ = writeln!(
                    s,
                    "  {:>10}  {:<6}  {}",
                    offset.count, offset.action, offset.range
                );
            }
        }
        if self.with_subscriber_ref > 0 {
            let _ = writeln!(
                s,
                "events with a subscriber reference: {} (values not shown)",
                self.with_subscriber_ref
            );
        }
        if self.lines_ending_cr > 0 {
            let _ = writeln!(s, "lines ending in CR LF: {}", self.lines_ending_cr);
        }
        if self.files_changed_during_read > 0 || self.files_without_final_newline > 0 {
            let _ = writeln!(
                s,
                "warnings: files_changed_during_read={} files_without_final_newline={}",
                self.files_changed_during_read, self.files_without_final_newline
            );
        }
        if self.stopped_at_max_lines {
            let _ = writeln!(s, "stopped early: --max-lines reached");
        }
        if self.stopped_at_output_limit {
            let _ = writeln!(
                s,
                "STOPPED: --max-output-mib reached; results cover only part of the input"
            );
        }
        s
    }
}

fn join(map: &BTreeMap<String, u64>) -> String {
    map.iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join(" ")
}

#[cfg(test)]
mod tests {
    use super::line_shape;

    #[test]
    fn shapes_hide_every_value() {
        let line = b"Nov 19 00:20:00 SECRET-HOST SECRET-ROUTER: SECRET-ROUTER forward: \
            in:<pppoe-secret.user.8mb > out:SECRET_VLAN, packet-mark:secretmark \
            connection-state:new,dstnat src-mac AA:BB:CC:00:11:22, proto ICMP (type 8, code 0), \
            198.51.100.7->203.0.113.9, NAT (198.51.100.7->203.0.113.1)->2001:db8::1:443, len 84";
        let shape = line_shape(line);
        for leak in [
            "SECRET", "secret", "198.51", "203.0", "AA:BB", "2001", "8mb", "84",
        ] {
            assert!(!shape.contains(leak), "{leak} in {shape}");
        }
        assert!(shape.contains("proto ICMP (type N, code N)"), "{shape}");
        assert!(shape.contains("connection-state:new,dstnat"), "{shape}");
        assert!(shape.contains("forward:"), "{shape}");
    }

    #[test]
    fn shapes_of_unusual_input() {
        assert_eq!(line_shape(b""), "<empty>");
        assert_eq!(line_shape(b"\xff\xfe"), "<invalid-utf8>");
        let no_header = line_shape(b"tail -n 20 19.log");
        assert!(no_header.starts_with("<no-header>") && !no_header.contains("19.log"));
        assert!(line_shape("x ".repeat(5000).as_bytes()).len() < 240);
    }
}
