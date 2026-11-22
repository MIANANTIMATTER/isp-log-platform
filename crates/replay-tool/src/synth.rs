//! A deterministic synthetic multi-router log generator.
//!
//! Every name and address is fictional: documentation ranges and `EXAMPLE-` names. The same options
//! always give the same bytes. Identical lines are generated on purpose, to test repeat handling.

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};

use crate::ReplayError;

/// Most routers one run can simulate.
pub const MAX_ROUTERS: u32 = 64;
/// Most lines one run can generate.
pub const MAX_LINES: u64 = 100_000_000;
const MAX_MINUTES: u32 = 60;
const MAX_REPEAT_RUN: u64 = 8;
/// One router carries most traffic, as measured on the real sample.
const BUSY_ROUTER_PERCENT: u64 = 83;
/// The name used for lines from a router that is not in the inventory.
pub const UNKNOWN_ROUTER: &str = "EXAMPLE-UNKNOWN";

/// Generator settings.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SynthOptions {
    /// New or empty output directory.
    pub out: PathBuf,
    /// Random seed.
    pub seed: u64,
    /// Number of routers, named `EXAMPLE-R1` and so on.
    pub routers: u32,
    /// Total lines.
    pub lines: u64,
    /// Minutes the lines are spread over.
    pub minutes: u32,
    /// Percent of lines that start a run of identical lines.
    pub repeat_percent: u8,
    /// Lines from a router that is not in the inventory.
    pub unknown_lines: u64,
}

/// What was generated.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SynthReport {
    /// Total lines.
    pub lines: u64,
    /// Total bytes, line ends included.
    pub bytes: u64,
    /// Lines that repeat the line before them.
    pub identical_followers: u64,
    /// Lines per router name.
    pub per_router: BTreeMap<String, u64>,
}

impl SynthReport {
    /// The report as JSON.
    #[must_use]
    pub fn to_json(&self) -> serde_json::Value {
        serde_json::json!({
            "lines": self.lines,
            "bytes": self.bytes,
            "identical_followers": self.identical_followers,
            "per_router": self.per_router,
        })
    }
}

/// xorshift64*: small, stable and good enough for test traffic.
struct Random(u64);

impl Random {
    fn new(seed: u64) -> Self {
        Self(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1)
    }

    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    fn below(&mut self, limit: u64) -> u64 {
        self.next() % limit.max(1)
    }
}

fn pick_router(random: &mut Random, routers: u32) -> u32 {
    if routers <= 1 || random.below(100) < BUSY_ROUTER_PERCENT {
        return 1;
    }
    2 + u32::try_from(random.below(u64::from(routers - 1))).unwrap_or(0)
}

fn nat_line(random: &mut Random, router: &str, minute: u32, second: u64) -> String {
    let subscriber = random.below(50_000);
    let source_port = 1024 + random.below(60_000);
    let nat_port = 1024 + random.below(60_000);
    let nat = 1 + random.below(14);
    let destination = 1 + random.below(254);
    let (protocol, port) = if random.below(4) == 0 {
        ("TCP (SYN)", 443)
    } else {
        ("UDP", 53)
    };
    let inside = format!(
        "10.{}.{}.{}",
        100 + subscriber % 8,
        (subscriber >> 3) % 256,
        1 + (subscriber >> 11) % 254
    );
    format!(
        "Nov 19 00:{minute:02}:{second:02} EXAMPLE-RELAY {router}: {router} forward: \
         in:<pppoe-syn{subscriber:05}> out:ether1, connection-state:new,snat proto {protocol}, \
         {inside}:{source_port}->198.51.100.{destination}:{port}, \
         NAT ({inside}:{source_port}->203.0.113.{nat}:{nat_port})->198.51.100.{destination}:{port}, \
         len {}\n",
        60 + random.below(1400)
    )
}

fn validate(options: &SynthOptions) -> Result<(), ReplayError> {
    let usage = |m: String| Err(ReplayError::Usage(m));
    if options.routers == 0 || options.routers > MAX_ROUTERS {
        return usage(format!("--routers must be 1 to {MAX_ROUTERS}"));
    }
    if options.lines == 0 || options.lines > MAX_LINES {
        return usage(format!("--lines must be 1 to {MAX_LINES}"));
    }
    if options.minutes == 0 || options.minutes > MAX_MINUTES {
        return usage(format!("--minutes must be 1 to {MAX_MINUTES}"));
    }
    if options.repeat_percent > 100 {
        return usage("--repeat-percent must be 0 to 100".to_owned());
    }
    if options.unknown_lines > options.lines {
        return usage("--unknown-lines cannot exceed --lines".to_owned());
    }
    Ok(())
}

fn refuse_non_empty(out: &Path) -> Result<(), ReplayError> {
    if out.exists() {
        let mut entries =
            fs::read_dir(out).map_err(|e| ReplayError::Io(format!("{}: {e}", out.display())))?;
        if entries.next().is_some() {
            return Err(ReplayError::Refused(format!(
                "{} is not empty",
                out.display()
            )));
        }
    }
    Ok(())
}

/// Writes `YYYY/MM/DD/HH/MM.log` files and a `manifest.json` next to them.
///
/// # Errors
/// Fails on invalid options, a non-empty directory or a write error.
pub fn generate(options: &SynthOptions) -> Result<SynthReport, ReplayError> {
    validate(options)?;
    refuse_non_empty(&options.out)?;
    let write_failed = |path: &Path, e: std::io::Error| {
        ReplayError::Io(format!("cannot write {}: {e}", path.display()))
    };
    let directory = options.out.join("2026/11/19/00");
    fs::create_dir_all(&directory).map_err(|e| write_failed(&directory, e))?;

    let mut random = Random::new(options.seed);
    let mut report = SynthReport::default();
    let per_minute = options.lines / u64::from(options.minutes);
    let mut remainder = options.lines % u64::from(options.minutes);
    let unknown_every = options
        .lines
        .checked_div(options.unknown_lines)
        .unwrap_or(u64::MAX);
    let mut unknown_left = options.unknown_lines;
    let mut produced = 0u64;

    for minute in 0..options.minutes {
        let path = directory.join(format!("{minute:02}.log"));
        let file = File::create_new(&path).map_err(|e| write_failed(&path, e))?;
        let mut writer = BufWriter::new(file);
        let extra = u64::from(remainder > 0);
        remainder = remainder.saturating_sub(1);
        let quota = per_minute + extra;
        let mut written = 0u64;
        while written < quota {
            let second = written * 60 / quota.max(1);
            let unknown = unknown_left > 0 && produced.is_multiple_of(unknown_every);
            let name = if unknown {
                unknown_left -= 1;
                UNKNOWN_ROUTER.to_owned()
            } else {
                format!("EXAMPLE-R{}", pick_router(&mut random, options.routers))
            };
            let line = nat_line(&mut random, &name, minute, second);
            let run = if random.below(100) < u64::from(options.repeat_percent) {
                2 + random.below(MAX_REPEAT_RUN - 1)
            } else {
                1
            }
            .min(quota - written);
            for index in 0..run {
                writer
                    .write_all(line.as_bytes())
                    .map_err(|e| write_failed(&path, e))?;
                report.bytes += line.len() as u64;
                if index > 0 {
                    report.identical_followers += 1;
                }
            }
            *report.per_router.entry(name).or_insert(0) += run;
            written += run;
            produced += run;
        }
        writer.flush().map_err(|e| write_failed(&path, e))?;
    }
    report.lines = produced;
    let manifest = options.out.join("manifest.json");
    fs::write(&manifest, format!("{:#}\n", report.to_json()))
        .map_err(|e| write_failed(&manifest, e))?;
    Ok(report)
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;

    fn options(name: &str) -> SynthOptions {
        let out = Path::new(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../target/tmp/replay-tool"
        ))
        .join("synth")
        .join(name);
        if out.exists() {
            fs::remove_dir_all(&out).expect("clean");
        }
        SynthOptions {
            out,
            seed: 7,
            routers: 5,
            lines: 5000,
            minutes: 2,
            repeat_percent: 10,
            unknown_lines: 20,
        }
    }

    fn all_text(out: &Path) -> String {
        ["00.log", "01.log"]
            .iter()
            .map(|f| fs::read_to_string(out.join("2026/11/19/00").join(f)).expect("read"))
            .collect()
    }

    #[test]
    fn counts_are_exact() {
        let o = options("counts");
        let r = generate(&o).expect("generate");
        let text = all_text(&o.out);
        assert_eq!(r.lines, 5000);
        assert_eq!(text.lines().count(), 5000);
        assert_eq!(r.bytes, text.len() as u64);
        assert_eq!(r.per_router.values().sum::<u64>(), 5000);
        assert!(r.identical_followers > 0);
        assert!(r.per_router.get(UNKNOWN_ROUTER).copied().unwrap_or(0) >= 20);
    }

    #[test]
    fn the_same_seed_gives_the_same_bytes() {
        let (a, b) = (options("seed-a"), options("seed-b"));
        generate(&a).expect("a");
        generate(&b).expect("b");
        assert_eq!(all_text(&a.out), all_text(&b.out));
    }

    #[test]
    fn lines_parse_as_syslog_with_the_router_as_tag() {
        let o = options("parse");
        generate(&o).expect("generate");
        for line in all_text(&o.out).lines() {
            let header = parser_core::envelope::parse_header(line).expect("header");
            assert!(header.tag.starts_with("EXAMPLE-"), "{line}");
        }
    }

    #[test]
    fn a_non_empty_directory_is_refused() {
        let o = options("refuse");
        generate(&o).expect("first");
        assert!(matches!(generate(&o), Err(ReplayError::Refused(_))));
    }

    #[test]
    fn invalid_options_are_rejected() {
        for change in [
            |o: &mut SynthOptions| o.routers = 0,
            |o: &mut SynthOptions| o.lines = 0,
            |o: &mut SynthOptions| o.minutes = 61,
            |o: &mut SynthOptions| o.repeat_percent = 101,
            |o: &mut SynthOptions| o.unknown_lines = o.lines + 1,
        ] {
            let mut o = options("invalid");
            change(&mut o);
            assert!(matches!(generate(&o), Err(ReplayError::Usage(_))));
        }
    }
}
