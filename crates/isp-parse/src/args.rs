//! Command-line arguments.

use std::ffi::OsString;
use std::path::PathBuf;

use jiff::tz::TimeZone;
use parser_core::admission::AdmissionMode;

use crate::CliError;

/// Help text.
pub const USAGE: &str = "\
isp-parse: offline, read-only parser for measuring real log files

USAGE:
  Measure without an inventory (counts only, unless --out/--quarantine are given):
    isp-parse --measure [--vendor bng] --input <file-or-dir> [--input ...] [--report report.json]

  One router per file:
    isp-parse --device <id> --input <file> --out events.jsonl --quarantine q.jsonl

  Minute files that mix routers (each line is resolved by its router name):
    isp-parse --tenant <id> --input <file-or-dir> --out events.jsonl --quarantine q.jsonl

OPTIONS:
  --inventory <path>           Device inventory [default: configs/devices.yaml]
  --timezone <iana>            Router clock zone for --measure [default: Asia/Karachi]
  --vendor <mikrotik|bng>      Parser for --measure [default: mikrotik]
  --strip-cr                   With --measure: drop a CR before each LF (a sample copied through Windows;
                               archive lines never end in CR). Lines ending in CR are counted either way.
  --archive-timezone <iana>    Zone of YYYY/MM/DD/HH/MM.log paths [default: Asia/Karachi]
  --receive-time <rfc3339>     Receive time for files outside the archive layout
  --report <path>              Write the full JSON report (contains router names)
  --max-lines <n>              Stop after n lines
  --max-output-mib <n>         Cap on all output files together [default: 1024]
  --max-message-bytes <n>      Longest accepted line [default: 8192]
  --allowed-lateness-seconds <n>  Flag lines later than this [default: 300]
  --admission <monitor|enforce>   Also apply the NAT pool, range and clock checks (needs an inventory)
  --late-window-seconds <n>       Oldest accepted line with --admission [default: 86400]
  --metrics-out <path>            Write per-device metrics (contains router names; needs an inventory)
  -h, --help                   Show this help
  -V, --version                Show the version

SAFETY:
  Input files are opened read-only. Output files must not already exist, are created with
  mode 0600, and are refused inside the log archive. Output can contain real subscriber data.

EXIT CODES:
  0 ok   1 I/O error   2 usage or config error   3 output limit reached   4 counts did not reconcile
";

/// The parser `--measure` uses.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MeasureVendor {
    /// `mikrotik-firewall-nat`.
    Mikrotik,
    /// `bng-nat-session` (ADR 0033).
    Bng,
}

/// How routers are identified.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Mode {
    /// No inventory; every line is treated as coming from one synthetic device.
    Measure {
        /// Router clock zone.
        timezone: String,
        /// Parser.
        vendor: MeasureVendor,
    },
    /// All lines belong to one inventory device.
    Device {
        /// Inventory path.
        inventory: PathBuf,
        /// Device id.
        device_id: String,
    },
    /// Lines are resolved by router name within one tenant.
    Tenant {
        /// Inventory path.
        inventory: PathBuf,
        /// Tenant id.
        tenant_id: String,
    },
}

/// Parsed arguments.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Args {
    /// Device resolution mode.
    pub mode: Mode,
    /// Files or directories to read.
    pub inputs: Vec<PathBuf>,
    /// Events output (JSON lines).
    pub out: Option<PathBuf>,
    /// Quarantine output (JSON lines).
    pub quarantine: Option<PathBuf>,
    /// JSON report output.
    pub report: Option<PathBuf>,
    /// Receive time for files outside the archive layout.
    pub receive_time: Option<jiff::Timestamp>,
    /// Zone of archive paths.
    pub archive_timezone: String,
    /// Stop after this many lines.
    pub max_lines: Option<u64>,
    /// Cap on all output files together, in bytes.
    pub max_output_bytes: u64,
    /// Longest accepted line.
    pub max_message_bytes: usize,
    /// Lateness flag threshold.
    pub allowed_lateness_seconds: i64,
    /// Content admission, if requested.
    pub admission: Option<AdmissionMode>,
    /// Oldest accepted line with `admission`.
    pub late_window_seconds: i64,
    /// Per-device metrics output.
    pub metrics_out: Option<PathBuf>,
    /// Drop a CR before each LF (`--measure` only).
    pub strip_cr: bool,
}

/// What the command line asks for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Command {
    /// Run the parser.
    Run(Box<Args>),
    /// Show help.
    Help,
    /// Show the version.
    Version,
}

fn usage(message: impl Into<String>) -> CliError {
    CliError::Usage(message.into())
}

fn value(it: &mut impl Iterator<Item = OsString>, flag: &str) -> Result<OsString, CliError> {
    it.next()
        .ok_or_else(|| usage(format!("{flag} needs a value")))
}

fn text(it: &mut impl Iterator<Item = OsString>, flag: &str) -> Result<String, CliError> {
    value(it, flag)?
        .into_string()
        .map_err(|_| usage(format!("{flag} value is not valid UTF-8")))
}

fn number<T: std::str::FromStr>(
    it: &mut impl Iterator<Item = OsString>,
    flag: &str,
) -> Result<T, CliError> {
    text(it, flag)?
        .parse()
        .map_err(|_| usage(format!("{flag} needs a valid number")))
}

fn check_zone(name: &str, flag: &str) -> Result<(), CliError> {
    TimeZone::get(name)
        .map(|_| ())
        .map_err(|_| usage(format!("{flag}: unknown timezone {name}")))
}

/// Parses the arguments after the program name.
///
/// # Errors
/// Returns a usage error for invalid or conflicting arguments.
pub fn parse(mut it: impl Iterator<Item = OsString>) -> Result<Command, CliError> {
    let mut measure = false;
    let (mut device, mut tenant, mut inventory) = (None, None, None);
    let mut inputs = Vec::new();
    let (mut out, mut quarantine, mut report) = (None, None, None);
    let mut receive_time = None;
    let mut timezone = None;
    let mut archive_timezone = "Asia/Karachi".to_owned();
    let mut max_lines = None;
    let mut max_output_mib: u64 = 1024;
    let mut max_message_bytes: usize = 8192;
    let mut allowed_lateness_seconds: i64 = 300;
    let mut admission = None;
    let mut late_window_seconds: i64 = 86_400;
    let mut metrics_out = None;
    let mut vendor = None;
    let mut strip_cr = false;

    while let Some(arg) = it.next() {
        let flag = arg
            .to_str()
            .ok_or_else(|| usage("arguments must be valid UTF-8"))?;
        match flag {
            "-h" | "--help" => return Ok(Command::Help),
            "-V" | "--version" => return Ok(Command::Version),
            "--measure" => measure = true,
            "--device" => device = Some(text(&mut it, flag)?),
            "--tenant" => tenant = Some(text(&mut it, flag)?),
            "--inventory" => inventory = Some(PathBuf::from(value(&mut it, flag)?)),
            "--input" => inputs.push(PathBuf::from(value(&mut it, flag)?)),
            "--out" => out = Some(PathBuf::from(value(&mut it, flag)?)),
            "--quarantine" => quarantine = Some(PathBuf::from(value(&mut it, flag)?)),
            "--report" => report = Some(PathBuf::from(value(&mut it, flag)?)),
            "--timezone" => timezone = Some(text(&mut it, flag)?),
            "--archive-timezone" => archive_timezone = text(&mut it, flag)?,
            "--receive-time" => {
                let raw = text(&mut it, flag)?;
                receive_time =
                    Some(raw.parse::<jiff::Timestamp>().map_err(|_| {
                        usage("--receive-time needs an RFC 3339 time with an offset")
                    })?);
            }
            "--max-lines" => max_lines = Some(number::<u64>(&mut it, flag)?),
            "--max-output-mib" => max_output_mib = number(&mut it, flag)?,
            "--max-message-bytes" => max_message_bytes = number(&mut it, flag)?,
            "--allowed-lateness-seconds" => allowed_lateness_seconds = number(&mut it, flag)?,
            "--admission" => {
                admission = Some(match text(&mut it, flag)?.as_str() {
                    "monitor" => AdmissionMode::Monitor,
                    "enforce" => AdmissionMode::Enforce,
                    _ => return Err(usage("--admission must be monitor or enforce")),
                });
            }
            "--late-window-seconds" => late_window_seconds = number(&mut it, flag)?,
            "--metrics-out" => metrics_out = Some(PathBuf::from(value(&mut it, flag)?)),
            "--vendor" => {
                vendor = Some(match text(&mut it, flag)?.as_str() {
                    "mikrotik" => MeasureVendor::Mikrotik,
                    "bng" => MeasureVendor::Bng,
                    _ => return Err(usage("--vendor must be mikrotik or bng")),
                });
            }
            "--strip-cr" => strip_cr = true,
            other => return Err(usage(format!("unknown argument: {other}"))),
        }
    }

    if inputs.is_empty() {
        return Err(usage("at least one --input is required"));
    }
    if !(1024..=1_048_576).contains(&max_message_bytes) {
        return Err(usage(
            "--max-message-bytes must be between 1024 and 1048576",
        ));
    }
    if !(0..=31_536_000).contains(&allowed_lateness_seconds) {
        return Err(usage("--allowed-lateness-seconds is out of range"));
    }
    if max_output_mib == 0 || max_output_mib > 1_048_576 {
        return Err(usage("--max-output-mib must be between 1 and 1048576"));
    }
    if !(0..=2_592_000).contains(&late_window_seconds) {
        return Err(usage("--late-window-seconds is out of range"));
    }
    if measure && (admission.is_some() || metrics_out.is_some()) {
        return Err(usage(
            "--admission and --metrics-out need an inventory (--device or --tenant)",
        ));
    }
    check_zone(&archive_timezone, "--archive-timezone")?;

    let selected = u8::from(measure) + u8::from(device.is_some()) + u8::from(tenant.is_some());
    if selected != 1 {
        return Err(usage("choose exactly one of --measure, --device, --tenant"));
    }
    let mode = if measure {
        if inventory.is_some() {
            return Err(usage("--inventory cannot be used with --measure"));
        }
        let timezone = timezone.unwrap_or_else(|| "Asia/Karachi".to_owned());
        check_zone(&timezone, "--timezone")?;
        Mode::Measure {
            timezone,
            vendor: vendor.unwrap_or(MeasureVendor::Mikrotik),
        }
    } else {
        if vendor.is_some() || strip_cr {
            return Err(usage(
                "--vendor and --strip-cr are only for --measure; the inventory sets each device's parser",
            ));
        }
        if timezone.is_some() {
            return Err(usage(
                "--timezone is only for --measure; the inventory sets each device's zone",
            ));
        }
        if out.is_none() || quarantine.is_none() {
            return Err(usage("--device and --tenant need --out and --quarantine"));
        }
        let inventory = inventory.unwrap_or_else(|| PathBuf::from("configs/devices.yaml"));
        match (device, tenant) {
            (Some(device_id), None) => Mode::Device {
                inventory,
                device_id,
            },
            (None, Some(tenant_id)) => Mode::Tenant {
                inventory,
                tenant_id,
            },
            _ => return Err(usage("choose exactly one of --device, --tenant")),
        }
    };

    Ok(Command::Run(Box::new(Args {
        mode,
        inputs,
        out,
        quarantine,
        report,
        receive_time,
        archive_timezone,
        max_lines,
        max_output_bytes: max_output_mib * 1024 * 1024,
        max_message_bytes,
        allowed_lateness_seconds,
        admission,
        late_window_seconds,
        metrics_out,
        strip_cr,
    })))
}
