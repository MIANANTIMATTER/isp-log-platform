//! `isp-segment`: writes an events file to segments and reports the real compression ratio.

use std::ffi::OsString;
use std::fmt::Write as _;
use std::fs::{self, File, OpenOptions};
use std::io::{BufRead, BufReader, Read, Write as _};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::time::Instant;

use common::canonical::v1::CanonicalEvent;
use serde::Serialize;

use crate::manifest::{list_manifests, verify_segment};
use crate::{SegmentConfig, SegmentError, SegmentWriter, WriteSummary};

/// Help text.
pub const USAGE: &str = "\
isp-segment: write canonical events to Parquet + Zstd segments and measure compression

USAGE:
  isp-segment --input events.jsonl --out-dir <new-or-empty-dir> [options]

OPTIONS:
  --window-minutes <1|5|15>       Event-time window [default: 5]
  --target-file-mib <n>           Rotate files at this size [default: 384]
  --max-file-mib <n>              Largest file size [default: 512]
  --zstd-level <1-22>             Compression level [default: 3]
  --allowed-lateness-seconds <n>  Keep a window open this long [default: 300]
  --max-batch-events <n>          Rows per sorted row group [default: 50000]
  --data-page-rows <n>            Rows per data page at most, 128-100000 [default: 1024]
  --max-output-mib <n>            Cap on all output [default: 102400]
  --writer-id <id>                Writer id in file names [default: w1]
  --report <path>                 Write the full JSON report
  -h, --help                      Show this help
  -V, --version                   Show the version

SAFETY:
  The input is only read. The output directory must be new or empty and is refused inside a
  YYYY/MM/DD log archive. Files are private (0600). Segments can contain real subscriber data.

EXIT CODES:
  0 ok   1 I/O error   2 usage error   3 output limit reached   4 verification failed
  5 invalid input
";

/// Longest accepted JSON line.
const MAX_JSON_LINE_BYTES: u64 = 1 << 20;
const COLUMNS_IN_SUMMARY: usize = 10;

/// Parsed arguments.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Args {
    /// Events file.
    pub input: PathBuf,
    /// Writer settings.
    pub config: SegmentConfig,
    /// JSON report path.
    pub report: Option<PathBuf>,
}

/// What the command line asks for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Command {
    /// Write segments.
    Run(Box<Args>),
    /// Show help.
    Help,
    /// Show the version.
    Version,
}

fn usage(message: impl Into<String>) -> SegmentError {
    SegmentError::Usage(message.into())
}

fn value(it: &mut impl Iterator<Item = OsString>, flag: &str) -> Result<OsString, SegmentError> {
    it.next()
        .ok_or_else(|| usage(format!("{flag} needs a value")))
}

fn number<T: std::str::FromStr>(
    it: &mut impl Iterator<Item = OsString>,
    flag: &str,
) -> Result<T, SegmentError> {
    value(it, flag)?
        .to_str()
        .and_then(|text| text.parse().ok())
        .ok_or_else(|| usage(format!("{flag} needs a valid number")))
}

/// Parses the arguments after the program name.
///
/// # Errors
/// Returns a usage error for invalid arguments.
pub fn parse(mut it: impl Iterator<Item = OsString>) -> Result<Command, SegmentError> {
    let (mut input, mut out_dir, mut report) = (None, None, None);
    let mut defaults = SegmentConfig::new(PathBuf::new());
    let mut target_mib: u64 = 384;
    let mut max_mib: u64 = 512;
    let mut output_mib: u64 = 102_400;
    while let Some(arg) = it.next() {
        let flag = arg
            .to_str()
            .ok_or_else(|| usage("arguments must be valid UTF-8"))?;
        match flag {
            "-h" | "--help" => return Ok(Command::Help),
            "-V" | "--version" => return Ok(Command::Version),
            "--input" => input = Some(PathBuf::from(value(&mut it, flag)?)),
            "--out-dir" => out_dir = Some(PathBuf::from(value(&mut it, flag)?)),
            "--report" => report = Some(PathBuf::from(value(&mut it, flag)?)),
            "--window-minutes" => defaults.window_minutes = number(&mut it, flag)?,
            "--target-file-mib" => target_mib = number(&mut it, flag)?,
            "--max-file-mib" => max_mib = number(&mut it, flag)?,
            "--zstd-level" => defaults.zstd_level = number(&mut it, flag)?,
            "--allowed-lateness-seconds" => {
                defaults.allowed_lateness_seconds = number(&mut it, flag)?;
            }
            "--max-batch-events" => defaults.max_batch_events = number(&mut it, flag)?,
            "--data-page-rows" => defaults.data_page_rows = number(&mut it, flag)?,
            "--max-output-mib" => output_mib = number(&mut it, flag)?,
            "--writer-id" => {
                defaults.writer_id = value(&mut it, flag)?
                    .into_string()
                    .map_err(|_| usage("--writer-id must be valid UTF-8"))?;
            }
            other => return Err(usage(format!("unknown argument: {other}"))),
        }
    }
    let input = input.ok_or_else(|| usage("--input is required"))?;
    let out_dir = out_dir.ok_or_else(|| usage("--out-dir is required"))?;
    if !(1..=4096).contains(&target_mib) || !(1..=8192).contains(&max_mib) {
        return Err(usage("file sizes are out of range"));
    }
    if output_mib == 0 || output_mib > 104_857_600 {
        return Err(usage("--max-output-mib is out of range"));
    }
    if !(1..=2_000_000).contains(&defaults.max_batch_events) {
        return Err(usage("--max-batch-events is out of range"));
    }
    defaults.out_dir = out_dir;
    defaults.target_file_bytes = target_mib * 1024 * 1024;
    defaults.max_file_bytes = max_mib * 1024 * 1024;
    defaults.max_total_bytes = output_mib * 1024 * 1024;
    // One batch must always fit between the target and the maximum.
    let room = defaults
        .max_file_bytes
        .saturating_sub(defaults.target_file_bytes);
    if room == 0 {
        return Err(usage(
            "--max-file-mib must be larger than --target-file-mib",
        ));
    }
    defaults.max_batch_bytes = usize::try_from(room.min(64 * 1024 * 1024))
        .map_err(|_| usage("batch size is out of range"))?;
    defaults.max_buffered_bytes = defaults.max_buffered_bytes.max(defaults.max_batch_bytes);
    Ok(Command::Run(Box::new(Args {
        input,
        config: defaults,
        report,
    })))
}

/// The result of a run.
#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct Report {
    /// Tool version.
    pub version: String,
    /// Events read from the input.
    pub events_read: u64,
    /// True if every event read is in a published, verified segment.
    pub reconciled: bool,
    /// Segments verified again after writing.
    pub segments_verified: u64,
    /// Bytes of the input JSON file.
    pub input_json_bytes: u64,
    /// Processing time, including verification.
    pub elapsed_seconds: f64,
    /// Rows per second.
    pub rows_per_second: f64,
    /// Raw log bytes per second, in decimal MB.
    pub raw_mb_per_second: f64,
    /// Raw log size divided by Parquet size.
    pub compression_ratio: f64,
    /// The same ratio if `raw_message` were kept only in the external archive.
    pub compression_ratio_without_raw_message: f64,
    /// Compressed bytes of the `raw_message` column.
    pub raw_message_column_bytes: u64,
    /// Writer results.
    pub summary: WriteSummary,
}

impl Report {
    /// A summary holding sizes and column names only, so it is safe to share.
    #[must_use]
    pub fn text(&self) -> String {
        let mb = |bytes: u64| bytes as f64 / 1e6;
        let s = &self.summary;
        let mut out = String::new();
        let _ = writeln!(out, "isp-segment {}", self.version);
        let _ = writeln!(
            out,
            "events_read={} rows_written={} late_rows={} reconciled={}",
            self.events_read, s.rows_written, s.late_rows, self.reconciled
        );
        let _ = writeln!(
            out,
            "segments={} late_segments={} row_groups={} verified={}",
            s.segments, s.late_segments, s.row_groups, self.segments_verified
        );
        let average = s.parquet_bytes.checked_div(s.segments).unwrap_or(0);
        let _ = writeln!(
            out,
            "file size: min={:.2} MB avg={:.2} MB max={:.2} MB",
            mb(s.file_bytes_min),
            mb(average),
            mb(s.file_bytes_max)
        );
        let _ = writeln!(
            out,
            "raw log: {:.2} MB   parquet: {:.2} MB",
            mb(s.raw_log_bytes),
            mb(s.parquet_bytes)
        );
        let _ = writeln!(
            out,
            "compression: {:.2}:1 with raw_message, {:.2}:1 without raw_message",
            self.compression_ratio, self.compression_ratio_without_raw_message
        );
        let share = if s.parquet_bytes > 0 {
            self.raw_message_column_bytes as f64 * 100.0 / s.parquet_bytes as f64
        } else {
            0.0
        };
        let _ = writeln!(
            out,
            "raw_message column: {:.2} MB ({share:.1}% of parquet)",
            mb(self.raw_message_column_bytes)
        );
        let _ = writeln!(
            out,
            "speed: {:.0} rows/s, {:.1} MB/s of raw log over {:.2} s",
            self.rows_per_second, self.raw_mb_per_second, self.elapsed_seconds
        );
        let mut columns: Vec<(&String, &u64)> = s.column_bytes.iter().collect();
        columns.sort_by(|a, b| b.1.cmp(a.1).then_with(|| a.0.cmp(b.0)));
        let _ = writeln!(out, "largest columns:");
        for (name, bytes) in columns.into_iter().take(COLUMNS_IN_SUMMARY) {
            let _ = writeln!(out, "  {:>10.3} MB  {name}", mb(*bytes));
        }
        out
    }
}

/// True if `dir` directly holds a `YYYY/MM` tree, as the rsyslog archive does.
fn looks_like_log_archive(dir: &Path) -> bool {
    let Ok(entries) = fs::read_dir(dir) else {
        return false;
    };
    entries.flatten().take(4096).any(|year| {
        let name = year.file_name();
        let is_year = name.to_str().is_some_and(|n| {
            n.len() == 4 && n.starts_with("20") && n.bytes().all(|b| b.is_ascii_digit())
        });
        is_year
            && year.path().is_dir()
            && fs::read_dir(year.path()).is_ok_and(|months| {
                months.flatten().take(32).any(|month| {
                    let m = month.file_name();
                    m.to_str()
                        .is_some_and(|m| m.len() == 2 && matches!(m.parse::<u8>(), Ok(1..=12)))
                        && month.path().is_dir()
                })
            })
    })
}

/// The output directory must be new or empty, and outside any log archive.
fn check_out_dir(out_dir: &Path, input: &Path) -> Result<(), SegmentError> {
    let resolved_input = fs::canonicalize(input)
        .map_err(|e| SegmentError::Io(format!("cannot open input {}: {e}", input.display())))?;
    if fs::metadata(&resolved_input).map(|m| m.is_file()).ok() != Some(true) {
        return Err(usage("--input must be a regular file"));
    }

    // Resolve the deepest existing ancestor, so symlinks cannot lead into the archive.
    let mut existing = out_dir;
    if existing.as_os_str().is_empty() {
        return Err(usage("--out-dir must not be empty"));
    }
    while fs::symlink_metadata(existing).is_err() {
        existing = match existing.parent() {
            Some(parent) if !parent.as_os_str().is_empty() => parent,
            _ => Path::new("."),
        };
    }
    let resolved = fs::canonicalize(existing)
        .map_err(|e| SegmentError::Io(format!("cannot use output {}: {e}", existing.display())))?;
    for ancestor in resolved.ancestors() {
        if looks_like_log_archive(ancestor) {
            return Err(usage(format!(
                "--out-dir is inside what looks like a log archive ({}); refusing to write there",
                ancestor.display()
            )));
        }
    }
    if existing == out_dir {
        if !resolved.is_dir() {
            return Err(usage("--out-dir exists and is not a directory"));
        }
        let mut entries = fs::read_dir(&resolved)
            .map_err(|e| SegmentError::Io(format!("cannot list output: {e}")))?;
        if entries.next().is_some() {
            return Err(usage(
                "--out-dir is not empty; use a new directory so results are not mixed",
            ));
        }
    }
    Ok(())
}

fn process_input(input: &Path, writer: &mut SegmentWriter) -> Result<(u64, u64), SegmentError> {
    let file = File::open(input)
        .map_err(|e| SegmentError::Io(format!("cannot open {}: {e}", input.display())))?;
    let mut reader = BufReader::with_capacity(1 << 20, file);
    let mut line = Vec::with_capacity(8192);
    let (mut events, mut bytes, mut number) = (0u64, 0u64, 0u64);
    loop {
        line.clear();
        let read = (&mut reader)
            .take(MAX_JSON_LINE_BYTES + 1)
            .read_until(b'\n', &mut line)
            .map_err(|e| SegmentError::Io(format!("cannot read {}: {e}", input.display())))?;
        if read == 0 {
            break;
        }
        number += 1;
        bytes += read as u64;
        if line.len() as u64 > MAX_JSON_LINE_BYTES {
            return Err(SegmentError::InvalidEvent(format!(
                "line {number} is longer than {MAX_JSON_LINE_BYTES} bytes"
            )));
        }
        // The parser error can quote the input, so it is not included in the message.
        let event: CanonicalEvent = serde_json::from_slice(&line).map_err(|_| {
            SegmentError::InvalidEvent(format!("line {number} is not a canonical event"))
        })?;
        writer.push(event).map_err(|e| match e {
            SegmentError::InvalidEvent(m) => {
                SegmentError::InvalidEvent(format!("line {number}: {m}"))
            }
            other => other,
        })?;
        events += 1;
    }
    Ok((events, bytes))
}

/// Runs the tool.
///
/// # Errors
/// Fails on invalid arguments or input, I/O errors, or failed verification.
pub fn run(args: &Args) -> Result<Report, SegmentError> {
    check_out_dir(&args.config.out_dir, &args.input)?;
    let report_file = args
        .report
        .as_deref()
        .map(|path| {
            OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(path)
                .map_err(|e| SegmentError::Io(format!("cannot create {}: {e}", path.display())))
        })
        .transpose()?;

    let started = Instant::now();
    let mut writer = SegmentWriter::new(args.config.clone())?;
    let (events_read, input_json_bytes) = match process_input(&args.input, &mut writer) {
        Ok(counts) => counts,
        Err(error) => {
            writer.abort();
            return Err(error);
        }
    };
    let summary = writer.finish()?;

    // Verify what is on disk, independently of what the writer believes it wrote.
    let manifests = list_manifests(&args.config.out_dir)?;
    let mut verified_rows = 0;
    for manifest in &manifests {
        verified_rows += verify_segment(manifest)?.row_count;
    }
    let elapsed = started.elapsed().as_secs_f64();
    let raw_column = summary
        .column_bytes
        .get("raw_message")
        .copied()
        .unwrap_or(0);
    let ratio = |stored: u64| {
        if stored > 0 {
            summary.raw_log_bytes as f64 / stored as f64
        } else {
            0.0
        }
    };
    let per_second = |value: f64| {
        if elapsed > 0.0 { value / elapsed } else { 0.0 }
    };
    let report = Report {
        version: env!("CARGO_PKG_VERSION").to_owned(),
        events_read,
        reconciled: events_read == summary.rows_written && events_read == verified_rows,
        segments_verified: manifests.len() as u64,
        input_json_bytes,
        elapsed_seconds: elapsed,
        rows_per_second: per_second(summary.rows_written as f64),
        raw_mb_per_second: per_second(summary.raw_log_bytes as f64 / 1e6),
        compression_ratio: ratio(summary.parquet_bytes),
        compression_ratio_without_raw_message: ratio(
            summary.parquet_bytes.saturating_sub(raw_column),
        ),
        raw_message_column_bytes: raw_column,
        summary,
    };
    if let Some(mut file) = report_file {
        let json = serde_json::to_vec_pretty(&report)
            .map_err(|e| SegmentError::Format(format!("cannot serialize the report: {e}")))?;
        file.write_all(&json)
            .and_then(|()| file.write_all(b"\n"))
            .and_then(|()| file.sync_all())
            .map_err(|e| SegmentError::Io(format!("cannot write the report: {e}")))?;
    }
    Ok(report)
}
