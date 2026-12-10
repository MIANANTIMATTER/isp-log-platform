//! `isp-parse`: an offline, read-only parser used to measure real log files.
//!
//! It never modifies its input, never overwrites a file, refuses to write inside the log archive,
//! bounds memory per line and total output, and accounts for every line:
//! `lines_read = parsed + quarantined`.

#![deny(unsafe_code, clippy::unwrap_used, clippy::expect_used, clippy::panic)]

pub mod args;
pub mod input;
pub mod inventory;
pub mod output;
pub mod report;

use std::fmt;
use std::io::Write;
use std::path::Path;
use std::time::{Instant, SystemTime};

use ::inventory::DeviceMetrics;
use jiff::tz::TimeZone;
use parser_bng::BngParser;
use parser_core::admission::{AdmissionLimits, AdmissionMode};
use parser_core::{
    IngestContext, ParseOutcome, ParserLimits, ParserRegistry, process_admitted, process_oversized,
    process_record,
};
use parser_mikrotik::MikrotikParser;
use pbjson_types::Timestamp;

use crate::args::{Args, Mode};
use crate::input::{LineReader, archive_path, collect_files, minute_receive_time, open_read_only};
use crate::inventory::{FileDirectory, Scope};
use crate::output::{Budget, JsonlWriter, check_outputs, create_private};
use crate::report::{Report, Stats};

/// Collector id recorded on offline runs.
const COLLECTOR_ID: &str = "isp-parse";

/// A failure, mapped to a process exit code.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CliError {
    /// I/O failure.
    Io(String),
    /// Invalid arguments.
    Usage(String),
    /// Invalid inventory.
    Config(String),
    /// Output budget exhausted.
    OutputLimit(String),
    /// Counts did not reconcile.
    Reconciliation(String),
}

impl CliError {
    /// Process exit code.
    #[must_use]
    pub fn exit_code(&self) -> u8 {
        match self {
            Self::Io(_) => 1,
            Self::Usage(_) | Self::Config(_) => 2,
            Self::OutputLimit(_) => 3,
            Self::Reconciliation(_) => 4,
        }
    }
}

impl fmt::Display for CliError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(m)
            | Self::Usage(m)
            | Self::Config(m)
            | Self::OutputLimit(m)
            | Self::Reconciliation(m) => f.write_str(m),
        }
    }
}

impl std::error::Error for CliError {}

fn admission_limits(args: &Args) -> AdmissionLimits {
    AdmissionLimits {
        mode: args.admission.unwrap_or(AdmissionMode::Enforce),
        late_window_seconds: args.late_window_seconds,
    }
}

fn directory(args: &Args) -> Result<FileDirectory, CliError> {
    match &args.mode {
        Mode::Measure { timezone, vendor } => FileDirectory::measure(timezone, *vendor),
        Mode::Device {
            inventory,
            device_id,
        } => FileDirectory::load(inventory, Scope::Device(device_id), admission_limits(args)),
        Mode::Tenant {
            inventory,
            tenant_id,
        } => FileDirectory::load(inventory, Scope::Tenant(tenant_id), admission_limits(args)),
    }
}

fn receive_time(path: &Path, args: &Args, zone: &TimeZone) -> Result<Timestamp, CliError> {
    let time = match (args.receive_time, archive_path(path)) {
        (Some(time), _) => time,
        (None, Some(archive)) => minute_receive_time(archive.minute, zone)?,
        (None, None) => {
            return Err(CliError::Usage(format!(
                "{} is not in the YYYY/MM/DD/HH/MM.log layout; pass --receive-time",
                path.display()
            )));
        }
    };
    Ok(Timestamp {
        seconds: time.as_second(),
        nanos: time.subsec_nanosecond(),
    })
}

/// Why processing stopped before the end of the input.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Stop {
    MaxLines,
    OutputLimit,
}

struct Pipeline<'a> {
    args: &'a Args,
    directory: &'a FileDirectory,
    registry: &'a ParserRegistry,
    limits: ParserLimits,
    admission: Option<AdmissionLimits>,
    metrics: Option<DeviceMetrics>,
    events: Option<JsonlWriter>,
    quarantine: Option<JsonlWriter>,
    budget: Budget,
    stats: Stats,
}

impl Pipeline<'_> {
    fn process_file(&mut self, path: &Path, zone: &TimeZone) -> Result<Option<Stop>, CliError> {
        let receive = receive_time(path, self.args, zone)?;
        let file = open_read_only(path)
            .map_err(|e| CliError::Io(format!("cannot open {}: {e}", path.display())))?;
        let before = file
            .metadata()
            .map_err(|e| CliError::Io(format!("cannot read {}: {e}", path.display())))?;
        let snapshot_len = before.len();
        let snapshot_modified: Option<SystemTime> = before.modified().ok();
        let stream = format!("file:{}", path.display());
        let keep = self
            .limits
            .max_message_bytes
            .max(self.limits.quarantine_payload_limit_bytes);
        let mut reader = LineReader::new(&file, snapshot_len, keep);

        let (mut file_bytes, mut file_lines) = (0u64, 0u64);
        let mut stop = None;
        let mut unterminated = false;
        loop {
            if self
                .args
                .max_lines
                .is_some_and(|max| self.stats.lines_read >= max)
            {
                stop = Some(Stop::MaxLines);
                break;
            }
            let Some(info) = reader
                .next_line()
                .map_err(|e| CliError::Io(format!("cannot read {}: {e}", path.display())))?
            else {
                break;
            };
            unterminated = !info.terminated;
            let mut raw = reader.line();
            // A sample copied through Windows ends its lines in CR LF. Counted always; dropped only on request.
            if info.terminated && raw.last() == Some(&b'\r') && raw.len() as u64 == info.total_len {
                self.stats.lines_ending_cr += 1;
                if self.args.strip_cr {
                    raw = &raw[..raw.len() - 1];
                }
            }
            let ingest = IngestContext {
                stream: &stream,
                position: info.offset,
                receive_time_utc: receive,
                source_address: self.directory.source_for(raw),
                collector_id: COLLECTOR_ID,
            };
            let outcome = if info.total_len > self.limits.max_message_bytes as u64 {
                process_oversized(raw, info.total_len, &ingest, self.directory, &self.limits)
            } else if let Some(admission) = &self.admission {
                process_admitted(
                    raw,
                    &ingest,
                    self.directory,
                    self.registry,
                    &self.limits,
                    admission,
                )
            } else {
                process_record(raw, &ingest, self.directory, self.registry, &self.limits)
            };
            let written = match &outcome {
                ParseOutcome::Event(e) => match &mut self.events {
                    Some(w) => w.write(e.as_ref(), &mut self.budget),
                    None => Ok(()),
                },
                ParseOutcome::Quarantine(q) => match &mut self.quarantine {
                    Some(w) => w.write(q.as_ref(), &mut self.budget),
                    None => Ok(()),
                },
            };
            match written {
                Ok(()) => {}
                Err(CliError::OutputLimit(_)) => {
                    stop = Some(Stop::OutputLimit);
                    break;
                }
                Err(e) => return Err(e),
            }
            // Counted only after the record is safely handled, so the totals always reconcile.
            if let Some(metrics) = &self.metrics {
                metrics.observe(&outcome, &ingest);
            }
            let with_newline = info.total_len + u64::from(info.terminated);
            self.stats.add_line(info.total_len, with_newline);
            match &outcome {
                ParseOutcome::Event(e) => self.stats.add_event(e),
                ParseOutcome::Quarantine(q) => self.stats.add_quarantine(q, raw),
            }
            file_bytes += with_newline;
            file_lines += 1;
        }

        if stop.is_none() {
            if unterminated {
                self.stats.unterminated_files += 1;
            }
            let after = file
                .metadata()
                .map_err(|e| CliError::Io(format!("cannot read {}: {e}", path.display())))?;
            if after.len() != snapshot_len || after.modified().ok() != snapshot_modified {
                self.stats.files_changed += 1;
            }
        }
        self.stats
            .finish_file(archive_path(path).is_some(), file_bytes, file_lines);
        Ok(stop)
    }
}

/// Runs the tool.
///
/// # Errors
/// Fails on invalid arguments, I/O errors, or if the counts do not reconcile.
pub fn run(args: &Args) -> Result<Report, CliError> {
    let directory = directory(args)?;
    let mut registry = ParserRegistry::new();
    for parser in [
        Box::new(MikrotikParser) as Box<dyn parser_core::Parser>,
        Box::new(BngParser),
    ] {
        registry
            .register(parser)
            .map_err(|e| CliError::Config(e.to_string()))?;
    }
    let zone = TimeZone::get(&args.archive_timezone)
        .map_err(|_| CliError::Usage("unknown archive timezone".to_owned()))?;
    let files = collect_files(&args.inputs)?;

    let outputs: Vec<&Path> = [&args.out, &args.quarantine, &args.report, &args.metrics_out]
        .into_iter()
        .filter_map(|p| p.as_deref())
        .collect();
    check_outputs(&outputs, &files)?;
    for file in &files {
        if args.receive_time.is_none() && archive_path(file).is_none() {
            return Err(CliError::Usage(format!(
                "{} is not in the YYYY/MM/DD/HH/MM.log layout; pass --receive-time",
                file.display()
            )));
        }
    }

    let limits = ParserLimits {
        max_message_bytes: args.max_message_bytes,
        quarantine_payload_limit_bytes: args.max_message_bytes,
        allowed_lateness_seconds: args.allowed_lateness_seconds,
    };
    let report_file = args.report.as_deref().map(create_private).transpose()?;
    let metrics_file = args
        .metrics_out
        .as_deref()
        .map(create_private)
        .transpose()?;
    let metrics = args
        .metrics_out
        .as_ref()
        .and(directory.snapshot())
        .map(DeviceMetrics::new);
    let events = args.out.as_deref().map(JsonlWriter::create).transpose()?;
    let quarantine = args
        .quarantine
        .as_deref()
        .map(JsonlWriter::create)
        .transpose()?;
    let mut pipeline = Pipeline {
        args,
        directory: &directory,
        registry: &registry,
        limits,
        admission: args.admission.map(|_| admission_limits(args)),
        metrics,
        events,
        quarantine,
        budget: Budget {
            remaining: args.max_output_bytes,
        },
        stats: Stats::default(),
    };

    let started = Instant::now();
    let mut stop = None;
    for file in &files {
        stop = pipeline.process_file(file, &zone)?;
        if stop.is_some() {
            break;
        }
    }
    let Pipeline {
        events,
        quarantine,
        stats,
        metrics,
        ..
    } = pipeline;
    let events_written = events.map(JsonlWriter::finish).transpose()?;
    let quarantine_written = quarantine.map(JsonlWriter::finish).transpose()?;
    let elapsed = started.elapsed().as_secs_f64();
    let report = stats.finish(
        elapsed,
        events_written,
        quarantine_written,
        stop == Some(Stop::MaxLines),
        stop == Some(Stop::OutputLimit),
    );

    if let (Some(mut file), Some(metrics)) = (metrics_file, metrics) {
        file.write_all(metrics.render(jiff::Timestamp::now()).as_bytes())
            .and_then(|()| file.sync_all())
            .map_err(|e| CliError::Io(format!("cannot write the metrics: {e}")))?;
    }

    if let Some(mut file) = report_file {
        let json = serde_json::to_vec_pretty(&report)
            .map_err(|e| CliError::Io(format!("cannot serialize the report: {e}")))?;
        file.write_all(&json)
            .and_then(|()| file.write_all(b"\n"))
            .and_then(|()| file.sync_all())
            .map_err(|e| CliError::Io(format!("cannot write the report: {e}")))?;
    }
    Ok(report)
}
