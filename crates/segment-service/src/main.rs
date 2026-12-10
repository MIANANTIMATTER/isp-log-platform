//! `isp-segment-writer`: normalized.events to catalogued Parquet segments (ADR 0021).

use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use segment_service::ServiceError;
use segment_service::reconcile::reconcile;
use segment_service::service::run;
use segment_service::verify_raw::verify_raw;

#[cfg(feature = "mimalloc")]
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

const USAGE: &str = "isp-segment-writer: writes catalogued segments and reconciles the pipeline

USAGE:
  isp-segment-writer run --config platform.yaml [--shard N]
  isp-segment-writer quarantine-store --config platform.yaml
  isp-segment-writer quarantine-replay --config platform.yaml --reason <REASON> [--device <id>]
      --limit <n> --actor <name>
  isp-segment-writer reconcile --config platform.yaml [--inventory devices.yaml]
      [--input <archive file or dir>]... [--rsyslog-stats file] [--require-reconciled]
  isp-segment-writer reconcile-range --config platform.yaml --from YYYY-MM-DDTHH:MM --to YYYY-MM-DDTHH:MM
      --archive-root dir [--rsyslog-stats file] [--require-reconciled]
  isp-segment-writer verify-raw --config platform.yaml --archive-root dir [--sample N] [--event-type T] [--require-pass]

`run` stops cleanly on SIGTERM or SIGINT. `quarantine-store` keeps quarantine.events durably under
storage.quarantine_root, with catalog rows (ADR 0023), and also stops on SIGTERM.
`quarantine-replay` sends stored originals of a replayable reason through the worker again after a parser or
inventory fix, exactly once and resumably, at most 100000 per run, and prints counts only. `reconcile-range`
checks the archive minute files from --from up to --to (exclusive, in worker.archive_timezone) against the
segments, the quarantine store and what is still queued, also after Kafka retention (ADR 0024).
`reconcile`, `reconcile-range` and `verify-raw` are read-only and print counts as JSON, never log content.

EXIT CODES:
  0 ok   1 I/O, broker or database error   2 usage or config error   4 did not reconcile or verify
";

#[derive(Default)]
struct Args {
    command: String,
    config: Option<PathBuf>,
    inventory: Option<PathBuf>,
    inputs: Vec<PathBuf>,
    stats: Option<PathBuf>,
    archive_root: Option<PathBuf>,
    shard: u32,
    sample: u64,
    event_type: Option<String>,
    require: bool,
    reason: Option<String>,
    device: Option<String>,
    limit: Option<i64>,
    actor: Option<String>,
    test_crash_after_send: bool,
    from: Option<String>,
    to: Option<String>,
}

fn parse() -> Result<Option<Args>, ServiceError> {
    let mut it = std::env::args_os().skip(1);
    let mut args = Args {
        sample: 10_000,
        ..Args::default()
    };
    while let Some(flag) = it.next() {
        let flag = flag.to_string_lossy().into_owned();
        let mut value = || {
            it.next()
                .ok_or_else(|| ServiceError::Config(format!("{flag} needs a value")))
        };
        match flag.as_str() {
            "-h" | "--help" => {
                print!("{USAGE}");
                return Ok(None);
            }
            "-V" | "--version" => {
                println!("isp-segment-writer {}", env!("CARGO_PKG_VERSION"));
                return Ok(None);
            }
            "--config" => args.config = Some(value()?.into()),
            "--inventory" => args.inventory = Some(value()?.into()),
            "--input" => args.inputs.push(value()?.into()),
            "--rsyslog-stats" => args.stats = Some(value()?.into()),
            "--archive-root" => args.archive_root = Some(value()?.into()),
            "--shard" => {
                args.shard = value()?
                    .to_string_lossy()
                    .parse()
                    .map_err(|_| ServiceError::Config("--shard needs a number".to_owned()))?;
            }
            "--sample" => {
                args.sample = value()?
                    .to_string_lossy()
                    .parse()
                    .map_err(|_| ServiceError::Config("--sample needs a number".to_owned()))?;
            }
            "--event-type" => args.event_type = Some(value()?.to_string_lossy().into_owned()),
            "--require-reconciled" | "--require-pass" => args.require = true,
            "--reason" => args.reason = Some(value()?.to_string_lossy().into_owned()),
            "--device" => args.device = Some(value()?.to_string_lossy().into_owned()),
            "--actor" => args.actor = Some(value()?.to_string_lossy().into_owned()),
            "--limit" => {
                args.limit = Some(
                    value()?
                        .to_string_lossy()
                        .parse()
                        .map_err(|_| ServiceError::Config("--limit needs a number".to_owned()))?,
                );
            }
            "--test-crash-after-send" => args.test_crash_after_send = true,
            "--from" => args.from = Some(value()?.to_string_lossy().into_owned()),
            "--to" => args.to = Some(value()?.to_string_lossy().into_owned()),
            "run" | "reconcile" | "reconcile-range" | "verify-raw" | "quarantine-store"
            | "quarantine-replay"
                if args.command.is_empty() =>
            {
                args.command = flag;
            }
            other => return Err(ServiceError::Config(format!("unknown option {other}"))),
        }
    }
    Ok(Some(args))
}

fn print(value: &impl serde::Serialize) -> Result<(), ServiceError> {
    let text = serde_json::to_string_pretty(value)
        .map_err(|e| ServiceError::Io(format!("cannot format the report: {e}")))?;
    println!("{text}");
    Ok(())
}

fn execute(args: Args) -> Result<(), ServiceError> {
    let config = args
        .config
        .ok_or_else(|| ServiceError::Config("--config is required".to_owned()))?;
    match args.command.as_str() {
        "run" => {
            let stop = Arc::new(AtomicBool::new(false));
            for signal in [signal_hook::consts::SIGTERM, signal_hook::consts::SIGINT] {
                signal_hook::flag::register(signal, stop.clone())
                    .map_err(|e| ServiceError::Io(format!("cannot handle signals: {e}")))?;
            }
            run(&config, args.shard, &stop)
        }
        "quarantine-store" => {
            let stop = Arc::new(AtomicBool::new(false));
            for signal in [signal_hook::consts::SIGTERM, signal_hook::consts::SIGINT] {
                signal_hook::flag::register(signal, stop.clone())
                    .map_err(|e| ServiceError::Io(format!("cannot handle signals: {e}")))?;
            }
            segment_service::quarantine_store::run(&config, &stop)
        }
        "quarantine-replay" => {
            let options = segment_service::quarantine_replay::ReplayOptions {
                reason: args
                    .reason
                    .ok_or_else(|| ServiceError::Config("--reason is required".to_owned()))?,
                device: args.device,
                limit: args
                    .limit
                    .ok_or_else(|| ServiceError::Config("--limit is required".to_owned()))?,
                actor: args
                    .actor
                    .ok_or_else(|| ServiceError::Config("--actor is required".to_owned()))?,
                test_crash_after_send: args.test_crash_after_send,
            };
            print(&segment_service::quarantine_replay::replay(
                &config, &options,
            )?)
        }
        "reconcile" => {
            let report = reconcile(
                &config,
                args.inventory.as_deref(),
                &args.inputs,
                args.stats.as_deref(),
            )?;
            print(&report)?;
            if args.require && !report.reconciled {
                return Err(ServiceError::Mismatch(format!(
                    "the pipeline did not reconcile: {} internal mismatches, {} archive lines unexplained",
                    report.unexplained,
                    report.archive_unexplained.unwrap_or(0)
                )));
            }
            Ok(())
        }
        "reconcile-range" => {
            let options = segment_service::reconcile_range::RangeOptions {
                from: args
                    .from
                    .ok_or_else(|| ServiceError::Config("--from is required".to_owned()))?,
                to: args
                    .to
                    .ok_or_else(|| ServiceError::Config("--to is required".to_owned()))?,
                archive_root: args
                    .archive_root
                    .ok_or_else(|| ServiceError::Config("--archive-root is required".to_owned()))?,
                rsyslog_stats: args.stats,
            };
            let report = segment_service::reconcile_range::reconcile_range(&config, &options)?;
            print(&report)?;
            if args.require && !report.reconciled {
                return Err(ServiceError::Mismatch(format!(
                    "the range did not reconcile: {} lines missing, {} extra outputs, unexplained {}",
                    report.missing_lines,
                    report.extra_outputs,
                    report
                        .archive_unexplained
                        .map_or_else(|| "unknown".to_owned(), |u| u.to_string())
                )));
            }
            Ok(())
        }
        "verify-raw" => {
            let root: &Path = args
                .archive_root
                .as_deref()
                .ok_or_else(|| ServiceError::Config("--archive-root is required".to_owned()))?;
            let report = verify_raw(&config, root, args.sample, args.event_type.as_deref())?;
            print(&report)?;
            if args.require && !report.passed {
                return Err(ServiceError::Mismatch(format!(
                    "{} of {} sampled rows were not retrieved exactly",
                    report.sampled - report.exact_matches,
                    report.sampled
                )));
            }
            Ok(())
        }
        _ => Err(ServiceError::Config(
            "expected run, quarantine-store, quarantine-replay, reconcile, reconcile-range or verify-raw"
                .to_owned(),
        )),
    }
}

fn main() -> ExitCode {
    let args = match parse() {
        Ok(Some(args)) => args,
        Ok(None) => return ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("error: {error}\n\nRun isp-segment-writer --help for usage.");
            return ExitCode::from(error.exit_code());
        }
    };
    match execute(args) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("error: {error}");
            ExitCode::from(error.exit_code())
        }
    }
}
