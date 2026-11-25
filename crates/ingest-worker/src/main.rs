//! `isp-ingest-worker`: raw.syslog to normalized.events and quarantine.events (ADR 0021).

use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use ingest_worker::{WorkerError, bench, run};

#[cfg(feature = "mimalloc")]
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

const USAGE: &str =
    "isp-ingest-worker: parses raw.syslog into canonical events or quarantine records

USAGE:
  isp-ingest-worker run --config platform.yaml --inventory devices.yaml
  isp-ingest-worker bench --input file.log --inventory devices.yaml [--threads N] [--rounds N]

`run` commits output and offsets in one Kafka transaction and stops cleanly on SIGTERM or SIGINT.
`bench` measures the processing path offline and prints counts only.

EXIT CODES:
  0 ok   1 I/O or broker error   2 usage or config error
";

#[derive(Default)]
struct Args {
    command: String,
    config: Option<PathBuf>,
    inventory: Option<PathBuf>,
    input: Option<PathBuf>,
    threads: usize,
    rounds: usize,
}

fn parse() -> Result<Option<Args>, WorkerError> {
    let mut it = std::env::args_os().skip(1);
    let mut args = Args {
        threads: 1,
        rounds: 1,
        ..Args::default()
    };
    while let Some(flag) = it.next() {
        let flag = flag.to_string_lossy().into_owned();
        let mut value = || {
            it.next()
                .ok_or_else(|| WorkerError::Config(format!("{flag} needs a value")))
        };
        let number = |text: std::ffi::OsString| {
            text.to_string_lossy()
                .parse::<usize>()
                .map_err(|_| WorkerError::Config("expected a number".to_owned()))
        };
        match flag.as_str() {
            "-h" | "--help" => {
                print!("{USAGE}");
                return Ok(None);
            }
            "-V" | "--version" => {
                println!("isp-ingest-worker {}", env!("CARGO_PKG_VERSION"));
                return Ok(None);
            }
            "--config" => args.config = Some(value()?.into()),
            "--inventory" => args.inventory = Some(value()?.into()),
            "--input" => args.input = Some(value()?.into()),
            "--threads" => args.threads = number(value()?)?,
            "--rounds" => args.rounds = number(value()?)?,
            "run" | "bench" if args.command.is_empty() => args.command = flag,
            other => return Err(WorkerError::Config(format!("unknown option {other}"))),
        }
    }
    Ok(Some(args))
}

fn required(value: Option<PathBuf>, name: &str) -> Result<PathBuf, WorkerError> {
    value.ok_or_else(|| WorkerError::Config(format!("{name} is required")))
}

fn execute(args: Args) -> Result<(), WorkerError> {
    let inventory = required(args.inventory, "--inventory")?;
    match args.command.as_str() {
        "run" => {
            let config = required(args.config, "--config")?;
            let stop = Arc::new(AtomicBool::new(false));
            for signal in [signal_hook::consts::SIGTERM, signal_hook::consts::SIGINT] {
                signal_hook::flag::register(signal, stop.clone())
                    .map_err(|e| WorkerError::Io(format!("cannot handle signals: {e}")))?;
            }
            run::run(&config, &inventory, &stop)
        }
        "bench" => {
            let input = required(args.input, "--input")?;
            let r = bench::run(&input, &inventory, args.threads, args.rounds)?;
            println!(
                "lines={} events={} quarantined={} seconds={:.3} lines_per_second={:.0} peak_rss_mib={:.1}",
                r.lines,
                r.events,
                r.quarantined,
                r.seconds,
                r.lines as f64 / r.seconds.max(1e-9),
                r.peak_rss_kib as f64 / 1024.0
            );
            Ok(())
        }
        _ => Err(WorkerError::Config("expected run or bench".to_owned())),
    }
}

fn main() -> ExitCode {
    let args = match parse() {
        Ok(Some(args)) => args,
        Ok(None) => return ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("error: {error}\n\nRun isp-ingest-worker --help for usage.");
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
