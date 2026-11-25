//! `isp-monitor`: the platform's own monitoring (ADR 0022).

use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use kafka_io::metrics_http::{self, Endpoints, Status};
use monitor::MonitorError;
use monitor::collector::Collector;
use monitor::settings::MonitorSettings;

const USAGE: &str = "isp-monitor: the platform's own monitoring (ADR 0022)

USAGE:
  isp-monitor run  --config platform.yaml   poll every service and the disks, until SIGTERM
  isp-monitor once --config platform.yaml   poll once and print the result as JSON

It only reads: every other service's /metrics and /ready, and the space on the configured filesystems.
Its own /metrics, /health and /ready are on monitor.listen.

EXIT CODES:
  0 ok   1 I/O error   2 usage or config error
";

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
}

fn once(settings: MonitorSettings) -> Result<(), MonitorError> {
    let names: Vec<String> = settings.targets.iter().map(|t| t.name.clone()).collect();
    let mut collector = Collector::new(settings);
    collector.poll(now_ms());
    let targets: Vec<serde_json::Value> = names
        .iter()
        .filter_map(|name| collector.target(name).map(|t| (name, t)))
        .map(|(name, t)| {
            serde_json::json!({"target": name, "up": t.up, "ready": t.ready,
                               "reason": t.ready_reason, "series": t.series, "malformed": t.malformed})
        })
        .collect();
    let report = serde_json::json!({"targets": targets, "series": collector.store().len()});
    println!(
        "{}",
        serde_json::to_string_pretty(&report)
            .map_err(|e| MonitorError::Io(format!("cannot format the report: {e}")))?
    );
    Ok(())
}

fn run(settings: MonitorSettings, stop: &AtomicBool) -> Result<(), MonitorError> {
    let poll = settings.poll;
    let status = Arc::new(Status::default());
    let rendered = Arc::new(Mutex::new(String::new()));
    let (text, health, ready) = (rendered.clone(), status.clone(), status.clone());
    // Liveness allows a few slow polls. Readiness needs a poll within the last three intervals.
    let (health_limit, ready_limit) = (poll * 4 + Duration::from_secs(60), poll * 3);
    metrics_http::serve(
        settings.listen,
        Endpoints {
            metrics: Box::new(move || text.lock().unwrap_or_else(PoisonError::into_inner).clone()),
            health: Box::new(move || health.health(health_limit)),
            ready: Box::new(move || ready.readiness(ready_limit)),
        },
    )?;
    let mut collector = Collector::new(settings);
    while !stop.load(Ordering::Relaxed) {
        let started = Instant::now();
        collector.poll(now_ms());
        status.set_ready();
        *rendered.lock().unwrap_or_else(PoisonError::into_inner) = collector.render(true);
        while started.elapsed() < poll && !stop.load(Ordering::Relaxed) {
            std::thread::sleep(Duration::from_millis(200));
        }
    }
    Ok(())
}

fn execute() -> Result<(), MonitorError> {
    let mut args = std::env::args().skip(1);
    let (mut command, mut config) = (None::<String>, None::<PathBuf>);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "-h" | "--help" => {
                print!("{USAGE}");
                return Ok(());
            }
            "-V" | "--version" => {
                println!("isp-monitor {}", env!("CARGO_PKG_VERSION"));
                return Ok(());
            }
            "--config" => {
                config = Some(
                    args.next()
                        .ok_or_else(|| MonitorError::Config("--config needs a value".to_owned()))?
                        .into(),
                );
            }
            "run" | "once" if command.is_none() => command = Some(arg),
            other => return Err(MonitorError::Config(format!("unknown option {other}"))),
        }
    }
    let config = config.ok_or_else(|| MonitorError::Config("--config is required".to_owned()))?;
    let settings = MonitorSettings::load(&config)?;
    match command.as_deref() {
        Some("run") => {
            let stop = Arc::new(AtomicBool::new(false));
            for signal in [signal_hook::consts::SIGTERM, signal_hook::consts::SIGINT] {
                signal_hook::flag::register(signal, stop.clone())
                    .map_err(|e| MonitorError::Io(format!("cannot handle signals: {e}")))?;
            }
            run(settings, &stop)
        }
        Some("once") => once(settings),
        _ => Err(MonitorError::Config("expected run or once".to_owned())),
    }
}

fn main() -> ExitCode {
    match execute() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("error: {error}\n\nRun isp-monitor --help for usage.");
            ExitCode::from(error.exit_code())
        }
    }
}
