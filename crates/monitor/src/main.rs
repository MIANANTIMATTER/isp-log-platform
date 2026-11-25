//! `isp-monitor`: the platform's own monitoring (ADR 0022).

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use kafka_io::metrics_http::{self, Endpoints, Status};
use monitor::MonitorError;
use monitor::checks::{self, DeviceInfo, Evaluator, Outcome, View};
use monitor::collector::Collector;
use monitor::rules::RulesFile;
use monitor::settings::MonitorSettings;

const USAGE: &str = "isp-monitor: the platform's own monitoring (ADR 0022)

USAGE:
  isp-monitor run  --config platform.yaml [RULES]   poll every service and the disks, until SIGTERM
  isp-monitor once --config platform.yaml [RULES]   poll once and print the result as JSON

RULES:
  --rules alert-rules.yaml   check these rules after every poll (configs/alert-rules.example.yaml)
  --inventory devices.yaml   device thresholds, severity, groups and mutes; needed by device rules

It only reads: every other service's /metrics and /ready, the space on the configured filesystems, and
its own copy of the rules and the inventory. Its own /metrics, /health and /ready are on monitor.listen.
`once` sees a single poll, so the checks that count events over a window find nothing there.

EXIT CODES:
  0 ok   1 I/O error   2 usage or config error
";

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
}

/// The rules and the devices they read.
struct Rules {
    evaluator: Evaluator,
    devices: Vec<DeviceInfo>,
}

impl Rules {
    fn load(
        config: &Path,
        rules: Option<&Path>,
        inventory: Option<&Path>,
        settings: &MonitorSettings,
    ) -> Result<Option<Self>, MonitorError> {
        let Some(rules) = rules else {
            return match inventory {
                Some(_) => Err(MonitorError::Config("--inventory needs --rules".to_owned())),
                None => Ok(None),
            };
        };
        let file = RulesFile::load(rules, &settings.notify_groups)?;
        let devices = match inventory {
            Some(path) => {
                let platform = inventory::PlatformSettings::load(config)
                    .map_err(|e| MonitorError::Config(e.to_string()))?;
                inventory::load_inventory(path, &platform)
                    .map_err(|e| MonitorError::Config(e.to_string()))?
                    .devices
                    .iter()
                    .map(DeviceInfo::from_inventory)
                    .collect()
            }
            None if file.rules.iter().any(|r| r.check.per_device()) => {
                return Err(MonitorError::Config(
                    "device rules need --inventory devices.yaml".to_owned(),
                ));
            }
            None => Vec::new(),
        };
        Ok(Some(Self {
            evaluator: Evaluator::new(file),
            devices,
        }))
    }

    fn evaluate(&mut self, collector: &Collector, now_ms: i64) -> Vec<Outcome> {
        let view = View {
            now_ms,
            store: collector.store(),
            targets: collector.targets(),
            disks: collector.disks(),
            devices: &self.devices,
        };
        self.evaluator.evaluate(&view)
    }
}

/// Logs each rule whose matching subjects changed. Alerts and their messages follow in Step 1.10b2b.
fn log_changes(outcomes: &[Outcome], last: &mut BTreeMap<String, Vec<String>>) {
    for outcome in outcomes {
        let subjects: Vec<String> = outcome.findings.iter().map(|f| f.subject.clone()).collect();
        if last.get(&outcome.rule) != Some(&subjects) {
            let shown: Vec<&str> = outcome
                .findings
                .iter()
                .take(10)
                .map(|f| f.summary.as_str())
                .collect();
            eprintln!(
                "isp-monitor: rule {} ({}) matches {}{}{}",
                outcome.rule,
                outcome.alert,
                subjects.len(),
                if shown.is_empty() { "" } else { ": " },
                shown.join("; ")
            );
            last.insert(outcome.rule.clone(), subjects);
        }
    }
}

fn once(settings: MonitorSettings, rules: Option<Rules>) -> Result<(), MonitorError> {
    let names: Vec<String> = settings.targets.iter().map(|t| t.name.clone()).collect();
    let mut collector = Collector::new(settings);
    let now = now_ms();
    collector.poll(now);
    let outcomes = rules
        .map(|mut r| r.evaluate(&collector, now))
        .unwrap_or_default();
    let rules: Vec<serde_json::Value> = outcomes
        .iter()
        .map(|o| {
            let findings: Vec<serde_json::Value> = o
                .findings
                .iter()
                .map(|f| {
                    serde_json::json!({"subject": f.subject, "severity": f.level.as_str(),
                                       "notify": f.notify, "summary": f.summary, "value": f.value})
                })
                .collect();
            serde_json::json!({"rule": o.rule, "alert": o.alert, "missing": o.missing, "findings": findings})
        })
        .collect();
    let targets: Vec<serde_json::Value> = names
        .iter()
        .filter_map(|name| collector.target(name).map(|t| (name, t)))
        .map(|(name, t)| {
            serde_json::json!({"target": name, "up": t.up, "ready": t.ready,
                               "reason": t.ready_reason, "series": t.series, "malformed": t.malformed})
        })
        .collect();
    let report =
        serde_json::json!({"targets": targets, "series": collector.store().len(), "rules": rules});
    println!(
        "{}",
        serde_json::to_string_pretty(&report)
            .map_err(|e| MonitorError::Io(format!("cannot format the report: {e}")))?
    );
    Ok(())
}

fn run(
    settings: MonitorSettings,
    mut rules: Option<Rules>,
    stop: &AtomicBool,
) -> Result<(), MonitorError> {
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
    let mut last = BTreeMap::new();
    while !stop.load(Ordering::Relaxed) {
        let started = Instant::now();
        let now = now_ms();
        collector.poll(now);
        let mut text = collector.render(true);
        if let Some(rules) = rules.as_mut() {
            let outcomes = rules.evaluate(&collector, now);
            log_changes(&outcomes, &mut last);
            text.push_str(&checks::render(&outcomes));
        }
        status.set_ready();
        *rendered.lock().unwrap_or_else(PoisonError::into_inner) = text;
        while started.elapsed() < poll && !stop.load(Ordering::Relaxed) {
            std::thread::sleep(Duration::from_millis(200));
        }
    }
    Ok(())
}

fn execute() -> Result<(), MonitorError> {
    let mut args = std::env::args().skip(1);
    let (mut command, mut config) = (None::<String>, None::<PathBuf>);
    let (mut rules, mut inventory) = (None::<PathBuf>, None::<PathBuf>);
    let value = |args: &mut std::iter::Skip<std::env::Args>, flag: &str| {
        args.next()
            .map(PathBuf::from)
            .ok_or_else(|| MonitorError::Config(format!("{flag} needs a value")))
    };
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
            "--config" => config = Some(value(&mut args, "--config")?),
            "--rules" => rules = Some(value(&mut args, "--rules")?),
            "--inventory" => inventory = Some(value(&mut args, "--inventory")?),
            "run" | "once" if command.is_none() => command = Some(arg),
            other => return Err(MonitorError::Config(format!("unknown option {other}"))),
        }
    }
    let config = config.ok_or_else(|| MonitorError::Config("--config is required".to_owned()))?;
    let settings = MonitorSettings::load(&config)?;
    let rules = Rules::load(&config, rules.as_deref(), inventory.as_deref(), &settings)?;
    match command.as_deref() {
        Some("run") => {
            let stop = Arc::new(AtomicBool::new(false));
            for signal in [signal_hook::consts::SIGTERM, signal_hook::consts::SIGINT] {
                signal_hook::flag::register(signal, stop.clone())
                    .map_err(|e| MonitorError::Io(format!("cannot handle signals: {e}")))?;
            }
            run(settings, rules, &stop)
        }
        Some("once") => once(settings, rules),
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
