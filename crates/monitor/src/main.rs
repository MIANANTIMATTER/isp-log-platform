//! `isp-monitor`: the platform's own monitoring (ADR 0022).

use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use kafka_io::metrics_http::{self, Endpoints, Status};
use monitor::MonitorError;
use monitor::alerts::{Event, Lifecycle, Message, group};
use monitor::checks::{self, DeviceInfo, Evaluator, Outcome, View};
use monitor::collector::Collector;
use monitor::control::{self, Command};
use monitor::history::{History, MAX_BACKLOG, Reload};
use monitor::mail::{Mailer, compose, started};
use monitor::notify::Notifier;
use monitor::rules::RulesFile;
use monitor::settings::MonitorSettings;
use sha2::Digest as _;

const USAGE: &str = "isp-monitor: the platform's own monitoring (ADR 0022)

USAGE:
  isp-monitor run  --config platform.yaml [RULES]   poll every service and the disks, until SIGTERM
  isp-monitor once --config platform.yaml [RULES]   poll once and print the result as JSON
  isp-monitor alerts --config platform.yaml         list the open alerts of the running monitor
  isp-monitor reload --config platform.yaml         check and apply the rules file and inventory again
  isp-monitor acknowledge --config platform.yaml --rule ID --subject S [--comment TEXT]
  isp-monitor silence --config platform.yaml --rule ID --subject S --hours N [--comment TEXT]

RULES:
  --rules alert-rules.yaml   check these rules after every poll (configs/alert-rules.example.yaml)
  --inventory devices.yaml   device thresholds, severity, groups and mutes; needed by device rules

It only reads: every other service's /metrics and /ready, the space on the configured filesystems, and
its own copy of the rules and the inventory. Its own /metrics, /health and /ready are on monitor.listen.
`once` sees a single poll, so the checks that count events over a window find nothing there.

The operator commands use monitor.control_socket. Its file mode is 0660, so its group decides who may use
them. The monitor records the caller's user id, as the kernel reports it, with every acknowledgement and
silence. The open alerts are also at GET /api/alerts on monitor.listen.

A reload (the reload command, or SIGHUP) checks the rules file and the inventory completely first. A bad
file is refused and the running rules stay. Open alerts of rules that stay carry over. Every reload is
logged and, with monitor.history, recorded in isp_monitor.rules_reloads.

EXIT CODES:
  0 ok   1 I/O error or a refused command   2 usage or config error
";

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
}

/// The rules and the devices they read.
struct Rules {
    evaluator: Evaluator,
    lifecycle: Lifecycle,
    ids: Vec<String>,
    devices: Vec<DeviceInfo>,
    history: Option<History>,
    source: Source,
    sha256: String,
    reloads: [u64; 2],
    /// `isp_inventory_info` of the loaded inventory, empty without one.
    inventory_info: String,
}

fn sha256_hex(bytes: &[u8]) -> String {
    sha2::Sha256::digest(bytes)
        .iter()
        .fold(String::with_capacity(64), |mut out, b| {
            let _ = write!(out, "{b:02x}");
            out
        })
}

/// Where the rules and the devices come from, for a reload.
struct Source {
    config: PathBuf,
    rules: PathBuf,
    inventory: Option<PathBuf>,
    groups: std::collections::BTreeSet<String>,
}

impl Source {
    /// Reads and fully checks the rules file and the inventory. Nothing changes if either is bad.
    fn read(&self) -> Result<(RulesFile, Vec<DeviceInfo>, String, String), MonitorError> {
        let text = std::fs::read(&self.rules).map_err(|e| {
            MonitorError::Config(format!("cannot read {}: {e}", self.rules.display()))
        })?;
        let file = RulesFile::load(&self.rules, &self.groups)?;
        let mut info = String::new();
        let devices = match &self.inventory {
            Some(path) => {
                let platform = inventory::PlatformSettings::load(&self.config)
                    .map_err(|e| MonitorError::Config(e.to_string()))?;
                let loaded = inventory::load_inventory(path, &platform)
                    .map_err(|e| MonitorError::Config(e.to_string()))?;
                info = inventory::metrics::inventory_info(&loaded);
                monitor::checks::monitored_devices(&loaded)
            }
            None if file.rules.iter().any(|r| r.check.per_device()) => {
                return Err(MonitorError::Config(
                    "device rules need --inventory devices.yaml".to_owned(),
                ));
            }
            None => Vec::new(),
        };
        Ok((file, devices, sha256_hex(&text), info))
    }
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
        let source = Source {
            config: config.to_owned(),
            rules: rules.to_owned(),
            inventory: inventory.map(Path::to_owned),
            groups: settings.notify_groups.clone(),
        };
        let (file, devices, sha256, inventory_info) = source.read()?;
        Ok(Some(Self {
            source,
            sha256,
            inventory_info,
            reloads: [0, 0],
            lifecycle: Lifecycle::new(&file),
            ids: file.rules.iter().map(|r| r.id.clone()).collect(),
            evaluator: Evaluator::new(file),
            devices,
            history: settings
                .history
                .clone()
                .map(|h| History::new(h, MAX_BACKLOG)),
        }))
    }

    /// The controlled reload (ADR 0022 decision 7): check the new files completely, then switch. A bad file
    /// is refused and the running rules stay. Either way it is logged and audited. Returns the answer.
    fn reload(&mut self, actor: &str, now_ms: i64) -> String {
        let (answer, reload) = match self.source.read() {
            Ok((file, devices, sha256, inventory_info)) => {
                self.inventory_info = inventory_info;
                let rules = file.rules.len();
                let (kept, dropped) = self.lifecycle.replace(&file, now_ms);
                self.ids = file.rules.iter().map(|r| r.id.clone()).collect();
                let unchanged = self.evaluator.replace(file);
                self.devices = devices;
                self.reloads[0] += 1;
                eprintln!(
                    "isp-monitor: rules reloaded by {actor}: {rules} rules ({unchanged} unchanged), {} devices, \
                     {kept} open alerts kept, {dropped} dropped",
                    self.devices.len()
                );
                self.sha256.clone_from(&sha256);
                let answer = serde_json::json!({"ok": true, "rules": rules, "unchanged_rules": unchanged,
                    "devices": self.devices.len(), "alerts_kept": kept, "alerts_dropped": dropped,
                    "sha256": sha256});
                let reload = Reload {
                    at_ms: now_ms,
                    actor: actor.to_owned(),
                    sha256: Some(sha256),
                    applied: Some((rules, kept, dropped)),
                    error: None,
                };
                (answer, reload)
            }
            Err(error) => {
                self.reloads[1] += 1;
                eprintln!(
                    "isp-monitor: rules reload by {actor} refused, the running rules stay: {error}"
                );
                let reload = Reload {
                    at_ms: now_ms,
                    actor: actor.to_owned(),
                    sha256: std::fs::read(&self.source.rules)
                        .ok()
                        .map(|text| sha256_hex(&text)),
                    applied: None,
                    error: Some(error.to_string()),
                };
                (
                    serde_json::json!({"ok": false, "error": error.to_string()}),
                    reload,
                )
            }
        };
        if let Some(history) = self.history.as_mut() {
            history.record_reload(reload);
            history.sync(&mut self.lifecycle, now_ms);
        }
        answer.to_string()
    }

    fn render_reloads(&self) -> String {
        format!(
            "isp_monitor_rules_reloads_total{{result=\"applied\"}} {}\n\
             isp_monitor_rules_reloads_total{{result=\"refused\"}} {}\n\
             isp_monitor_rules_info{{sha256=\"{}\"}} 1\n{}",
            self.reloads[0], self.reloads[1], self.sha256, self.inventory_info
        )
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

/// Logs each alert transition. A transition held back by a silence or an inhibition says so.
fn log_events(events: &[Event]) {
    for event in events {
        let a = &event.alert;
        let held = match (&a.inhibited_by, event.announce) {
            (_, true) => String::new(),
            (Some(by), false) => format!(" (inhibited by {by})"),
            (None, false) => " (not announced)".to_owned(),
        };
        eprintln!(
            "isp-monitor: {} [{}] {} {}: {}{held}",
            event.kind.as_str().to_uppercase(),
            a.level.as_str().to_uppercase(),
            a.alert,
            a.subject,
            a.summary
        );
    }
}

/// Logs the grouped messages that are due. They are sent by email from Step 1.10b4.
fn log_messages(messages: &[Message]) {
    for m in messages {
        let subjects: Vec<&str> = m
            .subjects
            .iter()
            .take(20)
            .map(|(s, _)| s.as_str())
            .collect();
        eprintln!(
            "isp-monitor: message due to {}: [{}] {} {} for {} subject(s): {}",
            m.notify.join(","),
            m.level.as_str().to_uppercase(),
            m.alert,
            m.kind.as_str(),
            m.subjects.len(),
            subjects.join(", ")
        );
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
    reload: &AtomicBool,
) -> Result<(), MonitorError> {
    let poll = settings.poll;
    let status = Arc::new(Status::default());
    let rendered = Arc::new(Mutex::new(String::new()));
    let snapshot = Arc::new(Mutex::new("{\"alerts\":[]}".to_owned()));
    let alerts = snapshot.clone();
    let (text, health, ready) = (rendered.clone(), status.clone(), status.clone());
    // Liveness allows a few slow polls. Readiness needs a poll within the last three intervals.
    let (health_limit, ready_limit) = (poll * 4 + Duration::from_secs(60), poll * 3);
    metrics_http::serve(
        settings.listen,
        Endpoints {
            metrics: Box::new(move || text.lock().unwrap_or_else(PoisonError::into_inner).clone()),
            health: Box::new(move || health.health(health_limit)),
            ready: Box::new(move || ready.readiness(ready_limit)),
            json: vec![(
                "/api/alerts",
                Box::new(move || {
                    alerts
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .clone()
                }),
            )],
        },
    )?;
    let commands = match (&settings.control_socket, rules.is_some()) {
        (Some(path), true) => Some(control::serve(path, snapshot.clone())?),
        (Some(_), false) => {
            eprintln!(
                "isp-monitor: no rules, so no alerts to act on: the control socket is not opened"
            );
            None
        }
        (None, _) => None,
    };
    let recipients = settings.recipients.clone();
    let mut mailer = settings.email.clone().map(Mailer::new);
    let mut collector = Collector::new(settings);
    // Take back the alerts that were open before a restart, before the first poll can announce them again.
    if let Some(rules) = rules.as_mut()
        && let Some(history) = rules.history.as_mut()
    {
        history.sync(&mut rules.lifecycle, now_ms());
    }
    // Every start is announced, so a crash or a watchdog restart is noticed (spec section 3.2).
    if let Some(mailer) = mailer.as_mut() {
        let host = std::fs::read_to_string("/proc/sys/kernel/hostname").unwrap_or_default();
        let (restored, history) =
            rules
                .as_ref()
                .and_then(|r| r.history.as_ref())
                .map_or((0, "not set up"), |h| {
                    (
                        h.restored_alerts,
                        if h.connected() {
                            "connected"
                        } else {
                            "unreachable, retrying"
                        },
                    )
                });
        let facts = [
            ("Host", host.trim().to_owned()),
            ("Version", env!("CARGO_PKG_VERSION").to_owned()),
            (
                "Rules",
                rules.as_ref().map_or_else(
                    || "none".to_owned(),
                    |r| {
                        format!(
                            "{} (sha256 {})",
                            r.ids.len(),
                            r.sha256.get(..12).unwrap_or_default()
                        )
                    },
                ),
            ),
            ("Open alerts taken back", restored.to_string()),
            ("History", history.to_owned()),
        ];
        let timezone = mailer.timezone().to_owned();
        let groups = mailer.start_notify().to_vec();
        mailer.enqueue(started(&groups, &recipients, &facts, now_ms(), &timezone));
    }
    let notifier = Notifier::from_env();
    let mut first = true;
    while !stop.load(Ordering::Relaxed) {
        let started = Instant::now();
        let now = now_ms();
        notifier.send("WATCHDOG=1");
        let mut pinged = Instant::now();
        collector.poll(now);
        let mut text = collector.render(true);
        if let Some(rules) = rules.as_mut() {
            let outcomes = rules.evaluate(&collector, now);
            let events = rules.lifecycle.update(now, &outcomes);
            log_events(&events);
            let messages = group(&events);
            log_messages(&messages);
            if let Some(mailer) = mailer.as_mut() {
                let timezone = mailer.timezone().to_owned();
                mailer.enqueue(
                    messages
                        .iter()
                        .filter_map(|m| compose(m, &recipients, now, &timezone)),
                );
            }
            text.push_str(&checks::render(&outcomes));
            text.push_str(&rules.lifecycle.render(&rules.ids, now));
            text.push_str(&rules.render_reloads());
            if let Some(history) = rules.history.as_mut() {
                history.record(&events);
                history.sync(&mut rules.lifecycle, now);
                history.write_samples(collector.store(), collector.targets(), now);
                text.push_str(&history.render());
            }
        }
        // Email goes out even without rules: nothing is queued then, and nothing is sent.
        let not_ready = mailer.as_mut().and_then(|mailer| {
            mailer.work();
            text.push_str(&mailer.render());
            mailer.not_ready()
        });
        match not_ready {
            Some(reason) => {
                status.beat();
                status.set_not_ready(&reason);
            }
            None => status.set_ready(),
        }
        *rendered.lock().unwrap_or_else(PoisonError::into_inner) = text;
        if first {
            // Ready once the first poll has been published.
            notifier.send("READY=1");
            first = false;
        }
        if let Some(rules) = rules.as_ref() {
            *snapshot.lock().unwrap_or_else(PoisonError::into_inner) =
                control::alerts_json(&rules.lifecycle, now);
        }
        while started.elapsed() < poll && !stop.load(Ordering::Relaxed) {
            if let Some(rules) = rules.as_mut() {
                if reload.swap(false, Ordering::Relaxed) {
                    let now = now_ms();
                    rules.reload("SIGHUP", now);
                    *snapshot.lock().unwrap_or_else(PoisonError::into_inner) =
                        control::alerts_json(&rules.lifecycle, now);
                }
                if let Some(commands) = commands.as_ref() {
                    while let Ok(command) = commands.try_recv() {
                        handle(command, rules, &snapshot);
                    }
                }
            }
            std::thread::sleep(Duration::from_millis(200));
            if pinged.elapsed() >= Duration::from_secs(5) {
                notifier.send("WATCHDOG=1");
                pinged = Instant::now();
            }
        }
    }
    notifier.send("STOPPING=1");
    Ok(())
}

/// One operator change, applied between polls. The event goes to the log and the history at once.
fn handle(command: Command, rules: &mut Rules, snapshot: &Mutex<String>) {
    let now = now_ms();
    if command.request == (control::Request::Reload {}) {
        let answer = rules.reload(&command.actor, now);
        *snapshot.lock().unwrap_or_else(PoisonError::into_inner) =
            control::alerts_json(&rules.lifecycle, now);
        let _ = command.reply.send(answer);
        return;
    }
    let (answer, event) =
        control::apply(&mut rules.lifecycle, command.request, &command.actor, now);
    if let Some(event) = event {
        log_events(std::slice::from_ref(&event));
        if let Some(history) = rules.history.as_mut() {
            history.record(std::slice::from_ref(&event));
            history.sync(&mut rules.lifecycle, now);
        }
        *snapshot.lock().unwrap_or_else(PoisonError::into_inner) =
            control::alerts_json(&rules.lifecycle, now);
    }
    let _ = command.reply.send(answer);
}

/// Runs one operator command against the running monitor and prints its answer.
fn operate(settings: &MonitorSettings, request: &serde_json::Value) -> Result<(), MonitorError> {
    let path = settings.control_socket.as_ref().ok_or_else(|| {
        MonitorError::Config("monitor.control_socket is not set in the platform config".to_owned())
    })?;
    let answer = control::call(path, request)?;
    let value: serde_json::Value = serde_json::from_str(&answer)
        .map_err(|e| MonitorError::Io(format!("unreadable answer: {e}")))?;
    println!("{}", serde_json::to_string_pretty(&value).unwrap_or(answer));
    if value.get("ok") == Some(&serde_json::Value::Bool(false)) {
        return Err(MonitorError::Io(
            "the monitor refused the command".to_owned(),
        ));
    }
    Ok(())
}

fn execute() -> Result<(), MonitorError> {
    let mut args = std::env::args().skip(1);
    let (mut command, mut config) = (None::<String>, None::<PathBuf>);
    let (mut rules, mut inventory) = (None::<PathBuf>, None::<PathBuf>);
    let (mut rule, mut subject, mut comment, mut hours) =
        (None::<String>, None::<String>, String::new(), None::<f64>);
    let text = |args: &mut std::iter::Skip<std::env::Args>, flag: &str| {
        args.next()
            .ok_or_else(|| MonitorError::Config(format!("{flag} needs a value")))
    };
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
            "--rule" => rule = Some(text(&mut args, "--rule")?),
            "--subject" => subject = Some(text(&mut args, "--subject")?),
            "--comment" => comment = text(&mut args, "--comment")?,
            "--hours" => {
                hours = Some(
                    text(&mut args, "--hours")?
                        .parse()
                        .map_err(|_| MonitorError::Config("--hours needs a number".to_owned()))?,
                );
            }
            "run" | "once" | "alerts" | "acknowledge" | "silence" | "reload"
                if command.is_none() =>
            {
                command = Some(arg);
            }
            other => return Err(MonitorError::Config(format!("unknown option {other}"))),
        }
    }
    let config = config.ok_or_else(|| MonitorError::Config("--config is required".to_owned()))?;
    let settings = MonitorSettings::load(&config)?;
    let target = |rule: Option<String>, subject: Option<String>| match (rule, subject) {
        (Some(rule), Some(subject)) => Ok((rule, subject)),
        _ => Err(MonitorError::Config(
            "--rule and --subject are required".to_owned(),
        )),
    };
    match command.as_deref() {
        Some("alerts") => return operate(&settings, &serde_json::json!({"op": "list"})),
        Some("reload") => return operate(&settings, &serde_json::json!({"op": "reload"})),
        Some("acknowledge") => {
            let (rule, subject) = target(rule, subject)?;
            return operate(
                &settings,
                &serde_json::json!({"op": "acknowledge", "rule": rule, "subject": subject, "comment": comment}),
            );
        }
        Some("silence") => {
            let (rule, subject) = target(rule, subject)?;
            let hours =
                hours.ok_or_else(|| MonitorError::Config("--hours is required".to_owned()))?;
            return operate(
                &settings,
                &serde_json::json!({"op": "silence", "rule": rule, "subject": subject,
                                    "hours": hours, "comment": comment}),
            );
        }
        _ => {}
    }
    let rules = Rules::load(&config, rules.as_deref(), inventory.as_deref(), &settings)?;
    match command.as_deref() {
        Some("run") => {
            let stop = Arc::new(AtomicBool::new(false));
            for signal in [signal_hook::consts::SIGTERM, signal_hook::consts::SIGINT] {
                signal_hook::flag::register(signal, stop.clone())
                    .map_err(|e| MonitorError::Io(format!("cannot handle signals: {e}")))?;
            }
            // SIGHUP reloads the rules (systemd's ExecReload). It no longer ends the process.
            let reload = Arc::new(AtomicBool::new(false));
            signal_hook::flag::register(signal_hook::consts::SIGHUP, reload.clone())
                .map_err(|e| MonitorError::Io(format!("cannot handle signals: {e}")))?;
            run(settings, rules, &stop, &reload)
        }
        Some("once") => once(settings, rules),
        _ => Err(MonitorError::Config(
            "expected run, once, alerts, acknowledge, silence or reload".to_owned(),
        )),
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
