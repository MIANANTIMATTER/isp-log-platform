//! Alert history in PostgreSQL (Step 1.10b3a, ADR 0022 decision 6, migration 4).
//!
//! - Every transition goes to `isp_monitor.alert_events`, which is append-only.
//! - The open alerts go to `isp_monitor.open_alerts`, so a restarted monitor takes them back
//!   ([`crate::alerts::Lifecycle::restore`]) and announces nothing twice.
//! - The database is never in the way of monitoring. While it is unreachable, which is exactly when
//!   `PipelineDown` fires for the writers, events wait in a bounded queue. The oldest are dropped and counted
//!   once the queue is full. Every call is bounded in time, and a failed connection is retried every
//!   `RETRY` at most.

use std::collections::VecDeque;
use std::fmt::Write as _;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::time::{Duration, Instant};

use postgres::{Client, NoTls};

use crate::alerts::{Acknowledgement, Alert, Event, Lifecycle, Silence, State};
use crate::checks::Level;
use crate::settings::HistorySettings;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(2);
const RETRY: Duration = Duration::from_secs(10);
const SESSION_LIMITS: &str = "SET statement_timeout = '5s'; SET lock_timeout = '2s'; \
                              SET idle_in_transaction_session_timeout = '10s';";
const MAX_PASSWORD_BYTES: u64 = 1024;
/// Events held while the database is unreachable.
pub const MAX_BACKLOG: usize = 10_000;

/// Cuts `text` to at most `max` characters, so a row never breaks a length check.
fn clip(text: &str, max: usize) -> String {
    text.chars().take(max).collect()
}

fn level(text: &str) -> Level {
    if text == "warning" {
        Level::Warning
    } else {
        Level::Critical
    }
}

/// What changes the stored open alerts. Summaries change every poll and are left out.
fn signature(alerts: &[&Alert]) -> String {
    let mut out = String::new();
    for a in alerts {
        let _ = write!(
            out,
            "{}|{}|{}|{:?}|{:?}|{:?}|{:?};",
            a.rule,
            a.subject,
            a.state.as_str(),
            a.since_ms,
            a.announced_ms,
            a.acknowledged.as_ref().map(|x| x.at_ms),
            a.silenced.as_ref().map(|x| x.until_ms)
        );
    }
    out
}

fn read_password(path: &Path) -> Result<String, String> {
    let unreadable = |e: std::io::Error| format!("cannot read {}: {e}", path.display());
    let meta = std::fs::metadata(path).map_err(unreadable)?;
    if !meta.is_file() || meta.len() > MAX_PASSWORD_BYTES || meta.permissions().mode() & 0o007 != 0
    {
        return Err(format!(
            "{} must be a small file with no access for others",
            path.display()
        ));
    }
    let text = std::fs::read_to_string(path).map_err(unreadable)?;
    let password = text.trim_end_matches(['\r', '\n']).to_owned();
    if password.is_empty() {
        return Err(format!("{} is empty", path.display()));
    }
    Ok(password)
}

/// The history writer.
pub struct History {
    settings: HistorySettings,
    client: Option<Client>,
    next_try: Option<Instant>,
    backlog: VecDeque<Event>,
    max_backlog: usize,
    restored: bool,
    written_signature: Option<String>,
    /// Events written.
    pub written: u64,
    /// Events dropped because the queue was full.
    pub dropped: u64,
    /// Failed connections or writes.
    pub failures: u64,
    /// Alerts taken back at start.
    pub restored_alerts: u64,
    /// The latest failure, for the log. Never holds the password.
    pub last_error: String,
}

impl History {
    /// A writer that has not connected yet.
    #[must_use]
    pub fn new(settings: HistorySettings, max_backlog: usize) -> Self {
        Self {
            settings,
            client: None,
            next_try: None,
            backlog: VecDeque::new(),
            max_backlog: max_backlog.max(1),
            restored: false,
            written_signature: None,
            written: 0,
            dropped: 0,
            failures: 0,
            restored_alerts: 0,
            last_error: String::new(),
        }
    }

    /// Queues one poll's events. The oldest go first when the queue is full.
    pub fn record(&mut self, events: &[Event]) {
        for event in events {
            if self.backlog.len() >= self.max_backlog {
                self.backlog.pop_front();
                self.dropped += 1;
            }
            self.backlog.push_back(event.clone());
        }
    }

    /// Events waiting to be written.
    #[must_use]
    pub fn backlog(&self) -> usize {
        self.backlog.len()
    }

    /// True while connected.
    #[must_use]
    pub fn connected(&self) -> bool {
        self.client.is_some()
    }

    fn fail(&mut self, error: impl std::fmt::Display) {
        self.client = None;
        self.failures += 1;
        self.next_try = Some(Instant::now() + RETRY);
        self.last_error = clip(&error.to_string(), 300);
        eprintln!(
            "isp-monitor: alert history unavailable: {}",
            self.last_error
        );
    }

    fn connect(&mut self) -> Result<(), String> {
        if self.client.is_some() {
            return Ok(());
        }
        if self.next_try.is_some_and(|at| Instant::now() < at) {
            return Err("waiting before the next try".to_owned());
        }
        let password = read_password(&self.settings.password_file)?;
        let mut client = postgres::Config::new()
            .host(&self.settings.host)
            .port(self.settings.port)
            .dbname(&self.settings.database)
            .user(&self.settings.user)
            .password(&password)
            .application_name("isp-monitor")
            .connect_timeout(CONNECT_TIMEOUT)
            .connect(NoTls)
            .map_err(|e| format!("cannot connect: {e}"))?;
        client
            .batch_execute(SESSION_LIMITS)
            .map_err(|e| format!("cannot set limits: {e}"))?;
        self.client = Some(client);
        self.next_try = None;
        Ok(())
    }

    /// Connects if needed, takes back the stored open alerts once, then writes the queued events and, if they
    /// changed, the open alerts. Never fails: a problem is counted and retried later.
    pub fn sync(&mut self, lifecycle: &mut Lifecycle, now_ms: i64) {
        if let Err(error) = self.connect() {
            if error != "waiting before the next try" {
                self.fail(error);
            }
            return;
        }
        if !self.restored {
            match self.load_open() {
                Ok(stored) => {
                    let taken = lifecycle.restore(stored, now_ms);
                    self.restored_alerts = taken as u64;
                    self.restored = true;
                    if taken > 0 {
                        eprintln!("isp-monitor: took back {taken} open alert(s) from the history");
                    }
                }
                Err(error) => return self.fail(error),
            }
        }
        let open: Vec<&Alert> = lifecycle.alerts().collect();
        let signature = signature(&open);
        let open_changed = self.written_signature.as_ref() != Some(&signature);
        if self.backlog.is_empty() && !open_changed {
            return;
        }
        let rows: Vec<Alert> = open.into_iter().cloned().collect();
        match self.write(&rows, open_changed) {
            Ok(count) => {
                self.written += count;
                self.backlog
                    .drain(..usize::try_from(count).unwrap_or(0).min(self.backlog.len()));
                if open_changed {
                    self.written_signature = Some(signature);
                }
            }
            Err(error) => self.fail(error),
        }
    }

    fn load_open(&mut self) -> Result<Vec<Alert>, String> {
        let client = self.client.as_mut().ok_or("not connected")?;
        let rows = client
            .query(
                "SELECT rule_id, subject, alert, state, severity, notify, summary,
                        (extract(epoch FROM since_at) * 1000)::bigint,
                        (extract(epoch FROM announced_at) * 1000)::bigint,
                        ack_by, (extract(epoch FROM ack_at) * 1000)::bigint, ack_note,
                        silence_by, (extract(epoch FROM silenced_until) * 1000)::bigint, silence_note
                 FROM isp_monitor.open_alerts ORDER BY rule_id, subject",
                &[],
            )
            .map_err(|e| format!("cannot read open alerts: {e}"))?;
        Ok(rows
            .iter()
            .map(|row| {
                let ack_by: Option<String> = row.get(9);
                let silence_by: Option<String> = row.get(12);
                let since_ms: i64 = row.get(7);
                Alert {
                    rule: row.get(0),
                    subject: row.get(1),
                    alert: row.get(2),
                    state: if row.get::<_, String>(3) == "firing" {
                        State::Firing
                    } else {
                        State::Pending
                    },
                    level: level(&row.get::<_, String>(4)),
                    notify: row.get(5),
                    summary: row.get(6),
                    since_ms,
                    announced_ms: row.get(8),
                    last_true_ms: since_ms,
                    acknowledged: ack_by.map(|by| Acknowledgement {
                        by,
                        at_ms: row.get::<_, Option<i64>>(10).unwrap_or(since_ms),
                        comment: row.get::<_, Option<String>>(11).unwrap_or_default(),
                    }),
                    silenced: silence_by.map(|by| Silence {
                        by,
                        until_ms: row.get::<_, Option<i64>>(13).unwrap_or(0),
                        comment: row.get::<_, Option<String>>(14).unwrap_or_default(),
                    }),
                    inhibited_by: None,
                }
            })
            .collect())
    }

    /// One transaction: the queued events, then the open alerts if they changed. Returns events written.
    fn write(&mut self, open: &[Alert], open_changed: bool) -> Result<u64, String> {
        let client = self.client.as_mut().ok_or("not connected")?;
        let mut tx = client
            .transaction()
            .map_err(|e| format!("cannot begin: {e}"))?;
        let insert = tx
            .prepare(
                "INSERT INTO isp_monitor.alert_events (occurred_at, kind, announced, rule_id, alert, subject,
                     severity, summary, inhibited_by, actor, note, silenced_until)
                 VALUES (to_timestamp($1::float8 / 1000), $2, $3, $4, $5, $6, $7, $8, $9, $10, $11,
                     to_timestamp($12::float8 / 1000))",
            )
            .map_err(|e| format!("cannot prepare: {e}"))?;
        let mut count = 0u64;
        for event in &self.backlog {
            let a = &event.alert;
            let (actor, note, until) = match event.kind {
                crate::alerts::Kind::Acknowledged => (
                    a.acknowledged.as_ref().map(|x| clip(&x.by, 128)),
                    a.acknowledged.as_ref().map(|x| clip(&x.comment, 1000)),
                    None,
                ),
                crate::alerts::Kind::Silenced => (
                    a.silenced.as_ref().map(|x| clip(&x.by, 128)),
                    a.silenced.as_ref().map(|x| clip(&x.comment, 1000)),
                    a.silenced.as_ref().map(|x| x.until_ms as f64),
                ),
                _ => (None, None, None),
            };
            tx.execute(
                &insert,
                &[
                    &(event.at_ms as f64),
                    &event.kind.as_str(),
                    &event.announce,
                    &a.rule,
                    &a.alert,
                    &clip(&a.subject, 512),
                    &a.level.as_str(),
                    &clip(&a.summary, 2000),
                    &a.inhibited_by.as_deref().map(|x| clip(x, 600)),
                    &actor.filter(|x| !x.is_empty()),
                    &note,
                    &until,
                ],
            )
            .map_err(|e| format!("cannot write an event: {e}"))?;
            count += 1;
        }
        if open_changed {
            tx.execute("DELETE FROM isp_monitor.open_alerts", &[])
                .map_err(|e| format!("cannot replace open alerts: {e}"))?;
            let insert = tx
                .prepare(
                    "INSERT INTO isp_monitor.open_alerts (rule_id, subject, alert, state, severity, notify,
                         summary, since_at, announced_at, ack_by, ack_at, ack_note, silence_by, silenced_until,
                         silence_note)
                     VALUES ($1, $2, $3, $4, $5, $6, $7, to_timestamp($8::float8 / 1000),
                         to_timestamp($9::float8 / 1000), $10, to_timestamp($11::float8 / 1000), $12, $13,
                         to_timestamp($14::float8 / 1000), $15)",
                )
                .map_err(|e| format!("cannot prepare: {e}"))?;
            for a in open {
                let notify: Vec<String> = a.notify.iter().take(32).cloned().collect();
                let ack = a.acknowledged.as_ref();
                let silence = a.silenced.as_ref();
                tx.execute(
                    &insert,
                    &[
                        &a.rule,
                        &clip(&a.subject, 512),
                        &a.alert,
                        &a.state.as_str(),
                        &a.level.as_str(),
                        &notify,
                        &clip(&a.summary, 2000),
                        &(a.since_ms as f64),
                        &a.announced_ms.map(|x| x as f64),
                        &ack.map(|x| clip(&x.by, 128)).filter(|x| !x.is_empty()),
                        &ack.filter(|x| !x.by.is_empty()).map(|x| x.at_ms as f64),
                        &ack.map(|x| clip(&x.comment, 1000)),
                        &silence.map(|x| clip(&x.by, 128)).filter(|x| !x.is_empty()),
                        &silence
                            .filter(|x| !x.by.is_empty())
                            .map(|x| x.until_ms as f64),
                        &silence.map(|x| clip(&x.comment, 1000)),
                    ],
                )
                .map_err(|e| format!("cannot write an open alert: {e}"))?;
            }
        }
        tx.commit().map_err(|e| format!("cannot commit: {e}"))?;
        Ok(count)
    }

    /// The writer's state as monitor metrics.
    #[must_use]
    pub fn render(&self) -> String {
        format!(
            "isp_monitor_history_connected {}\nisp_monitor_history_backlog {}\n\
             isp_monitor_history_events_written_total {}\nisp_monitor_history_events_dropped_total {}\n\
             isp_monitor_history_failures_total {}\nisp_monitor_history_restored_alerts {}\n",
            u8::from(self.connected()),
            self.backlog.len(),
            self.written,
            self.dropped,
            self.failures,
            self.restored_alerts
        )
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;
    use crate::alerts::Kind;

    fn settings(password_file: &Path) -> HistorySettings {
        HistorySettings {
            host: "127.0.0.1".to_owned(),
            // Nothing listens on port 1, so every connection is refused at once.
            port: 1,
            database: "isp_log_catalog".to_owned(),
            user: "isp_log_monitor".to_owned(),
            password_file: password_file.to_owned(),
        }
    }

    fn event(subject: &str) -> Event {
        Event {
            at_ms: 1,
            kind: Kind::Fired,
            announce: true,
            alert: Alert {
                rule: "pipeline_down".to_owned(),
                alert: "PipelineDown".to_owned(),
                subject: subject.to_owned(),
                level: Level::Critical,
                notify: vec!["noc".to_owned()],
                summary: String::new(),
                state: State::Firing,
                since_ms: 1,
                announced_ms: Some(1),
                last_true_ms: 1,
                acknowledged: None,
                silenced: None,
                inhibited_by: None,
            },
        }
    }

    #[test]
    fn the_queue_is_bounded_and_drops_the_oldest() {
        let mut history = History::new(settings(Path::new("/nonexistent")), 3);
        history.record(&[event("a"), event("b"), event("c"), event("d"), event("e")]);
        assert_eq!((history.backlog(), history.dropped), (3, 2));
        let kept: Vec<&str> = history
            .backlog
            .iter()
            .map(|e| e.alert.subject.as_str())
            .collect();
        assert_eq!(kept, ["c", "d", "e"]);
    }

    #[test]
    fn an_unreachable_database_is_counted_and_retried_later_not_in_every_poll() {
        let dir = std::env::temp_dir().join(format!("isp-monitor-history-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("dir");
        let password = dir.join("password");
        std::fs::write(&password, "secret\n").expect("password");
        std::fs::set_permissions(&password, std::fs::Permissions::from_mode(0o600)).expect("chmod");
        let mut history = History::new(settings(&password), 100);
        let mut life = Lifecycle::new(
            &crate::rules::RulesFile::parse(
                "version: 1\nrules: []\n",
                &std::collections::BTreeSet::new(),
            )
            .expect("rules"),
        );
        history.record(&[event("isp-segment-writer@0")]);
        history.sync(&mut life, 1);
        assert_eq!((history.failures, history.backlog()), (1, 1));
        assert!(!history.connected() && !history.last_error.contains("secret"));
        // The next poll does not try again before the retry interval.
        history.sync(&mut life, 2);
        assert_eq!(history.failures, 1);
        assert!(history.render().contains("isp_monitor_history_backlog 1"));
        std::fs::remove_dir_all(&dir).expect("clean");
    }

    #[test]
    fn a_password_file_open_to_others_is_refused() {
        let dir = std::env::temp_dir().join(format!("isp-monitor-pw-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("dir");
        let password = dir.join("password");
        std::fs::write(&password, "secret\n").expect("password");
        std::fs::set_permissions(&password, std::fs::Permissions::from_mode(0o644)).expect("chmod");
        assert!(read_password(&password).is_err());
        std::fs::set_permissions(&password, std::fs::Permissions::from_mode(0o600)).expect("chmod");
        assert_eq!(read_password(&password).expect("read"), "secret");
        std::fs::remove_dir_all(&dir).expect("clean");
    }

    #[test]
    fn text_is_clipped_on_character_boundaries() {
        assert_eq!(clip("ééé", 2), "éé");
        assert_eq!(clip("abc", 10), "abc");
    }
}
