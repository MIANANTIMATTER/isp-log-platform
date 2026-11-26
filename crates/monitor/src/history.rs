//! Alert history in PostgreSQL (Step 1.10b3a, ADR 0022 decision 6, migration 4).
//!
//! - Every transition goes to `isp_monitor.alert_events`, which is append-only.
//! - The open alerts go to `isp_monitor.open_alerts`, so a restarted monitor takes them back
//!   ([`crate::alerts::Lifecycle::restore`]) and announces nothing twice.
//! - The database is never in the way of monitoring. While it is unreachable, which is exactly when
//!   `PipelineDown` fires for the writers, events wait in a bounded queue. The oldest are dropped and counted
//!   once the queue is full. Every call is bounded in time, and a failed connection is retried every
//!   `RETRY` at most.
//! - Raw samples go to `isp_monitor.samples` in one COPY per poll, at most `max_sample_series` series. Rows
//!   older than `sample_keep_hours` are removed in batches of at most `DELETE_BATCH` after each poll, more
//!   than one poll adds, so the table cannot grow without bound. Samples taken while the database is
//!   unreachable are skipped and counted, not queued.
//! - One-minute summaries (minimum, maximum, last value and count) of at most `max_summary_series` series go
//!   to `isp_monitor.minute_summaries` when their minute closes. Closed minutes wait for the database in a
//!   queue of at most `MAX_CLOSED_MINUTES`. Rows older than `summary_keep_days` are removed in batches.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fmt::Write as _;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::time::{Duration, Instant};

use postgres::{Client, NoTls};

use crate::alerts::{Acknowledgement, Alert, Event, Lifecycle, Silence, State};
use crate::checks::Level;
use crate::collector::TargetState;
use crate::settings::HistorySettings;
use crate::store::{SeriesKey, Store};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(2);
const RETRY: Duration = Duration::from_secs(10);
const SESSION_LIMITS: &str = "SET statement_timeout = '5s'; SET lock_timeout = '2s'; \
                              SET idle_in_transaction_session_timeout = '10s';";
const MAX_PASSWORD_BYTES: u64 = 1024;
/// Most expired samples removed after one poll.
pub const DELETE_BATCH: i64 = 20_000;
const MAX_LABELS_TEXT: usize = 4000;
/// Closed minutes held while the database is unreachable.
pub const MAX_CLOSED_MINUTES: usize = 60;

/// Minimum, maximum, last value and count of one series in one minute.
#[derive(Debug, Clone, Copy, PartialEq)]
struct Summary {
    min: f64,
    max: f64,
    last: f64,
    count: u32,
}

impl Summary {
    fn add(&mut self, value: f64) {
        self.min = self.min.min(value);
        self.max = self.max.max(value);
        self.last = value;
        self.count = self.count.saturating_add(1);
    }
}

/// One minute of summaries.
#[derive(Debug)]
struct Minute {
    start_ms: i64,
    values: HashMap<SeriesKey, Summary>,
}

/// Gives every key a series id, adding the series that are new. Ids are cached.
fn ensure_series(
    tx: &mut postgres::Transaction<'_>,
    ids: &mut HashMap<SeriesKey, i32>,
    keys: &[&SeriesKey],
) -> Result<(), String> {
    let missing: Vec<&SeriesKey> = keys
        .iter()
        .copied()
        .filter(|k| !ids.contains_key(*k))
        .collect();
    if missing.is_empty() {
        return Ok(());
    }
    let targets: Vec<&str> = missing.iter().map(|k| k.target.as_str()).collect();
    let names: Vec<&str> = missing.iter().map(|k| k.name.as_str()).collect();
    let labels: Vec<String> = missing.iter().map(|k| labels_text(k)).collect();
    tx.execute(
        "INSERT INTO isp_monitor.series (target, name, labels)
         SELECT * FROM unnest($1::text[], $2::text[], $3::text[]) ON CONFLICT DO NOTHING",
        &[&targets, &names, &labels],
    )
    .map_err(|e| format!("cannot add series: {e}"))?;
    let rows = tx
        .query(
            "SELECT s.series_id, s.target, s.name, s.labels FROM isp_monitor.series AS s
             JOIN unnest($1::text[], $2::text[], $3::text[]) AS n (target, name, labels)
               USING (target, name, labels)",
            &[&targets, &names, &labels],
        )
        .map_err(|e| format!("cannot read series ids: {e}"))?;
    let by_text: HashMap<(String, String, String), i32> = rows
        .iter()
        .map(|r| ((r.get(1), r.get(2), r.get(3)), r.get(0)))
        .collect();
    for key in missing {
        let text = (key.target.clone(), key.name.clone(), labels_text(key));
        if let Some(id) = by_text.get(&text) {
            ids.insert(key.clone(), *id);
        }
    }
    Ok(())
}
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
    series_ids: HashMap<SeriesKey, i32>,
    /// Samples written.
    pub samples_written: u64,
    /// Samples not written: beyond `max_sample_series`, not a finite number, or the database unreachable.
    pub samples_skipped: u64,
    /// Expired samples removed.
    pub samples_deleted: u64,
    minute: Option<Minute>,
    closed_minutes: VecDeque<Minute>,
    /// Summary rows written.
    pub summaries_written: u64,
    /// Expired summary rows removed.
    pub summaries_deleted: u64,
    /// Closed minutes dropped because the queue was full.
    pub summary_minutes_dropped: u64,
    reloads: VecDeque<Reload>,
}

/// One reload of the rules, applied or refused, for the audit table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Reload {
    /// When.
    pub at_ms: i64,
    /// Who: `SIGHUP`, or the control socket's caller.
    pub actor: String,
    /// SHA-256 of the rules file, if it could be read.
    pub sha256: Option<String>,
    /// For an applied reload: rules, alerts kept and alerts dropped.
    pub applied: Option<(usize, usize, usize)>,
    /// For a refused reload: why.
    pub error: Option<String>,
}

/// Reloads held while the database is unreachable.
const MAX_RELOADS: usize = 100;

/// Labels as one text, in the same form as the metrics: `name="value",...`, sorted by name.
fn labels_text(key: &SeriesKey) -> String {
    let mut out = String::new();
    for (index, (name, value)) in key.labels.iter().enumerate() {
        if index > 0 {
            out.push(',');
        }
        let value = value
            .replace('\\', "\\\\")
            .replace('"', "\\\"")
            .replace('\n', "\\n");
        let _ = write!(out, "{name}=\"{value}\"");
    }
    out
}

/// A COPY text field: tabs, newlines and backslashes escaped.
fn copy_field(text: &str) -> String {
    text.replace('\\', "\\\\")
        .replace('\t', "\\t")
        .replace('\n', "\\n")
        .replace('\r', "\\r")
}

/// The series to sample this poll: fresh readings only, in a stable order, at most `max`. Returns them and
/// how many were left out.
fn pick<'a>(
    store: &'a Store,
    targets: &BTreeMap<String, TargetState>,
    max: usize,
) -> (Vec<(&'a SeriesKey, f64)>, u64) {
    let mut fresh: Vec<(&SeriesKey, f64)> = store
        .iter()
        .filter(|(key, reading)| {
            targets
                .get(&key.target)
                .is_some_and(|t| t.up && t.last_ok_ms == reading.at_ms)
        })
        .map(|(key, reading)| (key, reading.value))
        .collect();
    fresh.sort_by(|a, b| a.0.cmp(b.0));
    let before = fresh.len();
    fresh.retain(|(key, value)| value.is_finite() && labels_text(key).len() <= MAX_LABELS_TEXT);
    let mut skipped = (before - fresh.len()) as u64;
    if fresh.len() > max {
        skipped += (fresh.len() - max) as u64;
        fresh.truncate(max);
    }
    (fresh, skipped)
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
            series_ids: HashMap::new(),
            samples_written: 0,
            samples_skipped: 0,
            samples_deleted: 0,
            minute: None,
            closed_minutes: VecDeque::new(),
            summaries_written: 0,
            summaries_deleted: 0,
            summary_minutes_dropped: 0,
            reloads: VecDeque::new(),
        }
    }

    /// Queues one reload for the audit table. The oldest go first when the queue is full.
    pub fn record_reload(&mut self, reload: Reload) {
        if self.reloads.len() >= MAX_RELOADS {
            self.reloads.pop_front();
        }
        self.reloads.push_back(reload);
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
        if self.backlog.is_empty() && self.reloads.is_empty() && !open_changed {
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
        for reload in &self.reloads {
            let count = |n: usize| i32::try_from(n).unwrap_or(i32::MAX);
            let (rules, kept, dropped) = match reload.applied {
                Some((rules, kept, dropped)) => {
                    (Some(count(rules)), Some(count(kept)), Some(count(dropped)))
                }
                None => (None, None, None),
            };
            let result = if reload.applied.is_some() {
                "applied"
            } else {
                "refused"
            };
            tx.execute(
                "INSERT INTO isp_monitor.rules_reloads (occurred_at, actor, result, rules_sha256, rules,
                     alerts_kept, alerts_dropped, error)
                 VALUES (to_timestamp($1::float8 / 1000), $2, $3, $4, $5, $6, $7, $8)",
                &[
                    &(reload.at_ms as f64),
                    &clip(&reload.actor, 128),
                    &result,
                    &reload.sha256,
                    &rules,
                    &kept,
                    &dropped,
                    &reload.error.as_deref().map(|e| clip(e, 2000)),
                ],
            )
            .map_err(|e| format!("cannot record a reload: {e}"))?;
        }
        tx.commit().map_err(|e| format!("cannot commit: {e}"))?;
        self.reloads.clear();
        Ok(count)
    }

    /// Writes one poll's fresh readings and removes one batch of expired samples. Adds the readings to the
    /// current minute's summary, and writes each closed minute. Never fails: a problem is counted, and the
    /// connection is retried at the next poll.
    pub fn write_samples(
        &mut self,
        store: &Store,
        targets: &BTreeMap<String, TargetState>,
        now_ms: i64,
    ) {
        let (summarized, _) = pick(store, targets, self.settings.max_summary_series);
        self.summarize(&summarized, now_ms);
        let (picked, skipped) = pick(store, targets, self.settings.max_sample_series);
        self.samples_skipped += skipped;
        if !self.connected() {
            self.samples_skipped += picked.len() as u64;
            return;
        }
        let keep_ms = i64::from(self.settings.sample_keep_hours) * 3_600_000;
        match self.store_samples(&picked, now_ms, now_ms - keep_ms) {
            Ok((written, deleted)) => {
                self.samples_written += written;
                self.samples_deleted += deleted;
            }
            Err(error) => {
                self.samples_skipped += picked.len() as u64;
                return self.fail(error);
            }
        }
        let keep_ms = i64::from(self.settings.summary_keep_days) * 86_400_000;
        match self.store_summaries(now_ms - keep_ms) {
            Ok((written, deleted)) => {
                self.summaries_written += written;
                self.summaries_deleted += deleted;
            }
            Err(error) => self.fail(error),
        }
    }

    /// Adds one poll's readings to the current minute. A new minute closes the old one, which waits for the
    /// database in a queue of at most `MAX_CLOSED_MINUTES`.
    fn summarize(&mut self, picked: &[(&SeriesKey, f64)], now_ms: i64) {
        let start_ms = now_ms - now_ms.rem_euclid(60_000);
        if self.minute.as_ref().is_some_and(|m| m.start_ms != start_ms)
            && let Some(closed) = self.minute.take()
        {
            if self.closed_minutes.len() >= MAX_CLOSED_MINUTES {
                self.closed_minutes.pop_front();
                self.summary_minutes_dropped += 1;
            }
            self.closed_minutes.push_back(closed);
        }
        let minute = self.minute.get_or_insert_with(|| Minute {
            start_ms,
            values: HashMap::new(),
        });
        for (key, value) in picked {
            minute
                .values
                .entry((*key).clone())
                .and_modify(|s| s.add(*value))
                .or_insert(Summary {
                    min: *value,
                    max: *value,
                    last: *value,
                    count: 1,
                });
        }
    }

    fn store_samples(
        &mut self,
        picked: &[(&SeriesKey, f64)],
        now_ms: i64,
        cutoff_ms: i64,
    ) -> Result<(u64, u64), String> {
        let client = self.client.as_mut().ok_or("not connected")?;
        let mut tx = client
            .transaction()
            .map_err(|e| format!("cannot begin: {e}"))?;
        let keys: Vec<&SeriesKey> = picked.iter().map(|(key, _)| *key).collect();
        ensure_series(&mut tx, &mut self.series_ids, &keys)?;
        let at = jiff::Timestamp::from_millisecond(now_ms)
            .map_err(|e| format!("invalid time: {e}"))?
            .to_string();
        let mut body = String::with_capacity(picked.len() * 48);
        let mut written = 0u64;
        for (key, value) in picked {
            if let Some(id) = self.series_ids.get(*key) {
                let _ = writeln!(body, "{id}\t{}\t{value}", copy_field(&at));
                written += 1;
            }
        }
        if written > 0 {
            let mut writer = tx
                .copy_in("COPY isp_monitor.samples (series_id, at, value) FROM STDIN")
                .map_err(|e| format!("cannot start COPY: {e}"))?;
            std::io::Write::write_all(&mut writer, body.as_bytes())
                .map_err(|e| format!("cannot copy samples: {e}"))?;
            writer
                .finish()
                .map_err(|e| format!("cannot finish COPY: {e}"))?;
        }
        let deleted = tx
            .execute(
                "DELETE FROM isp_monitor.samples WHERE ctid IN (
                     SELECT ctid FROM isp_monitor.samples
                     WHERE at < to_timestamp($1::float8 / 1000) LIMIT $2)",
                &[&(cutoff_ms as f64), &DELETE_BATCH],
            )
            .map_err(|e| format!("cannot remove expired samples: {e}"))?;
        tx.commit().map_err(|e| format!("cannot commit: {e}"))?;
        Ok((written, deleted))
    }

    /// Writes every closed minute, merging with a row a previous process wrote for the same minute, and
    /// removes one batch of expired summaries.
    fn store_summaries(&mut self, cutoff_ms: i64) -> Result<(u64, u64), String> {
        let client = self.client.as_mut().ok_or("not connected")?;
        let mut tx = client
            .transaction()
            .map_err(|e| format!("cannot begin: {e}"))?;
        let mut written = 0u64;
        for minute in &self.closed_minutes {
            let keys: Vec<&SeriesKey> = minute.values.keys().collect();
            ensure_series(&mut tx, &mut self.series_ids, &keys)?;
            let (mut ids, mut counts) = (Vec::new(), Vec::new());
            let (mut lows, mut highs, mut lasts) = (Vec::new(), Vec::new(), Vec::new());
            for (key, summary) in &minute.values {
                if let Some(id) = self.series_ids.get(key) {
                    ids.push(*id);
                    lows.push(summary.min);
                    highs.push(summary.max);
                    lasts.push(summary.last);
                    counts.push(i32::try_from(summary.count).unwrap_or(i32::MAX));
                }
            }
            written += tx
                .execute(
                    "INSERT INTO isp_monitor.minute_summaries AS m
                         (series_id, minute, min_value, max_value, last_value, samples)
                     SELECT id, to_timestamp($6::float8 / 1000), lo, hi, la, n
                     FROM unnest($1::int[], $2::float8[], $3::float8[], $4::float8[], $5::int[])
                         AS u (id, lo, hi, la, n)
                     ON CONFLICT (series_id, minute) DO UPDATE SET
                         min_value = least(m.min_value, EXCLUDED.min_value),
                         max_value = greatest(m.max_value, EXCLUDED.max_value),
                         last_value = EXCLUDED.last_value,
                         samples = m.samples + EXCLUDED.samples",
                    &[
                        &ids,
                        &lows,
                        &highs,
                        &lasts,
                        &counts,
                        &(minute.start_ms as f64),
                    ],
                )
                .map_err(|e| format!("cannot write summaries: {e}"))?;
        }
        let deleted = tx
            .execute(
                "DELETE FROM isp_monitor.minute_summaries WHERE ctid IN (
                     SELECT ctid FROM isp_monitor.minute_summaries
                     WHERE minute < to_timestamp($1::float8 / 1000) LIMIT $2)",
                &[&(cutoff_ms as f64), &DELETE_BATCH],
            )
            .map_err(|e| format!("cannot remove expired summaries: {e}"))?;
        tx.commit().map_err(|e| format!("cannot commit: {e}"))?;
        self.closed_minutes.clear();
        Ok((written, deleted))
    }

    /// The writer's state as monitor metrics.
    #[must_use]
    pub fn render(&self) -> String {
        format!(
            "isp_monitor_history_connected {}\nisp_monitor_history_backlog {}\n\
             isp_monitor_history_events_written_total {}\nisp_monitor_history_events_dropped_total {}\n\
             isp_monitor_history_failures_total {}\nisp_monitor_history_restored_alerts {}\n\
             isp_monitor_history_samples_written_total {}\nisp_monitor_history_samples_skipped_total {}\n\
             isp_monitor_history_samples_deleted_total {}\nisp_monitor_history_series_known {}\n\
             isp_monitor_history_summaries_written_total {}\nisp_monitor_history_summaries_deleted_total {}\n\
             isp_monitor_history_summary_minutes_waiting {}\nisp_monitor_history_summary_minutes_dropped_total {}\n",
            u8::from(self.connected()),
            self.backlog.len(),
            self.written,
            self.dropped,
            self.failures,
            self.restored_alerts,
            self.samples_written,
            self.samples_skipped,
            self.samples_deleted,
            self.series_ids.len(),
            self.summaries_written,
            self.summaries_deleted,
            self.closed_minutes.len(),
            self.summary_minutes_dropped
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
            sample_keep_hours: 48,
            max_sample_series: 5000,
            summary_keep_days: 30,
            max_summary_series: 2000,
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
    fn only_fresh_finite_readings_are_sampled_in_a_stable_order_and_capped() {
        use crate::parse::Sample;
        let mut store = Store::new(100);
        let sample = |name: &str, device: &str, value: f64| Sample {
            name: name.to_owned(),
            labels: vec![("device_id".to_owned(), device.to_owned())],
            value,
        };
        store.update(
            "isp-ingest-worker",
            vec![
                sample("b_total", "d1", 1.0),
                sample("a_total", "d2", 2.0),
                sample("c", "d3", f64::NAN),
            ],
            10,
        );
        store.update("isp-forward", vec![sample("old_total", "d4", 1.0)], 5);
        let mut targets = BTreeMap::new();
        for (name, last_ok_ms) in [("isp-ingest-worker", 10), ("isp-forward", 9)] {
            targets.insert(
                name.to_owned(),
                TargetState {
                    up: true,
                    last_ok_ms,
                    ..TargetState::default()
                },
            );
        }
        let (picked, skipped) = pick(&store, &targets, 10);
        let names: Vec<&str> = picked.iter().map(|(k, _)| k.name.as_str()).collect();
        // The forward's reading is from an older answer, and NaN is no number: neither is written.
        assert_eq!((names, skipped), (vec!["a_total", "b_total"], 1));
        let (picked, skipped) = pick(&store, &targets, 1);
        assert_eq!((picked.len(), skipped), (1, 2));
        assert_eq!(labels_text(picked[0].0), "device_id=\"d2\"");
        assert_eq!(copy_field("a\tb\\c"), "a\\tb\\\\c");
    }

    #[test]
    fn readings_are_summarized_per_minute_and_closed_minutes_wait_in_a_bounded_queue() {
        let mut history = History::new(settings(Path::new("/nonexistent")), 10);
        let key = SeriesKey {
            target: "isp-ingest-worker".to_owned(),
            name: "isp_worker_consumer_lag_records".to_owned(),
            labels: Vec::new(),
        };
        // A whole minute, in milliseconds since the epoch.
        let minute: i64 = 1_800_000_000_000;
        for (offset, value) in [(0, 5.0), (15_000, 2.0), (30_000, 9.0), (45_000, 4.0)] {
            history.summarize(&[(&key, value)], minute + offset);
        }
        assert!(
            history.closed_minutes.is_empty(),
            "the minute is still open"
        );
        history.summarize(&[(&key, 1.0)], minute + 60_000);
        let closed = history.closed_minutes.front().expect("closed");
        assert_eq!(closed.start_ms, minute);
        let summary = closed.values.get(&key).expect("summary");
        assert_eq!(
            *summary,
            Summary {
                min: 2.0,
                max: 9.0,
                last: 4.0,
                count: 4
            }
        );
        // An unreachable database: only the newest MAX_CLOSED_MINUTES wait.
        for n in 2..=(MAX_CLOSED_MINUTES as i64 + 4) {
            history.summarize(&[(&key, 1.0)], minute + n * 60_000);
        }
        assert_eq!(history.closed_minutes.len(), MAX_CLOSED_MINUTES);
        assert_eq!(history.summary_minutes_dropped, 4);
    }

    #[test]
    fn text_is_clipped_on_character_boundaries() {
        assert_eq!(clip("ééé", 2), "éé");
        assert_eq!(clip("abc", 10), "abc");
    }
}
