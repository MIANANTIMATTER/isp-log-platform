//! The alert lifecycle (Steps 1.10b2b1 and 1.10b2b2, ADR 0022 decision 9). Each rule's matches become
//! alerts, one per rule and subject:
//!
//! - **pending:** the condition holds, waiting out the rule's `for_seconds`;
//! - **firing:** it held for `for_seconds`;
//! - **resolved:** after firing, the condition stayed false for `resolve_after_seconds`.
//!
//! A pending alert whose condition goes false is dropped, because nothing was ever announced. While a rule's
//! data is missing, its alerts keep their state: missing data is neither a match nor a recovery.
//!
//! Whether a transition is **announced** (a message is due) is decided after every rule has moved:
//!
//! - **Silenced** alerts announce nothing until the silence ends. Their transitions are still recorded.
//! - **Inhibited** alerts announce nothing while another rule's firing alert names them in `inhibits`, so
//!   `PipelineDown` replaces a flood of per-device alerts.
//! - A firing alert that was never announced is announced once it is neither silenced nor inhibited.
//! - **Acknowledged** alerts ("someone is on it") stop repeating. Their resolution is still announced.
//! - A resolution is announced only if the firing was.
//!
//! [`group`] turns one poll's announced transitions into messages: one per alert name, kind and receiver
//! groups, listing every subject. Messages are sent in Step 1.10b4.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fmt::Write as _;

use crate::checks::{Level, Outcome};
use crate::rules::RulesFile;

/// Where an alert is in its life.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum State {
    /// The condition holds, for less than `for_seconds` so far.
    Pending,
    /// The condition held for `for_seconds`.
    Firing,
}

impl State {
    /// `pending` or `firing`.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Firing => "firing",
        }
    }
}

/// Who acknowledged an alert, when and why.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Acknowledgement {
    /// The operator, for the audit trail.
    pub by: String,
    /// When, in milliseconds since the epoch.
    pub at_ms: i64,
    /// What they said.
    pub comment: String,
}

/// A silence on one alert.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Silence {
    /// The operator, for the audit trail.
    pub by: String,
    /// The silence ends at this time, in milliseconds since the epoch.
    pub until_ms: i64,
    /// Why.
    pub comment: String,
}

/// One alert: one rule and one subject.
#[derive(Debug, Clone, PartialEq)]
pub struct Alert {
    /// Rule id.
    pub rule: String,
    /// Alert name.
    pub alert: String,
    /// Device, service, path or sender.
    pub subject: String,
    /// Severity of the latest match.
    pub level: Level,
    /// Receiver groups of the latest match.
    pub notify: Vec<String>,
    /// Summary of the latest match.
    pub summary: String,
    /// State.
    pub state: State,
    /// When the condition was first seen true, in milliseconds since the epoch.
    pub since_ms: i64,
    /// When its firing was last announced, if it was.
    pub announced_ms: Option<i64>,
    /// When the condition was last seen true.
    pub last_true_ms: i64,
    /// Set while someone is on it.
    pub acknowledged: Option<Acknowledgement>,
    /// Set while it is silenced.
    pub silenced: Option<Silence>,
    /// The firing alert that inhibits it, after the latest poll.
    pub inhibited_by: Option<String>,
}

impl Alert {
    fn silenced_at(&self, now_ms: i64) -> bool {
        self.silenced.as_ref().is_some_and(|s| now_ms < s.until_ms)
    }

    fn quiet_at(&self, now_ms: i64) -> bool {
        self.silenced_at(now_ms) || self.inhibited_by.is_some()
    }
}

/// What happened to an alert.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Kind {
    /// It started firing, or became announceable after a silence or an inhibition.
    Fired,
    /// It is still firing, `repeat_hours` after it was last announced.
    Repeated,
    /// It stopped firing.
    Resolved,
    /// Someone is on it.
    Acknowledged,
    /// It was silenced until a time.
    Silenced,
}

impl Kind {
    /// `fired`, `repeated`, `resolved`, `acknowledged` or `silenced`.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Fired => "fired",
            Self::Repeated => "repeated",
            Self::Resolved => "resolved",
            Self::Acknowledged => "acknowledged",
            Self::Silenced => "silenced",
        }
    }

    const ALL: [Self; 5] = [
        Self::Fired,
        Self::Repeated,
        Self::Resolved,
        Self::Acknowledged,
        Self::Silenced,
    ];
}

/// One transition, to be stored (Step 1.10b3) and, if announced, sent (Step 1.10b4).
#[derive(Debug, Clone, PartialEq)]
pub struct Event {
    /// When it happened.
    pub at_ms: i64,
    /// What happened.
    pub kind: Kind,
    /// True if a message is due. False while silenced or inhibited, and for operator actions.
    pub announce: bool,
    /// The alert after the transition.
    pub alert: Alert,
}

/// One message: every subject of one alert name and kind for the same receiver groups, from one poll.
#[derive(Debug, Clone, PartialEq)]
pub struct Message {
    /// What happened.
    pub kind: Kind,
    /// Alert name.
    pub alert: String,
    /// The highest severity among the subjects.
    pub level: Level,
    /// Receiver groups.
    pub notify: Vec<String>,
    /// Subject and summary, sorted by subject.
    pub subjects: Vec<(String, String)>,
}

/// Groups one poll's announced events into messages.
#[must_use]
pub fn group(events: &[Event]) -> Vec<Message> {
    let mut messages: BTreeMap<(Kind, String, Vec<String>), Message> = BTreeMap::new();
    for event in events.iter().filter(|e| e.announce) {
        let mut notify = event.alert.notify.clone();
        notify.sort();
        let message = messages
            .entry((event.kind, event.alert.alert.clone(), notify.clone()))
            .or_insert_with(|| Message {
                kind: event.kind,
                alert: event.alert.alert.clone(),
                level: Level::Warning,
                notify,
                subjects: Vec::new(),
            });
        if event.alert.level == Level::Critical {
            message.level = Level::Critical;
        }
        message
            .subjects
            .push((event.alert.subject.clone(), event.alert.summary.clone()));
    }
    let mut messages: Vec<Message> = messages.into_values().collect();
    for message in &mut messages {
        message.subjects.sort();
    }
    messages
}

#[derive(Debug, Clone)]
struct RuleInfo {
    for_ms: i64,
    inhibits: Vec<String>,
}

/// Every open alert, and the timing that moves them.
#[derive(Debug)]
pub struct Lifecycle {
    rules: BTreeMap<String, RuleInfo>,
    resolve_after_ms: i64,
    repeat_ms: i64,
    alerts: BTreeMap<(String, String), Alert>,
    counts: BTreeMap<&'static str, u64>,
    messages: u64,
}

fn ms(seconds: u64) -> i64 {
    i64::try_from(seconds.saturating_mul(1000)).unwrap_or(i64::MAX)
}

impl Lifecycle {
    /// A lifecycle for the rules of one file, with its defaults.
    #[must_use]
    pub fn new(file: &RulesFile) -> Self {
        Self {
            rules: file
                .rules
                .iter()
                .map(|rule| {
                    let info = RuleInfo {
                        for_ms: ms(rule.condition.for_seconds),
                        inhibits: rule.inhibits.clone(),
                    };
                    (rule.id.clone(), info)
                })
                .collect(),
            resolve_after_ms: ms(file.defaults.resolve_after_seconds),
            repeat_ms: ms(u64::from(file.defaults.repeat_hours) * 3600),
            alerts: BTreeMap::new(),
            counts: BTreeMap::new(),
            messages: 0,
        }
    }

    /// Moves every alert on by one poll's outcomes, and returns the transitions in a stable order.
    pub fn update(&mut self, now_ms: i64, outcomes: &[Outcome]) -> Vec<Event> {
        // Raw transitions first. Whether each is announced depends on every rule's new state.
        let mut fired: Vec<(String, String)> = Vec::new();
        let mut resolved: Vec<Alert> = Vec::new();
        for outcome in outcomes {
            let for_ms = self.rules.get(&outcome.rule).map_or(0, |r| r.for_ms);
            if outcome.missing.is_none() {
                for finding in &outcome.findings {
                    let key = (outcome.rule.clone(), finding.subject.clone());
                    let alert = self.alerts.entry(key).or_insert_with(|| Alert {
                        rule: outcome.rule.clone(),
                        alert: outcome.alert.clone(),
                        subject: finding.subject.clone(),
                        level: finding.level,
                        notify: finding.notify.clone(),
                        summary: finding.summary.clone(),
                        state: State::Pending,
                        since_ms: now_ms,
                        announced_ms: None,
                        last_true_ms: now_ms,
                        acknowledged: None,
                        silenced: None,
                        inhibited_by: None,
                    });
                    alert.level = finding.level;
                    alert.notify.clone_from(&finding.notify);
                    alert.summary.clone_from(&finding.summary);
                    alert.last_true_ms = now_ms;
                }
            }
            let matched: HashSet<&str> = outcome
                .findings
                .iter()
                .map(|f| f.subject.as_str())
                .collect();
            let mut gone = Vec::new();
            for (key, alert) in self
                .alerts
                .range_mut((outcome.rule.clone(), String::new())..)
            {
                if key.0 != outcome.rule {
                    break;
                }
                let holds = matched.contains(key.1.as_str());
                match alert.state {
                    // Missing data moves nothing: no match, and no recovery.
                    _ if outcome.missing.is_some() => {}
                    State::Pending if !holds => gone.push(key.clone()),
                    State::Pending if now_ms - alert.since_ms >= for_ms => {
                        alert.state = State::Firing;
                        fired.push(key.clone());
                    }
                    State::Firing
                        if !holds && now_ms - alert.last_true_ms >= self.resolve_after_ms =>
                    {
                        gone.push(key.clone());
                    }
                    State::Pending | State::Firing => {}
                }
            }
            for key in gone {
                if let Some(alert) = self.alerts.remove(&key)
                    && alert.state == State::Firing
                {
                    resolved.push(alert);
                }
            }
        }
        // Expired silences end. Inhibition follows the firing alerts as they are now.
        // Inhibited alert name -> (inhibiting rule, inhibiting alert and subject).
        let mut inhibitors: Vec<(String, String, String)> = Vec::new();
        for a in self.alerts.values().filter(|a| a.state == State::Firing) {
            for name in self
                .rules
                .get(&a.rule)
                .map(|r| r.inhibits.as_slice())
                .unwrap_or_default()
            {
                inhibitors.push((
                    name.clone(),
                    a.rule.clone(),
                    format!("{} {}", a.alert, a.subject),
                ));
            }
        }
        for alert in self.alerts.values_mut() {
            if alert
                .silenced
                .as_ref()
                .is_some_and(|s| now_ms >= s.until_ms)
            {
                alert.silenced = None;
            }
            // A rule never inhibits its own alerts.
            alert.inhibited_by = inhibitors
                .iter()
                .find(|(name, rule, _)| *name == alert.alert && *rule != alert.rule)
                .map(|(_, _, by)| by.clone());
        }
        let mut events = Vec::new();
        let fired: BTreeSet<(String, String)> = fired.into_iter().collect();
        for (key, alert) in &mut self.alerts {
            if alert.state != State::Firing {
                continue;
            }
            let quiet = alert.quiet_at(now_ms);
            let (kind, announce) = match alert.announced_ms {
                // Newly firing: announced unless silenced or inhibited.
                _ if fired.contains(key) => (Kind::Fired, !quiet),
                // Firing but never announced: announce once nothing holds it back.
                None if !quiet => (Kind::Fired, true),
                Some(at)
                    if now_ms - at >= self.repeat_ms && !quiet && alert.acknowledged.is_none() =>
                {
                    (Kind::Repeated, true)
                }
                _ => continue,
            };
            if announce {
                alert.announced_ms = Some(now_ms);
            }
            events.push(Event {
                at_ms: now_ms,
                kind,
                announce,
                alert: alert.clone(),
            });
        }
        for alert in resolved {
            let announce = alert.announced_ms.is_some() && !alert.silenced_at(now_ms);
            events.push(Event {
                at_ms: now_ms,
                kind: Kind::Resolved,
                announce,
                alert,
            });
        }
        self.count(&events);
        events
    }

    fn count(&mut self, events: &[Event]) {
        for event in events {
            *self.counts.entry(event.kind.as_str()).or_default() += 1;
        }
        self.messages += group(events).len() as u64;
    }

    fn firing_mut(&mut self, rule: &str, subject: &str) -> Result<&mut Alert, String> {
        match self.alerts.get_mut(&(rule.to_owned(), subject.to_owned())) {
            Some(alert) => Ok(alert),
            None => Err(format!("no open alert for rule {rule} and {subject}")),
        }
    }

    /// Marks a firing alert as acknowledged: someone is on it. It stops repeating until it resolves.
    ///
    /// # Errors
    /// Fails if the alert is not open, or is not firing yet.
    pub fn acknowledge(
        &mut self,
        rule: &str,
        subject: &str,
        by: &str,
        comment: &str,
        now_ms: i64,
    ) -> Result<Event, String> {
        let alert = self.firing_mut(rule, subject)?;
        if alert.state != State::Firing {
            return Err(format!("the alert for {subject} is not firing yet"));
        }
        alert.acknowledged = Some(Acknowledgement {
            by: by.to_owned(),
            at_ms: now_ms,
            comment: comment.to_owned(),
        });
        let event = Event {
            at_ms: now_ms,
            kind: Kind::Acknowledged,
            announce: false,
            alert: alert.clone(),
        };
        self.count(std::slice::from_ref(&event));
        Ok(event)
    }

    /// Silences an open alert until `until_ms`. Nothing about it is announced before then.
    ///
    /// # Errors
    /// Fails if the alert is not open, or `until_ms` is not in the future.
    pub fn silence(
        &mut self,
        rule: &str,
        subject: &str,
        until_ms: i64,
        by: &str,
        comment: &str,
        now_ms: i64,
    ) -> Result<Event, String> {
        if until_ms <= now_ms {
            return Err("a silence must end in the future".to_owned());
        }
        let alert = self.firing_mut(rule, subject)?;
        alert.silenced = Some(Silence {
            by: by.to_owned(),
            until_ms,
            comment: comment.to_owned(),
        });
        let event = Event {
            at_ms: now_ms,
            kind: Kind::Silenced,
            announce: false,
            alert: alert.clone(),
        };
        self.count(std::slice::from_ref(&event));
        Ok(event)
    }

    /// Switches to a new rules file. Open alerts of rules that still exist carry over, as after a restart, so
    /// nothing is announced twice. Alerts of removed rules are dropped without a message. Returns how many
    /// alerts were kept and dropped.
    pub fn replace(&mut self, file: &RulesFile, now_ms: i64) -> (usize, usize) {
        let open: Vec<Alert> = std::mem::take(&mut self.alerts).into_values().collect();
        let total = open.len();
        let fresh = Self::new(file);
        self.rules = fresh.rules;
        self.resolve_after_ms = fresh.resolve_after_ms;
        self.repeat_ms = fresh.repeat_ms;
        let kept = self.restore(open, now_ms);
        (kept, total - kept)
    }

    /// Takes back the open alerts stored before a restart, so they are neither forgotten nor announced
    /// again. Alerts of rules that no longer exist are left out. An alert already open again keeps its new
    /// summary but takes the stored start, announcement, acknowledgement and silence. Returns how many were
    /// taken back.
    pub fn restore(&mut self, stored: Vec<Alert>, now_ms: i64) -> usize {
        let mut taken = 0;
        for old in stored {
            if !self.rules.contains_key(&old.rule) {
                continue;
            }
            taken += 1;
            let key = (old.rule.clone(), old.subject.clone());
            match self.alerts.get_mut(&key) {
                Some(alert) => {
                    alert.since_ms = alert.since_ms.min(old.since_ms);
                    alert.announced_ms = old.announced_ms.or(alert.announced_ms);
                    alert.acknowledged = old.acknowledged;
                    alert.silenced = old.silenced;
                    if old.state == State::Firing {
                        alert.state = State::Firing;
                    }
                }
                None => {
                    self.alerts.insert(
                        key,
                        Alert {
                            // The resolve timer starts again from the restart.
                            last_true_ms: now_ms,
                            inhibited_by: None,
                            ..old
                        },
                    );
                }
            }
        }
        taken
    }

    /// Open alerts: pending and firing.
    pub fn alerts(&self) -> impl Iterator<Item = &Alert> {
        self.alerts.values()
    }

    /// Open alerts per rule and state, how many are held back, transitions and messages, as metrics.
    #[must_use]
    pub fn render(&self, rules: &[String], now_ms: i64) -> String {
        let mut out = String::new();
        for rule in rules {
            let of_rule = || self.alerts.values().filter(move |a| &a.rule == rule);
            // Rule ids are limited to [a-z0-9_] by the schema.
            for state in [State::Pending, State::Firing] {
                let count = of_rule().filter(|a| a.state == state).count();
                let _ = writeln!(
                    out,
                    "isp_monitor_alerts{{rule=\"{rule}\",state=\"{}\"}} {count}",
                    state.as_str()
                );
            }
            for (reason, count) in [
                (
                    "acknowledged",
                    of_rule().filter(|a| a.acknowledged.is_some()).count(),
                ),
                (
                    "silenced",
                    of_rule().filter(|a| a.silenced_at(now_ms)).count(),
                ),
                (
                    "inhibited",
                    of_rule().filter(|a| a.inhibited_by.is_some()).count(),
                ),
            ] {
                let _ = writeln!(
                    out,
                    "isp_monitor_alerts_held{{rule=\"{rule}\",reason=\"{reason}\"}} {count}"
                );
            }
        }
        for kind in Kind::ALL {
            let _ = writeln!(
                out,
                "isp_monitor_alert_events_total{{kind=\"{}\"}} {}",
                kind.as_str(),
                self.counts.get(kind.as_str()).copied().unwrap_or(0)
            );
        }
        let _ = writeln!(out, "isp_monitor_messages_total {}", self.messages);
        out
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;
    use crate::checks::Finding;

    const SECOND: i64 = 1000;
    const MINUTE: i64 = 60 * SECOND;
    const HOUR: i64 = 60 * MINUTE;
    const START: i64 = 1_800_000_000_000;

    fn lifecycle(for_seconds: u64) -> Lifecycle {
        let text = format!(
            "version: 1\ndefaults: {{repeat_hours: 4, resolve_after_seconds: 60}}\nrules:\n  - {{id: pipeline_down, \
             check: service_not_ready, where: {{service: [isp-forward]}}, condition: {{for_seconds: {for_seconds}}}, \
             severity: critical, notify: [noc], inhibits: [DeviceSilent]}}\n  - {{id: device_silent, \
             check: device_silent, severity: per_device, notify: [noc]}}\n"
        );
        let groups: BTreeSet<String> = ["noc".to_owned(), "management".to_owned()].into();
        Lifecycle::new(&RulesFile::parse(&text, &groups).expect("rules"))
    }

    fn finding(subject: &str, level: Level, notify: &[&str]) -> Finding {
        Finding {
            subject: subject.to_owned(),
            level,
            notify: notify.iter().map(|g| (*g).to_owned()).collect(),
            summary: format!("{subject} summary"),
            value: 1.0,
        }
    }

    fn pipeline(subjects: &[&str], missing: bool) -> Outcome {
        Outcome {
            rule: "pipeline_down".to_owned(),
            alert: "PipelineDown".to_owned(),
            missing: missing.then(|| "isp-forward did not answer".to_owned()),
            findings: subjects
                .iter()
                .map(|s| finding(s, Level::Critical, &["noc"]))
                .collect(),
        }
    }

    fn devices(findings: Vec<Finding>) -> Outcome {
        Outcome {
            rule: "device_silent".to_owned(),
            alert: "DeviceSilent".to_owned(),
            missing: None,
            findings,
        }
    }

    fn outcome(subjects: &[&str], missing: bool) -> Vec<Outcome> {
        vec![pipeline(subjects, missing)]
    }

    /// Kind and subject of each event, with `quiet` for events that announce nothing.
    fn kinds(events: &[Event]) -> Vec<(String, &str)> {
        events
            .iter()
            .map(|e| {
                let quiet = if e.announce { "" } else { " quiet" };
                (
                    format!("{}{quiet}", e.kind.as_str()),
                    e.alert.subject.as_str(),
                )
            })
            .collect()
    }

    fn pairs(list: &[(&str, &'static str)]) -> Vec<(String, &'static str)> {
        list.iter().map(|(k, s)| ((*k).to_owned(), *s)).collect()
    }

    #[test]
    fn an_alert_waits_out_for_seconds_then_fires_once() {
        let mut life = lifecycle(60);
        assert!(
            life.update(START, &outcome(&["isp-forward"], false))
                .is_empty()
        );
        assert_eq!(life.alerts().next().expect("pending").state, State::Pending);
        assert!(
            life.update(START + 59 * SECOND, &outcome(&["isp-forward"], false))
                .is_empty()
        );
        let fired = life.update(START + 60 * SECOND, &outcome(&["isp-forward"], false));
        assert_eq!(kinds(&fired), pairs(&[("fired", "isp-forward")]));
        assert!(
            life.update(START + 75 * SECOND, &outcome(&["isp-forward"], false))
                .is_empty()
        );
    }

    #[test]
    fn a_pending_alert_that_clears_is_dropped_without_a_message() {
        let mut life = lifecycle(60);
        life.update(START, &outcome(&["isp-forward"], false));
        assert!(
            life.update(START + 30 * SECOND, &outcome(&[], false))
                .is_empty()
        );
        assert_eq!(life.alerts().count(), 0);
        // It starts again from zero.
        life.update(START + 45 * SECOND, &outcome(&["isp-forward"], false));
        assert!(
            life.update(START + 100 * SECOND, &outcome(&["isp-forward"], false))
                .is_empty()
        );
        assert_eq!(
            kinds(&life.update(START + 105 * SECOND, &outcome(&["isp-forward"], false))),
            pairs(&[("fired", "isp-forward")])
        );
    }

    #[test]
    fn a_firing_alert_resolves_only_after_resolve_after_seconds_false() {
        let mut life = lifecycle(0);
        assert_eq!(
            kinds(&life.update(START, &outcome(&["isp-forward"], false))),
            pairs(&[("fired", "isp-forward")])
        );
        assert!(
            life.update(START + 30 * SECOND, &outcome(&[], false))
                .is_empty()
        );
        // True again before 60 s: still the same firing alert, no new message.
        assert!(
            life.update(START + 45 * SECOND, &outcome(&["isp-forward"], false))
                .is_empty()
        );
        assert!(
            life.update(START + 100 * SECOND, &outcome(&[], false))
                .is_empty()
        );
        let resolved = life.update(START + 105 * SECOND, &outcome(&[], false));
        assert_eq!(kinds(&resolved), pairs(&[("resolved", "isp-forward")]));
        assert_eq!(life.alerts().count(), 0);
    }

    #[test]
    fn missing_data_keeps_every_alert_as_it_is() {
        let mut life = lifecycle(60);
        life.update(START, &outcome(&["isp-forward"], false));
        // Pending stays pending: no fire on missing data, and no drop either.
        assert!(
            life.update(START + 90 * SECOND, &outcome(&[], true))
                .is_empty()
        );
        assert_eq!(life.alerts().next().expect("pending").state, State::Pending);
        let mut life = lifecycle(0);
        life.update(START, &outcome(&["isp-forward"], false));
        // Firing stays firing however long the data is missing.
        assert!(life.update(START + HOUR, &outcome(&[], true)).is_empty());
        assert_eq!(life.alerts().next().expect("firing").state, State::Firing);
    }

    #[test]
    fn a_still_firing_alert_repeats_every_repeat_hours() {
        let mut life = lifecycle(0);
        life.update(START, &outcome(&["isp-forward"], false));
        assert!(
            life.update(START + 4 * HOUR - SECOND, &outcome(&["isp-forward"], false))
                .is_empty()
        );
        assert_eq!(
            kinds(&life.update(START + 4 * HOUR, &outcome(&["isp-forward"], false))),
            pairs(&[("repeated", "isp-forward")])
        );
        assert!(
            life.update(START + 5 * HOUR, &outcome(&["isp-forward"], false))
                .is_empty()
        );
        assert_eq!(
            kinds(&life.update(START + 8 * HOUR, &outcome(&["isp-forward"], false))),
            pairs(&[("repeated", "isp-forward")])
        );
    }

    #[test]
    fn an_acknowledged_alert_stops_repeating_but_its_resolution_is_announced() {
        let mut life = lifecycle(0);
        assert!(
            life.acknowledge("pipeline_down", "isp-forward", "noc-1", "on it", START)
                .is_err()
        );
        life.update(START, &outcome(&["isp-forward"], false));
        let ack = life
            .acknowledge(
                "pipeline_down",
                "isp-forward",
                "noc-1",
                "restarting Kafka",
                START + MINUTE,
            )
            .expect("acknowledge");
        assert_eq!((ack.kind, ack.announce), (Kind::Acknowledged, false));
        let by = ack.alert.acknowledged.expect("who");
        assert_eq!(
            (by.by.as_str(), by.comment.as_str()),
            ("noc-1", "restarting Kafka")
        );
        assert!(
            life.update(START + 9 * HOUR, &outcome(&["isp-forward"], false))
                .is_empty()
        );
        life.update(START + 9 * HOUR + 10 * SECOND, &outcome(&[], false));
        let resolved = life.update(START + 9 * HOUR + 70 * SECOND, &outcome(&[], false));
        assert_eq!(kinds(&resolved), pairs(&[("resolved", "isp-forward")]));
        // A pending alert cannot be acknowledged.
        let mut life = lifecycle(60);
        life.update(START, &outcome(&["isp-forward"], false));
        assert!(
            life.acknowledge("pipeline_down", "isp-forward", "noc-1", "", START)
                .is_err()
        );
    }

    #[test]
    fn a_silenced_alert_announces_nothing_until_the_silence_ends() {
        let mut life = lifecycle(60);
        life.update(START, &outcome(&["isp-forward"], false));
        assert!(
            life.silence("pipeline_down", "isp-forward", START, "noc-1", "", START)
                .is_err()
        );
        let silenced = life
            .silence(
                "pipeline_down",
                "isp-forward",
                START + HOUR,
                "noc-1",
                "maintenance",
                START,
            )
            .expect("silence");
        assert_eq!((silenced.kind, silenced.announce), (Kind::Silenced, false));
        // It fires while silenced: recorded, not announced.
        let fired = life.update(START + MINUTE, &outcome(&["isp-forward"], false));
        assert_eq!(kinds(&fired), pairs(&[("fired quiet", "isp-forward")]));
        assert!(
            life.update(START + 30 * MINUTE, &outcome(&["isp-forward"], false))
                .is_empty()
        );
        // The silence ends and it still fires: now it is announced.
        let late = life.update(START + HOUR, &outcome(&["isp-forward"], false));
        assert_eq!(kinds(&late), pairs(&[("fired", "isp-forward")]));
        assert!(life.alerts().next().expect("open").silenced.is_none());
    }

    #[test]
    fn a_resolution_is_announced_only_if_the_firing_was() {
        let mut life = lifecycle(0);
        life.update(START, &outcome(&[], false));
        let first = life.update(START, &outcome(&["isp-forward"], false));
        assert_eq!(kinds(&first), pairs(&[("fired", "isp-forward")]));
        life.silence(
            "pipeline_down",
            "isp-forward",
            START + HOUR,
            "noc-1",
            "",
            START,
        )
        .expect("silence");
        life.update(START + SECOND, &outcome(&[], false));
        // Resolved while silenced: recorded, not announced.
        let resolved = life.update(START + 2 * MINUTE, &outcome(&[], false));
        assert_eq!(
            kinds(&resolved),
            pairs(&[("resolved quiet", "isp-forward")])
        );
        // Fired and resolved within one silence: neither is announced.
        let mut life = lifecycle(60);
        life.update(START, &outcome(&["isp-forward"], false));
        life.silence(
            "pipeline_down",
            "isp-forward",
            START + HOUR,
            "noc-1",
            "",
            START,
        )
        .expect("silence");
        assert_eq!(
            kinds(&life.update(START + MINUTE, &outcome(&["isp-forward"], false))),
            pairs(&[("fired quiet", "isp-forward")])
        );
        assert!(
            life.update(START + MINUTE + 30 * SECOND, &outcome(&[], false))
                .is_empty()
        );
        assert_eq!(
            kinds(&life.update(START + 2 * MINUTE, &outcome(&[], false))),
            pairs(&[("resolved quiet", "isp-forward")])
        );
    }

    #[test]
    fn pipeline_down_inhibits_device_alerts_and_lifting_it_announces_what_still_fires() {
        let mut life = lifecycle(0);
        let silent = |ids: &[&str]| {
            devices(
                ids.iter()
                    .map(|id| finding(id, Level::Warning, &["noc"]))
                    .collect(),
            )
        };
        // The pipeline is down and ten devices look silent in the same poll: one PipelineDown message only.
        let ids: Vec<String> = (1..=10).map(|n| format!("dev-{n}")).collect();
        let ids: Vec<&str> = ids.iter().map(String::as_str).collect();
        let events = life.update(START, &[pipeline(&["isp-forward"], false), silent(&ids)]);
        let announced: Vec<&Event> = events.iter().filter(|e| e.announce).collect();
        assert_eq!(announced.len(), 1);
        assert_eq!(announced[0].alert.alert, "PipelineDown");
        assert_eq!(events.iter().filter(|e| !e.announce).count(), 10);
        assert!(
            life.alerts()
                .filter(|a| a.alert == "DeviceSilent")
                .all(|a| a.inhibited_by.as_deref() == Some("PipelineDown isp-forward"))
        );
        // The pipeline recovers. dev-1 is really silent; the others send again and resolve quietly, because
        // they were never announced.
        life.update(
            START + 10 * SECOND,
            &[pipeline(&[], false), silent(&["dev-1"])],
        );
        let events = life.update(
            START + 80 * SECOND,
            &[pipeline(&[], false), silent(&["dev-1"])],
        );
        let messages = group(&events);
        let summary: Vec<(Kind, &str, usize)> = messages
            .iter()
            .map(|m| (m.kind, m.alert.as_str(), m.subjects.len()))
            .collect();
        assert_eq!(
            summary,
            [
                (Kind::Fired, "DeviceSilent", 1),
                (Kind::Resolved, "PipelineDown", 1)
            ]
        );
        assert_eq!(
            events
                .iter()
                .filter(|e| e.kind == Kind::Resolved && !e.announce)
                .count(),
            9
        );
        let later = life.update(
            START + 200 * SECOND,
            &[pipeline(&[], false), silent(&["dev-1"])],
        );
        assert!(later.iter().all(|e| !e.announce), "{:?}", kinds(&later));
    }

    #[test]
    fn grouping_lists_every_subject_once_per_alert_kind_and_groups() {
        let mut life = lifecycle(0);
        let events = life.update(
            START,
            &[devices(vec![
                finding("dev-3", Level::Warning, &["noc"]),
                finding("dev-1", Level::Critical, &["noc"]),
                finding("dev-2", Level::Warning, &["noc", "management"]),
            ])],
        );
        let messages = group(&events);
        assert_eq!(messages.len(), 2, "{messages:?}");
        let noc = messages.iter().find(|m| m.notify == ["noc"]).expect("noc");
        assert_eq!(noc.level, Level::Critical);
        let listed: Vec<&str> = noc.subjects.iter().map(|(s, _)| s.as_str()).collect();
        assert_eq!(listed, ["dev-1", "dev-3"]);
        let both = messages.iter().find(|m| m.notify.len() == 2).expect("both");
        assert_eq!((both.level, both.subjects.len()), (Level::Warning, 1));
        let text = life.render(&["device_silent".to_owned()], START);
        assert!(text.contains("isp_monitor_messages_total 2"), "{text}");
    }

    #[test]
    fn restored_alerts_are_not_announced_again_and_keep_acknowledgement() {
        let mut before = lifecycle(0);
        before.update(START, &outcome(&["isp-forward"], false));
        before
            .acknowledge(
                "pipeline_down",
                "isp-forward",
                "noc-1",
                "on it",
                START + SECOND,
            )
            .expect("acknowledge");
        let mut stored: Vec<Alert> = before.alerts().cloned().collect();
        let mut gone = stored[0].clone();
        gone.rule = "removed_rule".to_owned();
        stored.push(gone);
        // A new process: the alert is taken back as firing, and the next match announces nothing.
        let mut after = lifecycle(0);
        assert_eq!(after.restore(stored, START + MINUTE), 1);
        let events = after.update(START + MINUTE + SECOND, &outcome(&["isp-forward"], false));
        assert!(events.is_empty(), "{:?}", kinds(&events));
        let alert = after.alerts().next().expect("restored");
        assert_eq!(alert.state, State::Firing);
        assert_eq!(
            alert.acknowledged.as_ref().map(|a| a.by.as_str()),
            Some("noc-1")
        );
        // It still resolves, and that is announced, because its firing was.
        after.update(START + 2 * MINUTE, &outcome(&[], false));
        let resolved = after.update(START + 4 * MINUTE, &outcome(&[], false));
        assert_eq!(kinds(&resolved), pairs(&[("resolved", "isp-forward")]));
    }

    #[test]
    fn a_reload_keeps_the_alerts_of_rules_that_stay_and_drops_the_rest() {
        let mut life = lifecycle(0);
        life.update(
            START,
            &[
                pipeline(&["isp-forward"], false),
                devices(vec![finding("dev-1", Level::Warning, &["noc"])]),
            ],
        );
        let only_pipeline = RulesFile::parse(
            "version: 1\ndefaults: {repeat_hours: 4, resolve_after_seconds: 60}\nrules:\n  - {id: pipeline_down, \
             check: service_not_ready, where: {service: [isp-forward]}, severity: critical, notify: [noc]}\n",
            &["noc".to_owned()].into(),
        )
        .expect("rules");
        assert_eq!(life.replace(&only_pipeline, START + MINUTE), (1, 1));
        // The kept alert is not announced again.
        assert!(
            life.update(
                START + MINUTE + SECOND,
                &[pipeline(&["isp-forward"], false)]
            )
            .is_empty()
        );
        assert_eq!(life.alerts().count(), 1);
        // The counters survive the switch.
        assert!(
            life.render(&["pipeline_down".to_owned()], START)
                .contains("kind=\"fired\"} 2")
        );
    }

    #[test]
    fn each_subject_is_its_own_alert_and_metrics_count_them() {
        let mut life = lifecycle(0);
        let fired = life.update(
            START,
            &outcome(&["isp-segment-writer@0", "isp-segment-writer@1"], false),
        );
        assert_eq!(fired.len(), 2);
        assert_eq!(group(&fired).len(), 1, "both writers in one message");
        life.update(
            START + 61 * SECOND,
            &outcome(&["isp-segment-writer@1"], false),
        );
        life.silence(
            "pipeline_down",
            "isp-segment-writer@1",
            START + HOUR,
            "noc-1",
            "",
            START + 61 * SECOND,
        )
        .expect("silence");
        let text = life.render(&["pipeline_down".to_owned()], START + 62 * SECOND);
        for want in [
            "isp_monitor_alerts{rule=\"pipeline_down\",state=\"firing\"} 1",
            "isp_monitor_alerts_held{rule=\"pipeline_down\",reason=\"silenced\"} 1",
            "isp_monitor_alert_events_total{kind=\"fired\"} 2",
            "isp_monitor_alert_events_total{kind=\"resolved\"} 1",
            "isp_monitor_alert_events_total{kind=\"silenced\"} 1",
            "isp_monitor_messages_total 2",
        ] {
            assert!(text.contains(want), "{want} in\n{text}");
        }
        assert_eq!(
            crate::parse::parse(&text, &crate::parse::Limits::default()).malformed,
            0
        );
    }
}
