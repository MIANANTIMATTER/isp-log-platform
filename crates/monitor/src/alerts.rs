//! The alert lifecycle, part 1 (Step 1.10b2b1, ADR 0022 decision 9). Each rule's matches become alerts, one
//! per rule and subject:
//!
//! - **pending:** the condition holds, waiting out the rule's `for_seconds`;
//! - **firing:** it held for `for_seconds`;
//! - **resolved:** after firing, the condition stayed false for `resolve_after_seconds`.
//!
//! A pending alert whose condition goes false is dropped, because nothing was ever announced. A firing alert
//! is announced again every `repeat_hours`. While a rule's data is missing, its alerts keep their state:
//! missing data is neither a match nor a recovery.
//!
//! Acknowledge, silence, inhibition and grouping follow in Step 1.10b2b2. Messages are sent in Step 1.10b4.

use std::collections::{BTreeMap, HashSet};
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
    /// When it last fired or was repeated.
    pub announced_ms: Option<i64>,
    /// When the condition was last seen true.
    pub last_true_ms: i64,
}

/// What happened to an alert.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    /// It started firing.
    Fired,
    /// It is still firing, `repeat_hours` after it was last announced.
    Repeated,
    /// It stopped firing.
    Resolved,
}

impl Kind {
    /// `fired`, `repeated` or `resolved`.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Fired => "fired",
            Self::Repeated => "repeated",
            Self::Resolved => "resolved",
        }
    }
}

/// One transition, to be stored (Step 1.10b3) and sent (Step 1.10b4).
#[derive(Debug, Clone, PartialEq)]
pub struct Event {
    /// When it happened.
    pub at_ms: i64,
    /// What happened.
    pub kind: Kind,
    /// The alert after the transition.
    pub alert: Alert,
}

#[derive(Debug, Clone, Copy)]
struct Timing {
    for_ms: i64,
}

/// Every open alert, and the timing that moves them.
#[derive(Debug)]
pub struct Lifecycle {
    timing: BTreeMap<String, Timing>,
    resolve_after_ms: i64,
    repeat_ms: i64,
    alerts: BTreeMap<(String, String), Alert>,
    counts: BTreeMap<&'static str, u64>,
}

fn ms(seconds: u64) -> i64 {
    i64::try_from(seconds.saturating_mul(1000)).unwrap_or(i64::MAX)
}

impl Lifecycle {
    /// A lifecycle for the rules of one file, with its defaults.
    #[must_use]
    pub fn new(file: &RulesFile) -> Self {
        Self {
            timing: file
                .rules
                .iter()
                .map(|rule| {
                    let timing = Timing {
                        for_ms: ms(rule.condition.for_seconds),
                    };
                    (rule.id.clone(), timing)
                })
                .collect(),
            resolve_after_ms: ms(file.defaults.resolve_after_seconds),
            repeat_ms: ms(u64::from(file.defaults.repeat_hours) * 3600),
            alerts: BTreeMap::new(),
            counts: BTreeMap::new(),
        }
    }

    /// Moves every alert on by one poll's outcomes, and returns the transitions in a stable order.
    pub fn update(&mut self, now_ms: i64, outcomes: &[Outcome]) -> Vec<Event> {
        let mut events = Vec::new();
        for outcome in outcomes {
            let for_ms = self.timing.get(&outcome.rule).map_or(0, |t| t.for_ms);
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
                    _ if outcome.missing.is_some() && alert.state == State::Pending => {}
                    State::Pending if !holds => gone.push(key.clone()),
                    State::Pending if now_ms - alert.since_ms >= for_ms => {
                        alert.state = State::Firing;
                        alert.announced_ms = Some(now_ms);
                        events.push(Event {
                            at_ms: now_ms,
                            kind: Kind::Fired,
                            alert: alert.clone(),
                        });
                    }
                    State::Pending => {}
                    State::Firing
                        if !holds
                            && outcome.missing.is_none()
                            && now_ms - alert.last_true_ms >= self.resolve_after_ms =>
                    {
                        gone.push(key.clone());
                        events.push(Event {
                            at_ms: now_ms,
                            kind: Kind::Resolved,
                            alert: alert.clone(),
                        });
                    }
                    State::Firing
                        if alert
                            .announced_ms
                            .is_some_and(|at| now_ms - at >= self.repeat_ms) =>
                    {
                        alert.announced_ms = Some(now_ms);
                        events.push(Event {
                            at_ms: now_ms,
                            kind: Kind::Repeated,
                            alert: alert.clone(),
                        });
                    }
                    State::Firing => {}
                }
            }
            for key in gone {
                self.alerts.remove(&key);
            }
        }
        for event in &events {
            *self.counts.entry(event.kind.as_str()).or_default() += 1;
        }
        events
    }

    /// Open alerts: pending and firing.
    pub fn alerts(&self) -> impl Iterator<Item = &Alert> {
        self.alerts.values()
    }

    /// Open alerts per rule and state, and transitions so far, as monitor metrics.
    #[must_use]
    pub fn render(&self, rules: &[String]) -> String {
        let mut out = String::new();
        for rule in rules {
            for state in [State::Pending, State::Firing] {
                let count = self
                    .alerts
                    .values()
                    .filter(|a| &a.rule == rule && a.state == state)
                    .count();
                // Rule ids are limited to [a-z0-9_] by the schema.
                let _ = writeln!(
                    out,
                    "isp_monitor_alerts{{rule=\"{rule}\",state=\"{}\"}} {count}",
                    state.as_str()
                );
            }
        }
        for kind in [Kind::Fired, Kind::Repeated, Kind::Resolved] {
            let _ = writeln!(
                out,
                "isp_monitor_alert_events_total{{kind=\"{}\"}} {}",
                kind.as_str(),
                self.counts.get(kind.as_str()).copied().unwrap_or(0)
            );
        }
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
    const START: i64 = 1_800_000_000_000;

    fn lifecycle(for_seconds: u64) -> Lifecycle {
        let text = format!(
            "version: 1\ndefaults: {{repeat_hours: 4, resolve_after_seconds: 60}}\nrules:\n  - {{id: pipeline_down, \
             check: service_not_ready, where: {{service: [isp-forward]}}, condition: {{for_seconds: {for_seconds}}}, \
             severity: critical, notify: [noc]}}\n"
        );
        let groups: BTreeSet<String> = ["noc".to_owned()].into();
        Lifecycle::new(&RulesFile::parse(&text, &groups).expect("rules"))
    }

    fn outcome(subjects: &[&str], missing: bool) -> Vec<Outcome> {
        vec![Outcome {
            rule: "pipeline_down".to_owned(),
            alert: "PipelineDown".to_owned(),
            missing: missing.then(|| "isp-forward did not answer".to_owned()),
            findings: subjects
                .iter()
                .map(|s| Finding {
                    subject: (*s).to_owned(),
                    level: Level::Critical,
                    notify: vec!["noc".to_owned()],
                    summary: format!("{s} is not ready"),
                    value: 1.0,
                })
                .collect(),
        }]
    }

    fn kinds(events: &[Event]) -> Vec<(&'static str, &str)> {
        events
            .iter()
            .map(|e| (e.kind.as_str(), e.alert.subject.as_str()))
            .collect()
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
        assert_eq!(kinds(&fired), [("fired", "isp-forward")]);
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
            [("fired", "isp-forward")]
        );
    }

    #[test]
    fn a_firing_alert_resolves_only_after_resolve_after_seconds_false() {
        let mut life = lifecycle(0);
        assert_eq!(
            kinds(&life.update(START, &outcome(&["isp-forward"], false))),
            [("fired", "isp-forward")]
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
        assert_eq!(kinds(&resolved), [("resolved", "isp-forward")]);
        assert_eq!(life.alerts().count(), 0);
    }

    #[test]
    fn missing_data_keeps_every_alert_as_it_is() {
        let mut life = lifecycle(60);
        life.update(START, &outcome(&["isp-forward"], false));
        life.update(START, &outcome(&["isp-segment-writer@0"], false));
        // Pending stays pending: no fire on missing data, no drop either.
        assert!(
            life.update(START + 90 * SECOND, &outcome(&[], true))
                .is_empty()
        );
        assert_eq!(life.alerts().count(), 1);
        let mut life = lifecycle(0);
        life.update(START, &outcome(&["isp-forward"], false));
        // Firing stays firing however long the data is missing.
        assert!(
            life.update(START + 3600 * SECOND, &outcome(&[], true))
                .is_empty()
        );
        assert_eq!(life.alerts().next().expect("firing").state, State::Firing);
    }

    #[test]
    fn a_still_firing_alert_repeats_every_repeat_hours() {
        let mut life = lifecycle(0);
        life.update(START, &outcome(&["isp-forward"], false));
        let hour = 3600 * SECOND;
        assert!(
            life.update(START + 4 * hour - SECOND, &outcome(&["isp-forward"], false))
                .is_empty()
        );
        assert_eq!(
            kinds(&life.update(START + 4 * hour, &outcome(&["isp-forward"], false))),
            [("repeated", "isp-forward")]
        );
        assert!(
            life.update(START + 5 * hour, &outcome(&["isp-forward"], false))
                .is_empty()
        );
        assert_eq!(
            kinds(&life.update(START + 8 * hour, &outcome(&["isp-forward"], false))),
            [("repeated", "isp-forward")]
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
        life.update(
            START + 61 * SECOND,
            &outcome(&["isp-segment-writer@1"], false),
        );
        let text = life.render(&["pipeline_down".to_owned()]);
        assert!(
            text.contains("isp_monitor_alerts{rule=\"pipeline_down\",state=\"firing\"} 1"),
            "{text}"
        );
        assert!(
            text.contains("isp_monitor_alert_events_total{kind=\"fired\"} 2"),
            "{text}"
        );
        assert!(
            text.contains("isp_monitor_alert_events_total{kind=\"resolved\"} 1"),
            "{text}"
        );
        assert_eq!(
            crate::parse::parse(&text, &crate::parse::Limits::default()).malformed,
            0
        );
    }
}
