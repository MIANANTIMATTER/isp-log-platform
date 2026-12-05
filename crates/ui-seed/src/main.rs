//! `isp-ui-seed`: **development only.** Stores the fictional UI seed's quarantine records and alert history
//! (Phase 2 part 2.0b2b) through the platform's own code, so the UI is built against data in exactly the shape
//! production writes:
//!
//! - `quarantine` reads `isp-parse --quarantine` output, writes quarantine files with the store's own writer
//!   (`segment_writer::quarantine::write_file`) and registers them with the catalog's own function
//!   (`catalog::quarantine::register`), one transaction per file.
//! - `alerts` plays a fictional timeline of rule results, one poll per minute, through the monitor's own alert
//!   lifecycle (fire, repeat, acknowledge, silence, resolve) and writes it with the monitor's own history writer.
//!
//! It is never packaged, never built by `make build-static` and never run on a server. Called by
//! `scripts/ui_seed.py`, with fictional data only.
#![deny(unsafe_code, clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::collections::{BTreeMap, BTreeSet};
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use catalog::CatalogConfig;
use common::canonical::v1::QuarantineRecord;
use monitor::alerts::Lifecycle;
use monitor::checks::{Finding, Level, Outcome};
use monitor::history::History;
use monitor::rules::RulesFile;
use monitor::settings::MonitorSettings;
use segment_writer::quarantine::{StoredRecord, reason_name, write_file};
use serde::Deserialize;

const USAGE: &str = "isp-ui-seed: DEVELOPMENT ONLY, fictional UI seed (scripts/ui_seed.py)

USAGE:
  isp-ui-seed quarantine --config platform.yaml --input quarantine.jsonl [--input ...]
  isp-ui-seed alerts     --config platform.yaml --rules alert-rules.yaml --timeline timeline.json

EXIT CODES:
  0 ok   1 I/O or database error   2 usage or invalid input";

const WRITER: &str = "ui-seed";
const MAX_RECORDS: usize = 1_000_000;
const MAX_LINE_BYTES: usize = 1 << 20;
const RECORDS_PER_FILE: usize = 1000;
const MAX_POLLS: i64 = 100_000;
const MAX_EPISODES: usize = 1000;

enum Error {
    Usage(String),
    Failed(String),
}

fn failed(e: impl std::fmt::Display) -> Error {
    Error::Failed(e.to_string())
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let result = match args.first().map(String::as_str) {
        Some("quarantine") => options(&args[1..]).and_then(|o| quarantine(&o)),
        Some("alerts") => options(&args[1..]).and_then(|o| alerts(&o)),
        Some("-h" | "--help") => {
            println!("{USAGE}");
            return ExitCode::SUCCESS;
        }
        _ => Err(Error::Usage("expected quarantine or alerts".to_owned())),
    };
    match result {
        Ok(report) => {
            println!("{report}");
            ExitCode::SUCCESS
        }
        Err(Error::Usage(message)) => {
            eprintln!("error: {message}\n\n{USAGE}");
            ExitCode::from(2)
        }
        Err(Error::Failed(message)) => {
            eprintln!("error: {message}");
            ExitCode::from(1)
        }
    }
}

/// `--name value` pairs; a name may repeat.
fn options(args: &[String]) -> Result<BTreeMap<String, Vec<String>>, Error> {
    let mut out: BTreeMap<String, Vec<String>> = BTreeMap::new();
    let mut it = args.iter();
    while let Some(name) = it.next() {
        let Some(key) = name.strip_prefix("--") else {
            return Err(Error::Usage(format!("unexpected argument {name}")));
        };
        let value = it
            .next()
            .ok_or_else(|| Error::Usage(format!("{name} needs a value")))?;
        out.entry(key.to_owned()).or_default().push(value.clone());
    }
    Ok(out)
}

fn one(options: &BTreeMap<String, Vec<String>>, name: &str) -> Result<PathBuf, Error> {
    match options.get(name).map(Vec::as_slice) {
        Some([value]) => Ok(PathBuf::from(value)),
        _ => Err(Error::Usage(format!("--{name} is needed once"))),
    }
}

fn day_and_hour(record: &QuarantineRecord) -> Result<(String, String), Error> {
    let seconds = record
        .receive_time_utc
        .as_ref()
        .map(|t| t.seconds)
        .ok_or_else(|| Error::Usage(format!("{} has no receive time", record.quarantine_id)))?;
    let time = jiff::Timestamp::from_second(seconds)
        .map_err(|e| Error::Usage(format!("{}: {e}", record.quarantine_id)))?
        .to_zoned(jiff::tz::TimeZone::UTC);
    Ok((
        time.strftime("%Y/%m/%d").to_string(),
        time.strftime("%Y%m%d%H").to_string(),
    ))
}

fn quarantine(options: &BTreeMap<String, Vec<String>>) -> Result<String, Error> {
    let config = one(options, "config")?;
    let inputs = options
        .get("input")
        .ok_or_else(|| Error::Usage("--input is needed".to_owned()))?;
    let root = catalog::quarantine::root_from_config(&config).map_err(failed)?;

    // Grouped by receive hour, as the store groups by the day it writes.
    let mut hours: BTreeMap<(String, String), Vec<StoredRecord>> = BTreeMap::new();
    let mut total = 0usize;
    for input in inputs {
        let file = File::open(input).map_err(|e| failed(format!("cannot open {input}: {e}")))?;
        for (number, line) in BufReader::new(file).lines().enumerate() {
            let line = line.map_err(|e| failed(format!("cannot read {input}: {e}")))?;
            if line.len() > MAX_LINE_BYTES {
                return Err(Error::Usage(format!("{input}:{} is too long", number + 1)));
            }
            total += 1;
            if total > MAX_RECORDS {
                return Err(Error::Usage(format!("more than {MAX_RECORDS} records")));
            }
            let record: QuarantineRecord = serde_json::from_str(&line)
                .map_err(|e| Error::Usage(format!("{input}:{}: {e}", number + 1)))?;
            let key = day_and_hour(&record)?;
            let offset = i64::try_from(total).map_err(failed)?;
            hours.entry(key).or_default().push(StoredRecord {
                record,
                topic: WRITER.to_owned(),
                partition: 0,
                offset,
            });
        }
    }

    let mut client = CatalogConfig::load(&config)
        .map_err(failed)?
        .connect()
        .map_err(failed)?;
    let mut files = 0u64;
    let mut by_reason: BTreeMap<String, u64> = BTreeMap::new();
    for ((day, hour), records) in &hours {
        for (part, chunk) in records.chunks(RECORDS_PER_FILE).enumerate() {
            let name = format!("{WRITER}-{hour}-{part:04}");
            let written = write_file(&root, day, &name, WRITER, chunk).map_err(failed)?;
            let mut tx = client.transaction().map_err(failed)?;
            catalog::quarantine::register(&mut tx, &written, WRITER).map_err(failed)?;
            tx.commit().map_err(failed)?;
            files += 1;
            for record in chunk {
                *by_reason
                    .entry(reason_name(record.record.reason))
                    .or_default() += 1;
            }
        }
    }
    Ok(serde_json::json!({"files": files, "records": total, "by_reason": by_reason}).to_string())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Timeline {
    start: String,
    end: String,
    poll_seconds: i64,
    episodes: Vec<Episode>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Episode {
    rule: String,
    subject: String,
    level: String,
    summary: String,
    value: f64,
    from: String,
    to: Option<String>,
    acknowledge: Option<Action>,
    silence: Option<Action>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Action {
    at: String,
    by: String,
    comment: String,
    until: Option<String>,
}

fn ms(text: &str) -> Result<i64, Error> {
    text.parse::<jiff::Timestamp>()
        .map(jiff::Timestamp::as_millisecond)
        .map_err(|e| Error::Usage(format!("invalid time {text}: {e}")))
}

fn alerts(options: &BTreeMap<String, Vec<String>>) -> Result<String, Error> {
    let config = one(options, "config")?;
    let rules_path = one(options, "rules")?;
    let timeline_path = one(options, "timeline")?;
    let settings = MonitorSettings::load(&config).map_err(failed)?;
    let history_settings = settings
        .history
        .clone()
        .ok_or_else(|| Error::Usage("monitor.history is not set".to_owned()))?;
    let file = RulesFile::load(&rules_path, &settings.notify_groups).map_err(failed)?;
    let timeline: Timeline = read_json(&timeline_path)?;
    if timeline.episodes.len() > MAX_EPISODES {
        return Err(Error::Usage(format!("more than {MAX_EPISODES} episodes")));
    }
    let rules: BTreeMap<&str, (&str, &[String])> = file
        .rules
        .iter()
        .map(|r| (r.id.as_str(), (r.alert.as_str(), r.notify.as_slice())))
        .collect();
    for episode in &timeline.episodes {
        if !rules.contains_key(episode.rule.as_str()) {
            return Err(Error::Usage(format!(
                "no rule {} in {}",
                episode.rule,
                rules_path.display()
            )));
        }
        if !matches!(episode.level.as_str(), "critical" | "warning") {
            return Err(Error::Usage(format!(
                "level {} is not critical or warning",
                episode.level
            )));
        }
    }
    let (start, end, step) = (
        ms(&timeline.start)?,
        ms(&timeline.end)?,
        timeline.poll_seconds * 1000,
    );
    if step <= 0 || end <= start || (end - start) / step > MAX_POLLS {
        return Err(Error::Usage(
            "start, end or poll_seconds out of range".to_owned(),
        ));
    }

    let mut lifecycle = Lifecycle::new(&file);
    let mut history = History::new(history_settings, 100_000);
    let mut done: BTreeSet<(usize, &str)> = BTreeSet::new();
    let mut now = start;
    let mut kinds: BTreeMap<&'static str, u64> = BTreeMap::new();
    while now <= end {
        let mut outcomes = Vec::new();
        for (rule, (alert, notify)) in &rules {
            let findings = timeline
                .episodes
                .iter()
                .filter(|e| e.rule == *rule)
                .map(|e| -> Result<Option<Finding>, Error> {
                    let active = ms(&e.from)? <= now
                        && e.to.as_deref().map(ms).transpose()?.is_none_or(|t| now < t);
                    Ok(active.then(|| Finding {
                        subject: e.subject.clone(),
                        level: if e.level == "critical" {
                            Level::Critical
                        } else {
                            Level::Warning
                        },
                        notify: notify.to_vec(),
                        summary: e.summary.clone(),
                        value: e.value,
                    }))
                })
                .collect::<Result<Vec<_>, _>>()?
                .into_iter()
                .flatten()
                .collect();
            outcomes.push(Outcome {
                rule: (*rule).to_owned(),
                alert: (*alert).to_owned(),
                missing: None,
                findings,
            });
        }
        let mut events = lifecycle.update(now, &outcomes);
        // Operator actions due by this poll, in the order the timeline gives them.
        for (index, episode) in timeline.episodes.iter().enumerate() {
            for (what, action) in [
                ("acknowledge", &episode.acknowledge),
                ("silence", &episode.silence),
            ] {
                let Some(action) = action else { continue };
                if ms(&action.at)? > now || done.contains(&(index, what)) {
                    continue;
                }
                done.insert((index, what));
                let event = if what == "acknowledge" {
                    lifecycle.acknowledge(
                        &episode.rule,
                        &episode.subject,
                        &action.by,
                        &action.comment,
                        now,
                    )
                } else {
                    let until = ms(action.until.as_deref().unwrap_or_default())?;
                    lifecycle.silence(
                        &episode.rule,
                        &episode.subject,
                        until,
                        &action.by,
                        &action.comment,
                        now,
                    )
                }
                .map_err(|e| {
                    Error::Usage(format!("{what} {} {}: {e}", episode.rule, episode.subject))
                })?;
                events.push(event);
            }
        }
        for event in &events {
            *kinds.entry(event.kind.as_str()).or_default() += 1;
        }
        history.record(&events);
        history.sync(&mut lifecycle, now);
        if history.failures > 0 {
            return Err(Error::Failed(format!("history: {}", history.last_error)));
        }
        now += step;
    }
    if history.backlog() > 0 {
        return Err(Error::Failed(format!(
            "{} events were not written",
            history.backlog()
        )));
    }
    let open = lifecycle.alerts().count();
    Ok(serde_json::json!({"events_written": history.written, "by_kind": kinds, "open_alerts": open}).to_string())
}

fn read_json<T: for<'de> Deserialize<'de>>(path: &Path) -> Result<T, Error> {
    let text = std::fs::read_to_string(path)
        .map_err(|e| failed(format!("cannot read {}: {e}", path.display())))?;
    if text.len() > 4 * MAX_LINE_BYTES {
        return Err(Error::Usage(format!("{} is too large", path.display())));
    }
    serde_json::from_str(&text).map_err(|e| Error::Usage(format!("{}: {e}", path.display())))
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;

    fn strings(items: &[&str]) -> Vec<String> {
        items.iter().map(|s| (*s).to_owned()).collect()
    }

    #[test]
    fn options_repeat_and_refuse_bad_input() {
        let parsed = options(&strings(&["--input", "a", "--input", "b", "--config", "c"]))
            .ok()
            .expect("parsed");
        assert_eq!(parsed["input"], ["a", "b"]);
        assert!(one(&parsed, "config").is_ok());
        assert!(
            one(&parsed, "input").is_err(),
            "a repeated option is not one value"
        );
        assert!(
            options(&strings(&["--config"])).is_err(),
            "a value is missing"
        );
        assert!(
            options(&strings(&["config", "c"])).is_err(),
            "not an option"
        );
    }

    #[test]
    fn records_are_filed_by_their_utc_receive_hour() {
        let record = QuarantineRecord {
            quarantine_id: "file:/seed/x.log@0".to_owned(),
            // 2026-12-03T23:59:59Z
            receive_time_utc: Some(pbjson_types::Timestamp {
                seconds: 1_796_342_399,
                nanos: 0,
            }),
            ..QuarantineRecord::default()
        };
        let (day, hour) = day_and_hour(&record).ok().expect("a time");
        assert_eq!((day.as_str(), hour.as_str()), ("2026/12/03", "2026120323"));
        let missing = QuarantineRecord::default();
        assert!(
            day_and_hour(&missing).is_err(),
            "a record without a receive time is refused"
        );
    }

    #[test]
    fn times_must_be_rfc3339() {
        assert!(ms("2026-12-04T10:00:00Z").is_ok());
        assert!(ms("4 Dec 2026").is_err());
    }
}
