//! The `isp-kafka` command line.

use std::ffi::OsString;
use std::path::PathBuf;

use crate::audit::audit;
use crate::replay::{replay, verify};
use crate::{KafkaIoError, KafkaSettings, ensure_topics};

/// Help text.
pub const USAGE: &str = "isp-kafka: Kafka topics, and replay of archive files into raw.syslog

USAGE:
  isp-kafka topics --config platform.yaml [--apply]
  isp-kafka replay --config platform.yaml --inventory devices.yaml --tenant <id> --input <file-or-dir> ...
  isp-kafka verify --config platform.yaml --input <file-or-dir> ...
  isp-kafka audit  --config platform.yaml --inventory devices.yaml [--input <file-or-dir> ...]
                   [--rsyslog-stats <impstats-file>] [--require-reconciled]
                   [--missing-out <new-file>]

TOPICS:
  Compares the broker with the configuration and only reports. --apply creates missing topics.
  It never deletes a topic or changes an existing one.

REPLAY:
  Sends each line of YYYY/MM/DD/HH/MM.log files to raw.syslog and waits for every acknowledgement.
  Input files are only read. Real logs must go only to a throwaway local broker.

VERIFY:
  Proves that raw.syslog holds exactly the same lines as the files, in any order.

AUDIT:
  Reads the whole raw topic and prints one JSON report: valid and invalid envelopes, known and
  unknown senders, identity mismatches, repeat lines and the events they stand for. With --input,
  also counts lines missing from the topic and lines the topic holds in excess. Records with an
  ingest id already seen are transport retries: counted and left out. With --rsyslog-stats, every
  missing line must be a counted discard or still queued. --require-reconciled exits 4 otherwise.
  The report lists the largest missing line ranges. --missing-out writes all of them, for backfill.

OPTIONS:
  --archive-timezone <iana>  Zone of the archive paths [default: Asia/Karachi]
  -h, --help                 Show this help
  -V, --version              Show the version

EXIT CODES:
  0 ok   1 I/O or broker error   2 usage or config error   3 topics differ from the configuration
  4 the broker's records do not match the files
";

/// A Kafka action.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Action {
    /// Compare, and optionally create, topics.
    Topics {
        /// Create what is missing.
        apply: bool,
    },
    /// Replay files.
    Replay {
        /// Inventory file.
        inventory: PathBuf,
        /// Tenant.
        tenant: String,
        /// Input files or directories.
        inputs: Vec<PathBuf>,
        /// Zone of archive paths.
        archive_timezone: String,
    },
    /// Compare files with the topic.
    Verify {
        /// Input files or directories.
        inputs: Vec<PathBuf>,
    },
    /// Classify every record in the raw topic.
    Audit {
        /// Inventory file.
        inventory: PathBuf,
        /// Files to compare with the topic, if any.
        inputs: Vec<PathBuf>,
        /// rsyslog impstats file to reconcile against.
        rsyslog_stats: Option<PathBuf>,
        /// Fail unless every line is accounted for.
        require_reconciled: bool,
        /// New file for every missing line range.
        missing_out: Option<PathBuf>,
    },
}

/// Parsed arguments.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Args {
    /// What to do.
    pub action: Action,
    /// Platform configuration.
    pub config: PathBuf,
}

/// The parsed command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Command {
    /// Print help.
    Help,
    /// Print the version.
    Version,
    /// Run an action.
    Run(Args),
}

fn usage(message: impl Into<String>) -> KafkaIoError {
    KafkaIoError::Usage(message.into())
}

fn value(it: &mut impl Iterator<Item = OsString>, flag: &str) -> Result<OsString, KafkaIoError> {
    it.next()
        .ok_or_else(|| usage(format!("{flag} needs a value")))
}

/// Parses the arguments after the program name.
///
/// # Errors
/// Fails on invalid usage.
pub fn parse(mut it: impl Iterator<Item = OsString>) -> Result<Command, KafkaIoError> {
    let Some(first) = it.next() else {
        return Err(usage("a command is required"));
    };
    let name = first.to_string_lossy().into_owned();
    match name.as_str() {
        "-h" | "--help" => return Ok(Command::Help),
        "-V" | "--version" => return Ok(Command::Version),
        "topics" | "replay" | "verify" | "audit" => {}
        other => return Err(usage(format!("unknown command {other}"))),
    }
    let (mut config, mut inventory, mut tenant, mut apply) = (None, None, None, false);
    let (mut rsyslog_stats, mut require_reconciled, mut missing_out) = (None, false, None);
    let mut inputs = Vec::new();
    let mut archive_timezone = "Asia/Karachi".to_owned();
    while let Some(flag) = it.next() {
        let flag = flag.to_string_lossy().into_owned();
        match (flag.as_str(), name.as_str()) {
            ("-h" | "--help", _) => return Ok(Command::Help),
            ("--config", _) => config = Some(PathBuf::from(value(&mut it, &flag)?)),
            ("--apply", "topics") => apply = true,
            ("--rsyslog-stats", "audit") => {
                rsyslog_stats = Some(PathBuf::from(value(&mut it, &flag)?))
            }
            ("--require-reconciled", "audit") => require_reconciled = true,
            ("--missing-out", "audit") => missing_out = Some(PathBuf::from(value(&mut it, &flag)?)),
            ("--inventory", "replay" | "audit") => {
                inventory = Some(PathBuf::from(value(&mut it, &flag)?))
            }
            ("--tenant", "replay") => {
                tenant = Some(
                    value(&mut it, &flag)?
                        .into_string()
                        .map_err(|_| usage("--tenant is not valid UTF-8"))?,
                );
            }
            ("--archive-timezone", "replay") => {
                archive_timezone = value(&mut it, &flag)?
                    .into_string()
                    .map_err(|_| usage("--archive-timezone is not valid UTF-8"))?;
            }
            ("--input", "replay" | "verify" | "audit") => {
                inputs.push(PathBuf::from(value(&mut it, &flag)?))
            }
            _ => return Err(usage(format!("unknown option {flag} for {name}"))),
        }
    }
    let config = config.ok_or_else(|| usage("--config is required"))?;
    if matches!(name.as_str(), "replay" | "verify") && inputs.is_empty() {
        return Err(usage("at least one --input is required"));
    }
    let action = match name.as_str() {
        "topics" => Action::Topics { apply },
        "replay" => Action::Replay {
            inventory: inventory.ok_or_else(|| usage("--inventory is required"))?,
            tenant: tenant.ok_or_else(|| usage("--tenant is required"))?,
            inputs,
            archive_timezone,
        },
        "audit" => Action::Audit {
            inventory: inventory.ok_or_else(|| usage("--inventory is required"))?,
            inputs,
            rsyslog_stats,
            require_reconciled,
            missing_out,
        },
        _ => Action::Verify { inputs },
    };
    Ok(Command::Run(Args { action, config }))
}

/// Runs an action and returns its process exit code.
///
/// # Errors
/// Fails on configuration, broker or file errors.
pub fn run(args: &Args) -> Result<u8, KafkaIoError> {
    let settings = KafkaSettings::load(&args.config)?;
    match &args.action {
        Action::Topics { apply } => {
            let plan = ensure_topics(&settings, *apply)?;
            print!("{}", plan.text());
            Ok(if plan.is_clean() { 0 } else { 3 })
        }
        Action::Replay {
            inventory,
            tenant,
            inputs,
            archive_timezone,
        } => {
            let r = replay(&settings, inventory, tenant, inputs, archive_timezone)?;
            println!(
                "lines={} bytes={} resolved={} unresolved={} acknowledged={} failed={} backpressure_waits={} seconds={:.2} lines_per_second={:.0}",
                r.fingerprint.lines,
                r.fingerprint.bytes,
                r.resolved,
                r.unresolved,
                r.delivery.acknowledged,
                r.delivery.failed,
                r.delivery.backpressure_waits,
                r.seconds,
                r.fingerprint.lines as f64 / r.seconds.max(0.001),
            );
            Ok(0)
        }
        Action::Audit {
            inventory,
            inputs,
            rsyslog_stats,
            require_reconciled,
            missing_out,
        } => {
            if missing_out.is_some() && inputs.is_empty() {
                return Err(usage("--missing-out needs --input"));
            }
            if *require_reconciled && (inputs.is_empty() || rsyslog_stats.is_none()) {
                return Err(usage(
                    "--require-reconciled needs --input and --rsyslog-stats",
                ));
            }
            let report = audit(
                &settings,
                inventory,
                inputs,
                rsyslog_stats.as_deref(),
                missing_out.as_deref(),
            )?;
            println!("{}", report.to_json());
            if *require_reconciled && !report.is_reconciled() {
                return Err(KafkaIoError::Mismatch(
                    "some lines are not accounted for".to_owned(),
                ));
            }
            Ok(0)
        }
        Action::Verify { inputs } => {
            let r = verify(&settings, inputs)?;
            println!(
                "file_lines={} topic_lines={} file_bytes={} topic_bytes={} invalid={} match={}",
                r.files.lines,
                r.topic.lines,
                r.files.bytes,
                r.topic.bytes,
                r.invalid,
                r.matches()
            );
            if r.matches() {
                Ok(0)
            } else {
                Err(KafkaIoError::Mismatch(
                    "the topic does not hold the same lines as the files".to_owned(),
                ))
            }
        }
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;

    fn args(list: &[&str]) -> Result<Command, KafkaIoError> {
        parse(list.iter().map(OsString::from))
    }

    #[test]
    fn topics_only_report_by_default() {
        let Command::Run(parsed) = args(&["topics", "--config", "p"]).expect("parse") else {
            unreachable!("expected a run command");
        };
        assert_eq!(parsed.action, Action::Topics { apply: false });
    }

    #[test]
    fn invalid_usage_is_rejected() {
        for bad in [
            vec![],
            vec!["delete"],
            vec!["topics"],
            vec!["topics", "--config", "p", "--input", "x"],
            vec![
                "replay",
                "--config",
                "p",
                "--inventory",
                "d",
                "--tenant",
                "t",
            ],
            vec!["replay", "--config", "p", "--tenant", "t", "--input", "x"],
            vec![
                "replay",
                "--config",
                "p",
                "--inventory",
                "d",
                "--input",
                "x",
            ],
            vec!["verify", "--config", "p"],
            vec!["verify", "--config", "p", "--input", "x", "--apply"],
        ] {
            assert!(args(&bad).is_err(), "{bad:?}");
        }
    }
}
