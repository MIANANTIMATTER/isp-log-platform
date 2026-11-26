//! Operator commands (Step 1.10b4b1, ADR 0022 decision 11).
//!
//! - **Reading** is open on loopback: `GET /api/alerts` on `monitor.listen`, and `list` on the control socket.
//! - **Changes** (acknowledge, silence) go only through the Unix socket `monitor.control_socket`. Its file
//!   mode is 0660, so its owner and group decide who may use it. The caller's user id comes from the kernel
//!   (`SO_PEERCRED`), not from the request, and is recorded with every change in the alert history.
//! - **Bounded:** one request line of at most `MAX_REQUEST` bytes per connection, read and write timeouts, and a
//!   reply from the main loop within `REPLY_WAIT`.
//!
//! The main loop owns the alerts. The socket thread hands each change to it over a channel and waits for the
//! answer, so no lock is held across a poll.

use std::fmt::Write as _;
use std::io::{BufRead, BufReader, Read, Write};
use std::os::unix::fs::{FileTypeExt, PermissionsExt};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::Path;
use std::sync::mpsc::{Receiver, Sender, SyncSender, sync_channel};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use serde::Deserialize;

use crate::MonitorError;
use crate::alerts::{Alert, Event, Lifecycle, State};

const MAX_REQUEST: u64 = 16 * 1024;
const IO_TIMEOUT: Duration = Duration::from_secs(5);
const REPLY_WAIT: Duration = Duration::from_secs(10);
const MAX_SILENCE_HOURS: f64 = 7.0 * 24.0;
const MAX_COMMENT: usize = 1000;

/// One request on the control socket.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum Request {
    /// The open alerts.
    List {},
    /// Someone is on a firing alert.
    Acknowledge {
        /// Rule id.
        rule: String,
        /// Subject.
        subject: String,
        /// Why, or what is being done.
        #[serde(default)]
        comment: String,
    },
    /// Read the rules file and the inventory again. A bad file is refused and the running rules stay.
    Reload {},
    /// Nothing about an open alert is announced for a while.
    Silence {
        /// Rule id.
        rule: String,
        /// Subject.
        subject: String,
        /// How long, at most a week.
        hours: f64,
        /// Why, for example maintenance.
        #[serde(default)]
        comment: String,
    },
}

/// A change handed to the main loop, with the caller as the kernel reported it.
pub struct Command {
    /// The change.
    pub request: Request,
    /// For example `noc1 (uid 1001)`.
    pub actor: String,
    /// Where the answer goes.
    pub reply: SyncSender<String>,
}

fn time_text(ms: i64) -> String {
    jiff::Timestamp::from_millisecond(ms).map_or_else(|_| String::new(), |t| t.to_string())
}

fn alert_json(a: &Alert, now_ms: i64) -> serde_json::Value {
    serde_json::json!({
        "rule": a.rule,
        "alert": a.alert,
        "subject": a.subject,
        "state": a.state.as_str(),
        "severity": a.level.as_str(),
        "summary": a.summary,
        "since": time_text(a.since_ms),
        "announced": a.announced_ms.map(time_text),
        "acknowledged": a.acknowledged.as_ref().map(|x| serde_json::json!({
            "by": x.by, "at": time_text(x.at_ms), "comment": x.comment})),
        "silenced": a.silenced.as_ref().filter(|x| now_ms < x.until_ms).map(|x| serde_json::json!({
            "by": x.by, "until": time_text(x.until_ms), "comment": x.comment})),
        "inhibited_by": a.inhibited_by,
    })
}

/// The open alerts as one JSON document: firing first, then pending.
#[must_use]
pub fn alerts_json(lifecycle: &Lifecycle, now_ms: i64) -> String {
    let mut alerts: Vec<&Alert> = lifecycle.alerts().collect();
    alerts.sort_by_key(|a| (a.state != State::Firing, a.rule.clone(), a.subject.clone()));
    let list: Vec<serde_json::Value> = alerts.iter().map(|a| alert_json(a, now_ms)).collect();
    serde_json::json!({ "alerts": list, "as_of": time_text(now_ms) }).to_string()
}

fn clip(text: &str, max: usize) -> String {
    text.chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .take(max)
        .collect()
}

/// Applies one change. Returns the answer for the caller and the event to record, if any.
pub fn apply(
    lifecycle: &mut Lifecycle,
    request: Request,
    actor: &str,
    now_ms: i64,
) -> (String, Option<Event>) {
    let result = match request {
        Request::List {} => return (alerts_json(lifecycle, now_ms), None),
        Request::Reload {} => Err("a reload is applied by the main loop, not here".to_owned()),
        Request::Acknowledge {
            rule,
            subject,
            comment,
        } => lifecycle.acknowledge(&rule, &subject, actor, &clip(&comment, MAX_COMMENT), now_ms),
        Request::Silence {
            rule,
            subject,
            hours,
            comment,
        } => {
            if !(hours > 0.0 && hours <= MAX_SILENCE_HOURS) {
                Err(format!(
                    "hours must be above 0 and at most {MAX_SILENCE_HOURS}"
                ))
            } else {
                // Whole milliseconds are precise enough for a silence.
                #[allow(clippy::cast_possible_truncation)]
                let until = now_ms + (hours * 3_600_000.0) as i64;
                lifecycle.silence(
                    &rule,
                    &subject,
                    until,
                    actor,
                    &clip(&comment, MAX_COMMENT),
                    now_ms,
                )
            }
        }
    };
    match result {
        Ok(event) => {
            let answer = serde_json::json!({"ok": true, "kind": event.kind.as_str(),
                                            "alert": alert_json(&event.alert, now_ms)});
            (answer.to_string(), Some(event))
        }
        Err(error) => (
            serde_json::json!({"ok": false, "error": error}).to_string(),
            None,
        ),
    }
}

/// The login name of a user id, from `/etc/passwd`, or `None`.
fn user_name(uid: u32) -> Option<String> {
    let mut text = String::new();
    std::fs::File::open("/etc/passwd")
        .ok()?
        .take(1 << 20)
        .read_to_string(&mut text)
        .ok()?;
    text.lines().find_map(|line| {
        let mut fields = line.split(':');
        let name = fields.next()?;
        let id: u32 = fields.nth(1)?.parse().ok()?;
        (id == uid).then(|| name.to_owned())
    })
}

fn actor_of(stream: &UnixStream) -> Result<String, String> {
    let creds = rustix::net::sockopt::socket_peercred(stream)
        .map_err(|e| format!("cannot read the caller's identity: {e}"))?;
    let uid = creds.uid.as_raw();
    let mut actor = String::new();
    match user_name(uid) {
        Some(name) => {
            let _ = write!(actor, "{} (uid {uid})", clip(&name, 64));
        }
        None => {
            let _ = write!(actor, "uid {uid}");
        }
    }
    Ok(actor)
}

fn answer(stream: UnixStream, commands: &Sender<Command>, snapshot: &Mutex<String>) {
    let _ = stream.set_read_timeout(Some(IO_TIMEOUT));
    let _ = stream.set_write_timeout(Some(IO_TIMEOUT));
    let reply = (|| {
        let actor = actor_of(&stream)?;
        let mut line = String::new();
        BufReader::new((&stream).take(MAX_REQUEST))
            .read_line(&mut line)
            .map_err(|e| format!("cannot read the request: {e}"))?;
        let request: Request =
            serde_json::from_str(line.trim()).map_err(|e| format!("invalid request: {e}"))?;
        if request == (Request::List {}) {
            return Ok(snapshot
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone());
        }
        let (tx, rx) = sync_channel(1);
        commands
            .send(Command {
                request,
                actor,
                reply: tx,
            })
            .map_err(|_| "the monitor is stopping".to_owned())?;
        rx.recv_timeout(REPLY_WAIT)
            .map_err(|_| "the monitor did not answer in time".to_owned())
    })()
    .unwrap_or_else(|error: String| serde_json::json!({"ok": false, "error": error}).to_string());
    let mut stream = stream;
    let _ = stream.write_all(reply.as_bytes());
    let _ = stream.write_all(b"\n");
}

/// Binds the control socket, mode 0660, and answers requests from a background thread. A stale socket from
/// an earlier run is replaced; any other file at the path is left alone and refused.
///
/// # Errors
/// Fails if the path holds something else or cannot be bound.
pub fn serve(path: &Path, snapshot: Arc<Mutex<String>>) -> Result<Receiver<Command>, MonitorError> {
    if let Ok(meta) = std::fs::symlink_metadata(path) {
        if !meta.file_type().is_socket() {
            return Err(MonitorError::Config(format!(
                "{} exists and is not a socket",
                path.display()
            )));
        }
        std::fs::remove_file(path)
            .map_err(|e| MonitorError::Io(format!("cannot replace {}: {e}", path.display())))?;
    }
    let listener = UnixListener::bind(path)
        .map_err(|e| MonitorError::Io(format!("cannot listen on {}: {e}", path.display())))?;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o660))
        .map_err(|e| MonitorError::Io(format!("cannot set the mode of {}: {e}", path.display())))?;
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            answer(stream, &tx, &snapshot);
        }
    });
    Ok(rx)
}

/// Sends one request to a running monitor and returns its answer. For the CLI.
///
/// # Errors
/// Fails if the socket cannot be reached or does not answer.
pub fn call(path: &Path, request: &serde_json::Value) -> Result<String, MonitorError> {
    let mut stream = UnixStream::connect(path).map_err(|e| {
        MonitorError::Io(format!(
            "cannot reach the monitor at {}: {e}. Is it running, and may you use the socket?",
            path.display()
        ))
    })?;
    stream
        .set_read_timeout(Some(REPLY_WAIT + IO_TIMEOUT))
        .map_err(|e| MonitorError::Io(e.to_string()))?;
    stream
        .write_all(format!("{request}\n").as_bytes())
        .map_err(|e| MonitorError::Io(format!("cannot send the request: {e}")))?;
    let mut answer = String::new();
    BufReader::new(stream.take(16 << 20))
        .read_line(&mut answer)
        .map_err(|e| MonitorError::Io(format!("no answer: {e}")))?;
    Ok(answer.trim_end().to_owned())
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;
    use crate::checks::{Finding, Level, Outcome};
    use crate::rules::RulesFile;

    const START: i64 = 1_800_000_000_000;

    fn lifecycle() -> Lifecycle {
        let text = "version: 1\nrules:\n  - {id: pipeline_down, check: service_not_ready, where: {service: \
                    [isp-forward]}, severity: critical, notify: [noc]}\n";
        let groups: BTreeSet<String> = ["noc".to_owned()].into();
        let mut life = Lifecycle::new(&RulesFile::parse(text, &groups).expect("rules"));
        life.update(
            START,
            &[Outcome {
                rule: "pipeline_down".to_owned(),
                alert: "PipelineDown".to_owned(),
                missing: None,
                findings: vec![Finding {
                    subject: "isp-forward".to_owned(),
                    level: Level::Critical,
                    notify: vec!["noc".to_owned()],
                    summary: "isp-forward is not ready: no answer".to_owned(),
                    value: 1.0,
                }],
            }],
        );
        life
    }

    fn request(text: &str) -> Request {
        serde_json::from_str(text).expect("request")
    }

    #[test]
    fn requests_parse_strictly() {
        assert_eq!(request(r#"{"op":"list"}"#), Request::List {});
        assert!(serde_json::from_str::<Request>(r#"{"op":"delete","rule":"x"}"#).is_err());
        assert!(serde_json::from_str::<Request>(r#"{"op":"list","as":"root"}"#).is_err());
    }

    #[test]
    fn acknowledge_and_silence_record_the_caller_and_are_checked() {
        let mut life = lifecycle();
        let (answer, event) = apply(
            &mut life,
            request(
                r#"{"op":"acknowledge","rule":"pipeline_down","subject":"isp-forward","comment":"on it"}"#,
            ),
            "noc1 (uid 1001)",
            START + 1000,
        );
        let event = event.expect("event");
        assert_eq!(event.alert.acknowledged.expect("ack").by, "noc1 (uid 1001)");
        assert!(answer.contains("\"ok\":true"), "{answer}");
        let (answer, event) = apply(
            &mut life,
            request(
                r#"{"op":"silence","rule":"pipeline_down","subject":"isp-forward","hours":200}"#,
            ),
            "noc1 (uid 1001)",
            START + 2000,
        );
        assert!(
            event.is_none() && answer.contains("at most 168"),
            "{answer}"
        );
        let (answer, event) = apply(
            &mut life,
            request(r#"{"op":"silence","rule":"pipeline_down","subject":"nothing","hours":1}"#),
            "noc1 (uid 1001)",
            START + 2000,
        );
        assert!(
            event.is_none() && answer.contains("no open alert"),
            "{answer}"
        );
        let (_, event) = apply(
            &mut life,
            request(
                r#"{"op":"silence","rule":"pipeline_down","subject":"isp-forward","hours":2,"comment":"work"}"#,
            ),
            "noc1 (uid 1001)",
            START + 3000,
        );
        assert_eq!(
            event
                .expect("silenced")
                .alert
                .silenced
                .expect("until")
                .until_ms,
            START + 3000 + 7_200_000
        );
        let list: serde_json::Value =
            serde_json::from_str(&alerts_json(&life, START + 4000)).expect("json");
        let alert = &list["alerts"][0];
        assert_eq!(alert["state"], "firing");
        assert_eq!(alert["acknowledged"]["comment"], "on it");
        assert_eq!(alert["silenced"]["comment"], "work");
    }

    #[test]
    fn the_socket_takes_the_caller_from_the_kernel_and_hands_changes_to_the_main_loop() {
        let dir = std::env::temp_dir().join(format!("isp-monitor-control-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("dir");
        let path = dir.join("control.sock");
        let snapshot = Arc::new(Mutex::new("{\"alerts\":[]}".to_owned()));
        let commands = serve(&path, snapshot).expect("serve");
        let mode = std::fs::metadata(&path)
            .expect("socket")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o660);
        // The main loop: answer one change with what it was asked, and by whom.
        let main = std::thread::spawn(move || {
            let command = commands
                .recv_timeout(Duration::from_secs(5))
                .expect("command");
            let _ = command
                .reply
                .send(format!("{{\"actor\":\"{}\"}}", command.actor));
        });
        assert_eq!(
            call(&path, &serde_json::json!({"op": "list"})).expect("list"),
            "{\"alerts\":[]}"
        );
        let answer = call(
            &path,
            &serde_json::json!({"op": "acknowledge", "rule": "r1", "subject": "s", "comment": ""}),
        )
        .expect("acknowledge");
        main.join().expect("main loop");
        let uid = std::os::unix::fs::MetadataExt::uid(&std::fs::metadata(&dir).expect("dir"));
        assert!(answer.contains(&format!("uid {uid}")), "{answer}");
        let bad = call(&path, &serde_json::json!({"op": "drop_table"})).expect("answer");
        assert!(bad.contains("invalid request"), "{bad}");
        // Restarting replaces the stale socket, but never a regular file.
        drop(serve(&path, Arc::new(Mutex::new(String::new()))).expect("again"));
        let file = dir.join("not-a-socket");
        std::fs::write(&file, "keep me").expect("file");
        assert!(serve(&file, Arc::new(Mutex::new(String::new()))).is_err());
        assert_eq!(std::fs::read_to_string(&file).expect("kept"), "keep me");
        std::fs::remove_dir_all(&dir).expect("clean");
    }
}
