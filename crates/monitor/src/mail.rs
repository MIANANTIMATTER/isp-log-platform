//! Alert email (Step 1.10b4a, ADR 0022 decision 10).
//!
//! - **One email per grouped message** ([`crate::alerts::group`]), to every address of its receiver groups.
//! - **Plain SMTP to a relay on loopback only.** The relay on the log server sends on to the ISP's mail
//!   server. TLS to a remote server waits for the owner's SMTP details (D-26).
//! - **Bounded.** Every SMTP step has a timeout. At most `MAX_QUEUE` emails wait, and the oldest are dropped
//!   and counted. At most `SENDS_PER_POLL` are sent per poll. A failed send waits `RETRY` before the next try.
//! - **Reported.** After `FAILURES_BEFORE_NOT_READY` failed sends in a row, the monitor's `/ready` says so.
//! - **Safe text.** Header values lose line breaks and control characters, and the subject is encoded.
//!   Messages hold router names, device ids and addresses only, never subscriber data.

use std::collections::{BTreeMap, VecDeque};
use std::fmt::Write as _;
use std::io::{BufRead, BufReader, Write};
use std::net::TcpStream;
use std::time::{Duration, Instant};

use crate::alerts::{Kind, Message};
use crate::checks::Level;
use crate::settings::EmailSettings;

/// Emails waiting at most.
pub const MAX_QUEUE: usize = 1000;
const SENDS_PER_POLL: usize = 20;
/// Longest time spent sending in one poll, so a slow relay cannot hold the loop past the systemd watchdog.
const SEND_BUDGET: Duration = Duration::from_secs(15);
const RETRY: Duration = Duration::from_secs(30);
const FAILURES_BEFORE_NOT_READY: u64 = 3;
const MAX_REPLY_LINE: usize = 1024;
const MAX_REPLY_LINES: usize = 64;
const MAX_SUBJECTS_LISTED: usize = 200;

/// One email.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Mail {
    /// Recipients.
    pub to: Vec<String>,
    /// Subject, before encoding.
    pub subject: String,
    /// Plain text body.
    pub body: String,
    /// When it was composed, in milliseconds since the epoch.
    pub at_ms: i64,
}

fn clean(text: &str, max: usize) -> String {
    text.chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .take(max)
        .collect()
}

const BASE64: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

fn base64(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let b = [
            chunk[0],
            *chunk.get(1).unwrap_or(&0),
            *chunk.get(2).unwrap_or(&0),
        ];
        let n = (u32::from(b[0]) << 16) | (u32::from(b[1]) << 8) | u32::from(b[2]);
        for (i, shift) in [18, 12, 6, 0].into_iter().enumerate() {
            if i <= chunk.len() {
                out.push(char::from(BASE64[((n >> shift) & 63) as usize]));
            } else {
                out.push('=');
            }
        }
    }
    out
}

/// A header value: ASCII as it is, anything else as RFC 2047 encoded words.
fn encode_header(text: &str) -> String {
    if text.is_ascii() {
        return text.to_owned();
    }
    // Encoded words of at most 45 bytes of text, cut on character boundaries.
    let mut words = Vec::new();
    let mut chunk = String::new();
    for c in text.chars() {
        if chunk.len() + c.len_utf8() > 45 {
            words.push(format!("=?UTF-8?B?{}?=", base64(chunk.as_bytes())));
            chunk.clear();
        }
        chunk.push(c);
    }
    if !chunk.is_empty() {
        words.push(format!("=?UTF-8?B?{}?=", base64(chunk.as_bytes())));
    }
    words.join("\r\n ")
}

fn times(at_ms: i64, timezone: &str) -> String {
    let Ok(at) = jiff::Timestamp::from_millisecond(at_ms) else {
        return String::new();
    };
    let utc = at.strftime("%Y-%m-%d %H:%M:%S UTC").to_string();
    match jiff::tz::TimeZone::get(timezone) {
        Ok(tz) => format!(
            "{} ({utc})",
            at.to_zoned(tz).strftime("%Y-%m-%d %H:%M:%S %Z")
        ),
        Err(_) => utc,
    }
}

/// The email for one grouped message, or `None` if none of its groups has an address.
#[must_use]
pub fn compose(
    message: &Message,
    recipients: &BTreeMap<String, Vec<String>>,
    at_ms: i64,
    timezone: &str,
) -> Option<Mail> {
    let mut to: Vec<String> = message
        .notify
        .iter()
        .filter_map(|group| recipients.get(group))
        .flatten()
        .cloned()
        .collect();
    to.sort();
    to.dedup();
    if to.is_empty() {
        return None;
    }
    let tag = match (message.kind, message.level) {
        (Kind::Resolved, _) => "RESOLVED",
        (_, Level::Critical) => "CRITICAL",
        (_, Level::Warning) => "WARNING",
    };
    let state = match message.kind {
        Kind::Fired => "firing",
        Kind::Repeated => "still firing",
        Kind::Resolved => "resolved",
        Kind::Acknowledged => "acknowledged",
        Kind::Silenced => "silenced",
    };
    let what = match message.subjects.as_slice() {
        [(_, summary)] => clean(summary, 200),
        many => format!("{} subjects", many.len()),
    };
    let still = if message.kind == Kind::Repeated {
        " (still firing)"
    } else {
        ""
    };
    let subject = format!("[{tag}] {} \u{2014} {what}{still}", message.alert);
    let mut body = String::new();
    let _ = writeln!(body, "Alert:    {}", message.alert);
    let _ = writeln!(body, "State:    {state}");
    let _ = writeln!(body, "Severity: {}", message.level.as_str());
    let _ = writeln!(body, "Time:     {}", times(at_ms, timezone));
    let _ = writeln!(body);
    for (subject, summary) in message.subjects.iter().take(MAX_SUBJECTS_LISTED) {
        let _ = writeln!(body, "- {}: {}", clean(subject, 200), clean(summary, 500));
    }
    if message.subjects.len() > MAX_SUBJECTS_LISTED {
        let _ = writeln!(
            body,
            "- and {} more",
            message.subjects.len() - MAX_SUBJECTS_LISTED
        );
    }
    let _ = writeln!(body);
    let _ = writeln!(
        body,
        "Sent by isp-monitor. Acknowledge or silence it on the server (isp-monitor CLI, Step 1.10b4b)."
    );
    Some(Mail {
        to,
        subject: clean(&subject, 300),
        body,
        at_ms,
    })
}

/// The "monitor started" email (spec section 3.2): sent at every start, so a crash or a watchdog restart is
/// noticed. A rules reload does not send it.
#[must_use]
pub fn started(
    groups: &[String],
    recipients: &BTreeMap<String, Vec<String>>,
    facts: &[(&str, String)],
    at_ms: i64,
    timezone: &str,
) -> Option<Mail> {
    let mut to: Vec<String> = groups
        .iter()
        .filter_map(|group| recipients.get(group))
        .flatten()
        .cloned()
        .collect();
    to.sort();
    to.dedup();
    if to.is_empty() {
        return None;
    }
    let mut body = String::new();
    let _ = writeln!(body, "isp-monitor started at {}.", times(at_ms, timezone));
    let _ = writeln!(
        body,
        "If nobody restarted it, it stopped or hung, and systemd started it again. Check its log:"
    );
    let _ = writeln!(body, "  journalctl -u isp-monitor --since -1h");
    let _ = writeln!(body);
    for (name, value) in facts {
        let _ = writeln!(body, "{name}: {}", clean(value, 200));
    }
    Some(Mail {
        to,
        subject: "[INFO] isp-monitor started".to_owned(),
        body,
        at_ms,
    })
}

/// The message in SMTP DATA form: headers, a blank line, the body with CRLF line ends and dot-stuffing.
fn data(mail: &Mail, from: &str) -> String {
    let date = jiff::Timestamp::from_millisecond(mail.at_ms)
        .map(|t| t.strftime("%a, %d %b %Y %H:%M:%S +0000").to_string())
        .unwrap_or_default();
    let mut out = String::new();
    let _ = write!(out, "From: {from}\r\nTo: {}\r\n", mail.to.join(", "));
    let _ = write!(out, "Subject: {}\r\n", encode_header(&mail.subject));
    let _ = write!(
        out,
        "Date: {date}\r\nMessage-ID: <{}.{}@isp-monitor>\r\n",
        mail.at_ms,
        mail.to.len()
    );
    out.push_str("MIME-Version: 1.0\r\nContent-Type: text/plain; charset=utf-8\r\n");
    out.push_str("Content-Transfer-Encoding: 8bit\r\nAuto-Submitted: auto-generated\r\n\r\n");
    for line in mail.body.lines() {
        if line.starts_with('.') {
            out.push('.');
        }
        out.push_str(line);
        out.push_str("\r\n");
    }
    out.push_str(".\r\n");
    out
}

/// Reads one SMTP reply, multi-line or not, and checks its code.
fn reply(reader: &mut impl BufRead, want: &[u16]) -> Result<(), String> {
    for _ in 0..MAX_REPLY_LINES {
        let mut line = Vec::new();
        let mut limited = std::io::Read::take(&mut *reader, MAX_REPLY_LINE as u64);
        let read = limited
            .read_until(b'\n', &mut line)
            .map_err(|e| format!("SMTP read: {e}"))?;
        if read == 0 {
            return Err("SMTP server closed the connection".to_owned());
        }
        let text = String::from_utf8_lossy(&line);
        let code: u16 = text.get(..3).and_then(|c| c.parse().ok()).unwrap_or(0);
        if text.as_bytes().get(3) == Some(&b'-') {
            continue;
        }
        return if want.contains(&code) {
            Ok(())
        } else {
            Err(format!(
                "SMTP server answered {}",
                clean(text.trim_end(), 200)
            ))
        };
    }
    Err("SMTP reply too long".to_owned())
}

/// Sends one email through the relay.
///
/// # Errors
/// Says which step failed.
pub fn send(settings: &EmailSettings, mail: &Mail) -> Result<(), String> {
    let stream = TcpStream::connect_timeout(&settings.smtp, settings.timeout)
        .map_err(|e| format!("cannot reach {}: {e}", settings.smtp))?;
    stream
        .set_read_timeout(Some(settings.timeout))
        .and_then(|()| stream.set_write_timeout(Some(settings.timeout)))
        .map_err(|e| format!("SMTP timeouts: {e}"))?;
    let mut writer = stream
        .try_clone()
        .map_err(|e| format!("SMTP socket: {e}"))?;
    let mut reader = BufReader::new(stream);
    let mut say = |line: &str, reader: &mut BufReader<TcpStream>, want: &[u16]| {
        writer
            .write_all(line.as_bytes())
            .map_err(|e| format!("SMTP write: {e}"))?;
        reply(reader, want)
    };
    reply(&mut reader, &[220])?;
    say("EHLO isp-monitor\r\n", &mut reader, &[250])?;
    say(
        &format!("MAIL FROM:<{}>\r\n", settings.from),
        &mut reader,
        &[250],
    )?;
    for to in &mail.to {
        say(&format!("RCPT TO:<{to}>\r\n"), &mut reader, &[250, 251])?;
    }
    say("DATA\r\n", &mut reader, &[354])?;
    say(&data(mail, &settings.from), &mut reader, &[250])?;
    let _ = say("QUIT\r\n", &mut reader, &[221]);
    Ok(())
}

/// The email queue.
pub struct Mailer {
    settings: EmailSettings,
    queue: VecDeque<Mail>,
    next_try: Option<Instant>,
    /// Emails sent.
    pub sent: u64,
    /// Failed send attempts.
    pub failures: u64,
    /// Failed attempts since the last success.
    pub failures_in_a_row: u64,
    /// Emails dropped because the queue was full.
    pub dropped: u64,
    /// The latest failure.
    pub last_error: String,
}

impl Mailer {
    /// An empty queue.
    #[must_use]
    pub fn new(settings: EmailSettings) -> Self {
        Self {
            settings,
            queue: VecDeque::new(),
            next_try: None,
            sent: 0,
            failures: 0,
            failures_in_a_row: 0,
            dropped: 0,
            last_error: String::new(),
        }
    }

    /// The local time zone for message times.
    #[must_use]
    pub fn timezone(&self) -> &str {
        &self.settings.timezone
    }

    /// Receiver groups told at each start.
    #[must_use]
    pub fn start_notify(&self) -> &[String] {
        &self.settings.start_notify
    }

    /// Queues emails. The oldest go first when the queue is full.
    pub fn enqueue(&mut self, mails: impl IntoIterator<Item = Mail>) {
        for mail in mails {
            if self.queue.len() >= MAX_QUEUE {
                self.queue.pop_front();
                self.dropped += 1;
            }
            self.queue.push_back(mail);
        }
    }

    /// Emails waiting.
    #[must_use]
    pub fn waiting(&self) -> usize {
        self.queue.len()
    }

    /// Sends up to `SENDS_PER_POLL` emails, oldest first. A failure stops this round and waits `RETRY`.
    pub fn work(&mut self) {
        if self.next_try.is_some_and(|at| Instant::now() < at) {
            return;
        }
        let started = Instant::now();
        for _ in 0..SENDS_PER_POLL {
            if started.elapsed() >= SEND_BUDGET {
                return;
            }
            let Some(mail) = self.queue.front() else {
                return;
            };
            match send(&self.settings, mail) {
                Ok(()) => {
                    self.queue.pop_front();
                    self.sent += 1;
                    self.failures_in_a_row = 0;
                    self.next_try = None;
                }
                Err(error) => {
                    self.failures += 1;
                    self.failures_in_a_row += 1;
                    self.last_error = error;
                    self.next_try = Some(Instant::now() + RETRY);
                    eprintln!("isp-monitor: email not sent, retrying: {}", self.last_error);
                    return;
                }
            }
        }
    }

    /// Why the monitor is not ready because of email, if it is not.
    #[must_use]
    pub fn not_ready(&self) -> Option<String> {
        (self.failures_in_a_row >= FAILURES_BEFORE_NOT_READY).then(|| {
            format!(
                "email failing: {} sends in a row, {} waiting: {}",
                self.failures_in_a_row,
                self.queue.len(),
                self.last_error
            )
        })
    }

    /// The queue as monitor metrics.
    #[must_use]
    pub fn render(&self) -> String {
        format!(
            "isp_monitor_email_sent_total {}\nisp_monitor_email_failures_total {}\n\
             isp_monitor_email_failures_in_a_row {}\nisp_monitor_email_waiting {}\n\
             isp_monitor_email_dropped_total {}\n",
            self.sent,
            self.failures,
            self.failures_in_a_row,
            self.queue.len(),
            self.dropped
        )
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use std::io::Read;
    use std::net::TcpListener;
    use std::sync::mpsc;

    use super::*;

    fn message(kind: Kind, subjects: &[(&str, &str)]) -> Message {
        Message {
            kind,
            alert: "DeviceSilent".to_owned(),
            level: Level::Critical,
            notify: vec!["noc".to_owned(), "management".to_owned()],
            subjects: subjects
                .iter()
                .map(|(s, m)| ((*s).to_owned(), (*m).to_owned()))
                .collect(),
        }
    }

    fn recipients() -> BTreeMap<String, Vec<String>> {
        BTreeMap::from([
            ("noc".to_owned(), vec!["noc@isp.example".to_owned()]),
            (
                "management".to_owned(),
                vec!["noc@isp.example".to_owned(), "boss@isp.example".to_owned()],
            ),
        ])
    }

    const START: i64 = 1_800_000_000_000;

    #[test]
    fn a_message_becomes_one_email_to_every_address_once() {
        let one = message(
            Kind::Fired,
            &[(
                "dev-r36",
                "EXAMPLE-SITEC-R36 (192.0.2.36): no logs for 7 min, threshold 5 min",
            )],
        );
        let mail = compose(&one, &recipients(), START, "Asia/Karachi").expect("mail");
        assert_eq!(mail.to, ["boss@isp.example", "noc@isp.example"]);
        assert_eq!(
            mail.subject,
            "[CRITICAL] DeviceSilent \u{2014} EXAMPLE-SITEC-R36 (192.0.2.36): no logs for 7 min, threshold 5 min"
        );
        assert!(mail.body.contains("State:    firing"), "{}", mail.body);
        assert!(
            mail.body.contains("PKT (2027-01-15"),
            "local and UTC times: {}",
            mail.body
        );
        let many = message(Kind::Resolved, &[("dev-1", "a"), ("dev-2", "b")]);
        let mail = compose(&many, &recipients(), START, "Asia/Karachi").expect("mail");
        assert_eq!(mail.subject, "[RESOLVED] DeviceSilent \u{2014} 2 subjects");
        assert!(mail.body.contains("- dev-1: a\n- dev-2: b\n"));
        let nobody = Message {
            notify: vec!["unknown-group".to_owned()],
            ..many
        };
        assert!(compose(&nobody, &recipients(), START, "UTC").is_none());
    }

    #[test]
    fn the_started_email_goes_to_its_groups_with_the_facts() {
        let facts = [
            ("Version", "0.1.0".to_owned()),
            ("Open alerts taken back", "2".to_owned()),
        ];
        let mail = started(
            &["noc".to_owned()],
            &recipients(),
            &facts,
            START,
            "Asia/Karachi",
        )
        .expect("mail");
        assert_eq!(mail.subject, "[INFO] isp-monitor started");
        assert_eq!(mail.to, ["noc@isp.example"]);
        assert!(
            mail.body.contains("Open alerts taken back: 2"),
            "{}",
            mail.body
        );
        assert!(started(&[], &recipients(), &facts, START, "UTC").is_none());
    }

    #[test]
    fn header_text_cannot_break_out_of_its_line() {
        let evil = message(
            Kind::Fired,
            &[(
                "sender 192.0.2.250",
                "x\r\nBcc: someone@example.invalid\r\n.\r\nQUIT",
            )],
        );
        let mail = compose(&evil, &recipients(), START, "UTC").expect("mail");
        assert!(!mail.subject.contains('\r') && !mail.subject.contains('\n'));
        let text = data(&mail, "isp-monitor@isp.example");
        let headers = text.split("\r\n\r\n").next().expect("headers");
        assert!(!headers.contains("Bcc:"), "{headers}");
        // The subject is not ASCII, so it is encoded; folded lines start with a space.
        assert!(headers.contains("Subject: =?UTF-8?B?"), "{headers}");
        assert!(text.ends_with("\r\n.\r\n"));
        assert!(!text.contains("\r\n.\r\nQUIT"));
    }

    #[test]
    fn base64_matches_the_standard() {
        assert_eq!(base64(b""), "");
        assert_eq!(base64(b"f"), "Zg==");
        assert_eq!(base64(b"fo"), "Zm8=");
        assert_eq!(base64(b"foo"), "Zm9v");
        assert_eq!(base64("\u{2014}".as_bytes()), "4oCU");
    }

    /// A fake SMTP relay that accepts one email and returns what it received.
    fn relay(code_for_data: u16) -> (std::net::SocketAddr, mpsc::Receiver<String>) {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
        let address = listener.local_addr().expect("address");
        let (tx, rx) = mpsc::channel();
        std::thread::spawn(move || {
            let Ok((mut stream, _)) = listener.accept() else {
                return;
            };
            let _ = stream.write_all(b"220 fake ESMTP\r\n");
            let mut received = String::new();
            let mut in_data = false;
            let mut buffer = [0u8; 4096];
            while let Ok(n) = stream.read(&mut buffer) {
                if n == 0 {
                    break;
                }
                let chunk = String::from_utf8_lossy(&buffer[..n]).to_string();
                received.push_str(&chunk);
                let answer: &[u8] = if in_data {
                    if !received.ends_with("\r\n.\r\n") {
                        continue;
                    }
                    in_data = false;
                    if code_for_data == 250 {
                        b"250 queued\r\n"
                    } else {
                        b"451 try later\r\n"
                    }
                } else if chunk.starts_with("EHLO") {
                    b"250-fake\r\n250 8BITMIME\r\n"
                } else if chunk.starts_with("DATA") {
                    in_data = true;
                    b"354 go on\r\n"
                } else if chunk.starts_with("QUIT") {
                    let _ = stream.write_all(b"221 bye\r\n");
                    break;
                } else {
                    b"250 ok\r\n"
                };
                if stream.write_all(answer).is_err() {
                    break;
                }
            }
            let _ = tx.send(received);
        });
        (address, rx)
    }

    fn settings(smtp: std::net::SocketAddr) -> EmailSettings {
        EmailSettings {
            smtp,
            from: "isp-monitor@isp.example".to_owned(),
            timeout: Duration::from_secs(2),
            timezone: "UTC".to_owned(),
            start_notify: Vec::new(),
        }
    }

    #[test]
    fn an_email_goes_through_a_relay_and_a_refusal_is_retried_and_reported() {
        let (address, received) = relay(250);
        let mut mailer = Mailer::new(settings(address));
        let mail = compose(
            &message(Kind::Fired, &[("dev-1", "no logs")]),
            &recipients(),
            START,
            "UTC",
        )
        .expect("mail");
        mailer.enqueue([mail.clone()]);
        mailer.work();
        assert_eq!((mailer.sent, mailer.waiting()), (1, 0));
        let text = received
            .recv_timeout(Duration::from_secs(5))
            .expect("relay");
        assert!(text.contains("MAIL FROM:<isp-monitor@isp.example>"));
        assert!(
            text.contains("RCPT TO:<boss@isp.example>")
                && text.contains("RCPT TO:<noc@isp.example>")
        );
        assert!(text.contains("- dev-1: no logs"));

        let (address, _received) = relay(451);
        let mut mailer = Mailer::new(settings(address));
        mailer.enqueue([mail.clone()]);
        mailer.work();
        assert_eq!((mailer.sent, mailer.failures, mailer.waiting()), (0, 1, 1));
        assert!(mailer.last_error.contains("451"), "{}", mailer.last_error);
        // The next poll waits for the retry interval instead of trying at once.
        mailer.work();
        assert_eq!(mailer.failures, 1);
        mailer.failures_in_a_row = FAILURES_BEFORE_NOT_READY;
        assert!(
            mailer
                .not_ready()
                .expect("reported")
                .contains("email failing")
        );
        assert!(mailer.render().contains("isp_monitor_email_waiting 1"));
    }

    #[test]
    fn the_queue_is_bounded() {
        let mut mailer = Mailer::new(settings("127.0.0.1:1".parse().expect("address")));
        let mail = compose(
            &message(Kind::Fired, &[("dev-1", "x")]),
            &recipients(),
            START,
            "UTC",
        )
        .expect("mail");
        mailer.enqueue(std::iter::repeat_n(mail, MAX_QUEUE + 3));
        assert_eq!((mailer.waiting(), mailer.dropped), (MAX_QUEUE, 3));
    }
}
