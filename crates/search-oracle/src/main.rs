//! `isp-search-oracle`: **development only**, never packaged (Phase 2 part 2.3c, ADR 0030). Checks `isp-search` over
//! its socket against a brute-force scan of the same stored data. See the library documentation.
#![deny(unsafe_code, clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::collections::BTreeMap;
use std::fs;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::IpAddr;
use std::os::unix::net::UnixStream;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command, ExitCode, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use common::canonical::v1::EventType;
use search_core::{ExactLookup, Filters};
use search_oracle::{
    Assumed, Class, Index, Limits, NS, Outcomes, SELF_TEST_TENANT, Sizes, TCP, Tally, compare,
    expect, parse_answer, parse_catalog, plan, request_body, scan,
};
use serde_json::{Value, json};

const USAGE: &str = "isp-search-oracle: DEVELOPMENT ONLY, isp-search checked against a brute-force scan

USAGE:
  isp-search-oracle check --data DIR --catalog FILE --socket PATH --client-uid UID --client-gid GID
      [--lookups 200] [--seed 1] [--default-tolerance-seconds 60] [--max-tolerance-seconds 3600]
      [--max-session-hours 24] [--counts-only] [--show 5]

  Reads every Parquet file under DIR whole; FILE holds the catalog's segments as tab-separated
  `relative_path status tenant_id is_late` lines. Plans lookups from the stored rows (each sampled row and
  session record by its own lookup, the window's bounds, repeated identical lines, random lookups, and one
  naming the self-test tenant, which must be refused), sends them to isp-search's socket from a child process
  running as UID:GID (a caller isp-search allows; never root), and compares every answer with the oracle's.
  Prints a JSON report of counts. --counts-only (for a real sample) keeps every value out of all output,
  errors included; otherwise up to --show differences are printed to stderr with their values.

  isp-search-oracle ask --socket PATH

  The child: one lookup body per line on stdin, one `status<TAB>body` line per answer on stdout.

EXIT CODES:
  0 every answer equal and every check passed   1 failed   2 usage";

struct Options {
    data: PathBuf,
    catalog: PathBuf,
    socket: PathBuf,
    client_uid: u32,
    client_gid: u32,
    lookups: usize,
    seed: u64,
    default_tolerance_seconds: u32,
    max_tolerance_seconds: u32,
    max_session_hours: u32,
    counts_only: bool,
    show: usize,
}

fn options(args: &[String]) -> Result<Options, String> {
    let mut values: BTreeMap<&str, &str> = BTreeMap::new();
    let mut counts_only = false;
    let mut i = 0;
    while i < args.len() {
        let flag = args[i].as_str();
        if flag == "--counts-only" {
            counts_only = true;
            i += 1;
            continue;
        }
        let value = args
            .get(i + 1)
            .ok_or_else(|| format!("{flag} needs a value"))?;
        values.insert(flag, value);
        i += 2;
    }
    let known = [
        "--data",
        "--catalog",
        "--socket",
        "--client-uid",
        "--client-gid",
        "--lookups",
        "--seed",
        "--default-tolerance-seconds",
        "--max-tolerance-seconds",
        "--max-session-hours",
        "--show",
    ];
    if let Some(flag) = values.keys().find(|f| !known.contains(f)) {
        return Err(format!("unknown option {flag}"));
    }
    let need = |flag: &str| {
        values
            .get(flag)
            .copied()
            .ok_or_else(|| format!("{flag} is required"))
    };
    fn number<T: std::str::FromStr>(
        flag: &str,
        text: Option<&&str>,
        default: T,
    ) -> Result<T, String> {
        text.map_or(Ok(default), |t| {
            t.parse().map_err(|_| format!("{flag} is not a number"))
        })
    }
    let client_uid: u32 = number("--client-uid", Some(&need("--client-uid")?), 0)?;
    if client_uid == 0 {
        return Err("--client-uid must not be root: isp-search never allows it".to_owned());
    }
    Ok(Options {
        data: PathBuf::from(need("--data")?),
        catalog: PathBuf::from(need("--catalog")?),
        socket: PathBuf::from(need("--socket")?),
        client_uid,
        client_gid: number("--client-gid", Some(&need("--client-gid")?), 0)?,
        lookups: number("--lookups", values.get("--lookups"), 200)?,
        seed: number("--seed", values.get("--seed"), 1)?,
        default_tolerance_seconds: number(
            "--default-tolerance-seconds",
            values.get("--default-tolerance-seconds"),
            60,
        )?,
        max_tolerance_seconds: number(
            "--max-tolerance-seconds",
            values.get("--max-tolerance-seconds"),
            3_600,
        )?,
        max_session_hours: number("--max-session-hours", values.get("--max-session-hours"), 24)?,
        counts_only,
        show: number("--show", values.get("--show"), 5)?,
    })
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.first().map(String::as_str) {
        Some("check") => match options(&args[1..]) {
            Ok(o) => run(&o),
            Err(why) => usage(&why),
        },
        Some("ask") => match &args[1..] {
            [flag, path] if flag == "--socket" => ask(Path::new(path)),
            _ => usage("ask needs --socket PATH"),
        },
        Some("--version") => {
            println!("isp-search-oracle {}", env!("CARGO_PKG_VERSION"));
            ExitCode::SUCCESS
        }
        _ => usage("give check or ask"),
    }
}

fn usage(why: &str) -> ExitCode {
    eprintln!("error: {why}\n\n{USAGE}");
    ExitCode::from(2)
}

/// A step that failed, and why; the why is withheld from a counts-only report.
struct Failed(&'static str, String);

fn run(o: &Options) -> ExitCode {
    match check(o) {
        Ok((report, passed)) => {
            println!("{report}");
            if passed {
                ExitCode::SUCCESS
            } else {
                ExitCode::from(1)
            }
        }
        Err(Failed(step, why)) => {
            let why = if o.counts_only {
                "details withheld: counts only".to_owned()
            } else {
                why
            };
            println!(
                "{}",
                json!({"passed": false, "error": {"step": step, "why": why}})
            );
            ExitCode::from(1)
        }
    }
}

fn count_by<K: Ord>(items: impl Iterator<Item = K>) -> BTreeMap<K, u64> {
    let mut out = BTreeMap::new();
    for k in items {
        *out.entry(k).or_default() += 1;
    }
    out
}

fn named(map: &BTreeMap<Class, u64>) -> Value {
    map.iter()
        .map(|(c, n)| (c.name().to_owned(), Value::from(*n)))
        .collect::<serde_json::Map<_, _>>()
        .into()
}

#[allow(clippy::too_many_lines)]
fn check(o: &Options) -> Result<(Value, bool), Failed> {
    let started = Instant::now();
    let text =
        fs::read_to_string(&o.catalog).map_err(|e| Failed("catalog", e.kind().to_string()))?;
    let catalog = parse_catalog(&text).map_err(|e| Failed("catalog", e))?;
    let found = scan(&o.data, &catalog, false).map_err(|e| Failed("scan", e))?;
    let scan_seconds = started.elapsed().as_secs_f64();
    let index = Index::new(&found.stored);
    let max_session_seconds = o.max_session_hours.saturating_mul(3_600);
    let assumed = Assumed {
        default_tolerance_seconds: o.default_tolerance_seconds,
        max_tolerance_seconds: o.max_tolerance_seconds,
        max_session_seconds,
    };
    let planned = plan(
        &found.stored,
        &index,
        o.seed,
        Sizes::scaled(o.lookups),
        assumed,
    );
    let mut bodies = Vec::with_capacity(planned.len() + 1);
    for (q, _) in &planned {
        bodies.push(request_body(q).map_err(|e| Failed("plan", e))?);
    }
    // Last: a lookup naming the self-test tenant, which must be refused (ADR 0028, ADR 0030).
    let refused = ExactLookup {
        tenants: vec![SELF_TEST_TENANT.to_owned()],
        public_ip: IpAddr::from([192, 0, 2, 1]),
        public_ports: None,
        protocol: TCP,
        time_ns: found.stored.first().map_or(NS, |s| s.time_ns),
        tolerance_seconds: Some(0),
        max_rows: None,
        filters: Filters::default(),
    };
    bodies.push(request_body(&refused).map_err(|e| Failed("plan", e))?);

    let asked = Instant::now();
    let answers = ask_all(o, &bodies)?;
    let ask_seconds = asked.elapsed().as_secs_f64();
    if answers.len() != bodies.len() {
        return Err(Failed(
            "ask",
            format!("{} answers for {} lookups", answers.len(), bodies.len()),
        ));
    }

    let limits = Limits {
        default_tolerance_seconds: o.default_tolerance_seconds,
        max_session_seconds,
    };
    let mut tally = Tally::default();
    let mut outcomes = Outcomes::default();
    let mut oracle = Outcomes::default();
    let mut differences: BTreeMap<&str, u64> = BTreeMap::new();
    let mut statuses: BTreeMap<u16, u64> = BTreeMap::new();
    let (mut equal, mut undecodable, mut shown) = (0u64, 0u64, 0usize);
    let mut show = |what: String| {
        if !o.counts_only && shown < o.show {
            eprintln!("{what}\n");
            shown += 1;
        }
    };
    for ((q, purpose), (status, body)) in planned.iter().zip(&answers) {
        let tolerance = q.tolerance_seconds.unwrap_or(o.default_tolerance_seconds);
        let want = expect(&index, q, tolerance, max_session_seconds);
        tally.add(&want);
        // The oracle's own answer must agree with what the lookup was planned to show.
        oracle.check(purpose, &|id| want.holds(id));
        if *status != 200 {
            *statuses.entry(*status).or_default() += 1;
            show(format!("status {status} for {q:?}: {body}"));
            continue;
        }
        let answer = match parse_answer(body) {
            Ok(a) => a,
            Err(why) => {
                undecodable += 1;
                show(format!("undecodable answer for {q:?}: {why}"));
                continue;
            }
        };
        let found_differences = compare(q, limits, &answer, &want);
        if found_differences.is_empty() {
            equal += 1;
        }
        for d in &found_differences {
            *differences.entry(d.kind.name()).or_default() += 1;
            show(format!(
                "{} differs for {q:?} ({}):\n{}",
                d.kind.name(),
                purpose.name(),
                d.detail
            ));
        }
        outcomes.check(purpose, &|id| answer.holds(id));
    }
    let (status, body) = answers.last().cloned().unwrap_or_default();
    let self_test_refused = status == 400 && body.contains("\"invalid_request\"");

    let passed = equal == planned.len() as u64
        && outcomes.failed() == 0
        && oracle.failed() == 0
        && self_test_refused;
    let rows_by_type = count_by(found.stored.iter().map(|s| {
        EventType::try_from(s.event.event_type).map_or("unknown", |t| match t {
            EventType::NatTranslation => "nat_translation",
            EventType::NatSession => "nat_session",
            EventType::NatPortBlock => "nat_port_block",
            _ => "other",
        })
    }));
    let report = json!({
        "passed": passed,
        "seed": o.seed,
        "rows_stored": found.stored.len(),
        "rows_by_event_type": rows_by_type,
        "rows_by_class": named(&count_by(found.stored.iter().map(|s| s.class))),
        "flagged_rows": found.stored.iter().filter(|s| s.flagged).count(),
        "files": named(&found.files),
        "unreadable_files": named(&found.unreadable),
        "lookups": planned.len(),
        "answers_equal": equal,
        "differences": differences,
        "statuses_other_than_200": statuses.iter().map(|(s, n)| (s.to_string(), Value::from(*n)))
            .collect::<serde_json::Map<_, _>>(),
        "undecodable_answers": undecodable,
        "checks": outcomes.json(),
        "oracle_disagrees_with_plan": oracle.failed(),
        "expected": tally.json(),
        "self_test_tenant_refused": self_test_refused,
        "seconds": {"scan": round(scan_seconds), "ask": round(ask_seconds),
                    "total": round(started.elapsed().as_secs_f64())},
    });
    Ok((report, passed))
}

fn round(seconds: f64) -> f64 {
    (seconds * 10.0).round() / 10.0
}

/// Sends every body through the child running as the allowed caller, and reads its answers.
fn ask_all(o: &Options, bodies: &[String]) -> Result<Vec<(u16, String)>, Failed> {
    let fail = |e: io::Error| Failed("ask", e.kind().to_string());
    let exe = std::env::current_exe().map_err(fail)?;
    let mut child = Command::new(exe)
        .arg("ask")
        .arg("--socket")
        .arg(&o.socket)
        .uid(o.client_uid)
        .gid(o.client_gid)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .map_err(fail)?;
    let mut stdin = child
        .stdin
        .take()
        .ok_or_else(|| Failed("ask", "no stdin".to_owned()))?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| Failed("ask", "no stdout".to_owned()))?;
    let input: String = bodies.iter().map(|b| format!("{b}\n")).collect();
    // Written from another thread, so a full pipe of answers never blocks the requests.
    let writer = thread::spawn(move || stdin.write_all(input.as_bytes()));
    let mut answers = Vec::with_capacity(bodies.len());
    for line in BufReader::new(stdout).lines() {
        let line = line.map_err(fail)?;
        let (status, body) = line.split_once('\t').unwrap_or((line.as_str(), ""));
        answers.push((status.parse().unwrap_or(0), body.to_owned()));
    }
    writer
        .join()
        .map_err(|_| Failed("ask", "the writer thread failed".to_owned()))?
        .map_err(fail)?;
    child.wait().map_err(fail)?;
    Ok(answers)
}

/// The child: each line of stdin is posted to `POST /v1/lookup`, and its status and body written as one line.
fn ask(socket: &Path) -> ExitCode {
    let mut out = io::stdout().lock();
    for (n, line) in io::stdin().lock().lines().enumerate() {
        let Ok(body) = line else { break };
        let (status, answer) = post_with_retry(socket, n, &body).unwrap_or((0, String::new()));
        if writeln!(
            out,
            "{status}\t{}",
            answer.trim().replace(['\n', '\r'], " ")
        )
        .is_err()
            || out.flush().is_err()
        {
            return ExitCode::from(1);
        }
    }
    ExitCode::SUCCESS
}

/// `busy` (503) is retried for up to about 10 seconds; nothing else is.
fn post_with_retry(socket: &Path, n: usize, body: &str) -> io::Result<(u16, String)> {
    let mut tries = 0;
    loop {
        let answer = post(socket, n, body)?;
        tries += 1;
        if answer.0 != 503 || tries >= 20 {
            return Ok(answer);
        }
        thread::sleep(Duration::from_millis(500));
    }
}

fn post(socket: &Path, n: usize, body: &str) -> io::Result<(u16, String)> {
    let mut stream = UnixStream::connect(socket)?;
    stream.set_read_timeout(Some(Duration::from_secs(180)))?;
    write!(
        stream,
        "POST /v1/lookup HTTP/1.1\r\nHost: localhost\r\nX-Request-Id: oracle-{n}\r\n\
         Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    )?;
    let mut bytes = Vec::new();
    match stream.read_to_end(&mut bytes) {
        Ok(_) => {}
        // A reset after the whole answer arrived is still that answer.
        Err(e) if e.kind() == io::ErrorKind::ConnectionReset && !bytes.is_empty() => {}
        Err(e) => return Err(e),
    }
    let text = String::from_utf8_lossy(&bytes);
    let (head, rest) = text
        .split_once("\r\n\r\n")
        .ok_or_else(|| io::Error::other("an answer without a head"))?;
    let status = head.get(9..12).and_then(|s| s.parse().ok()).unwrap_or(0);
    Ok((status, rest.to_owned()))
}
