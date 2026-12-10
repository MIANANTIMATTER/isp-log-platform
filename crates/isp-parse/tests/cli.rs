//! End-to-end tests of the `isp-parse` binary.

use std::fs;
use std::os::unix::fs::{MetadataExt, PermissionsExt, symlink};
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use common::canonical::v1::{CanonicalEvent, QuarantineReason, QuarantineRecord};
use common::validation::{ValidationLimits, validate_event, validate_quarantine};

const R6: &str = include_str!("../../../tests/fixtures/mikrotik/udp-snat-basic.log");
const R36: &str = include_str!("../../../tests/fixtures/mikrotik/repeated-message.log");
const R37: &str = include_str!("../../../tests/fixtures/mikrotik/packet-mark-double-space.log");
const UNKNOWN_ROUTER: &str =
    include_str!("../../../tests/fixtures/malformed/device-identity-mismatch.log");

struct Sandbox {
    root: PathBuf,
}

impl Sandbox {
    fn new(name: &str) -> Self {
        let root = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("cli-{name}"));
        if root.exists() {
            fs::remove_dir_all(&root).expect("clean sandbox");
        }
        fs::create_dir_all(root.join("archive/2026/11/19/00")).expect("archive");
        fs::create_dir_all(root.join("out")).expect("out");
        Self { root }
    }

    fn minute(&self, minute: &str, content: &[u8]) -> PathBuf {
        let path = self
            .root
            .join(format!("archive/2026/11/19/00/{minute}.log"));
        fs::write(&path, content).expect("write input");
        path
    }

    fn out(&self, name: &str) -> PathBuf {
        self.root.join("out").join(name)
    }
}

fn run(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_isp-parse"))
        .args(args)
        .output()
        .expect("run isp-parse")
}

fn text(p: &Path) -> &str {
    p.to_str().expect("utf-8 path")
}

fn stdout(o: &Output) -> String {
    String::from_utf8_lossy(&o.stdout).into_owned()
}

fn inventory() -> String {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../configs/devices.example.yaml")
        .display()
        .to_string()
}

fn events(path: &Path) -> Vec<CanonicalEvent> {
    fs::read_to_string(path)
        .expect("events")
        .lines()
        .map(|l| serde_json::from_str(l).expect("event JSON"))
        .collect()
}

fn quarantined(path: &Path) -> Vec<QuarantineRecord> {
    fs::read_to_string(path)
        .expect("quarantine")
        .lines()
        .map(|l| serde_json::from_str(l).expect("quarantine JSON"))
        .collect()
}

#[test]
fn measure_reconciles_and_its_summary_has_no_real_values() {
    let s = Sandbox::new("measure");
    let content = format!("{R6}{R36}{R37}not a log line\n\n");
    let input = s.minute("20", content.as_bytes());
    let o = run(&["--measure", "--input", text(&input)]);
    assert!(o.status.success(), "{o:?}");
    let out = stdout(&o);
    assert!(
        out.contains("lines_read=8 parsed=6 quarantined=2 reconciled=true"),
        "{out}"
    );
    assert!(out.contains("MISSING_SYSLOG_HEADER=1"), "{out}");
    assert!(out.contains("EMPTY_MESSAGE=1"), "{out}");
    assert!(out.contains("minute files=1"), "{out}");
    for leak in ["198.18", "203.0", "EXAMPLE", "xfnzgz", "mlkbz", "F9:A6"] {
        assert!(!out.contains(leak), "{leak} leaked: {out}");
    }
}

#[test]
fn a_directory_of_minute_files_is_read_in_order() {
    let s = Sandbox::new("directory");
    s.minute("20", R6.as_bytes());
    s.minute("21", R6.as_bytes());
    fs::write(s.root.join("archive/2026/11/19/00/notes.txt"), "ignored").expect("write");
    let dir = s.root.join("archive/2026/11/19/00");
    let o = run(&["--measure", "--input", text(&dir)]);
    assert!(o.status.success(), "{o:?}");
    assert!(stdout(&o).contains("files=2 lines_read=2 parsed=2"));
}

#[test]
fn tenant_mode_resolves_mixed_router_files_by_name() {
    let s = Sandbox::new("tenant");
    let content = format!("{R6}{R36}{R37}{UNKNOWN_ROUTER}");
    let input = s.minute("20", content.as_bytes());
    let (ev, q) = (s.out("events.jsonl"), s.out("q.jsonl"));
    let inv = inventory();
    let o = run(&[
        "--tenant",
        "tenant-example",
        "--inventory",
        &inv,
        "--input",
        text(&input),
        "--out",
        text(&ev),
        "--quarantine",
        text(&q),
    ]);
    assert!(o.status.success(), "{o:?}");

    let limits = ValidationLimits::default();
    let accepted = events(&ev);
    assert_eq!(accepted.len(), 6);
    for e in &accepted {
        assert_eq!(validate_event(e, &limits), Ok(()));
        assert!(e.event_id.starts_with("file:"));
    }
    let devices: Vec<&str> = accepted.iter().map(|e| e.device_id.as_str()).collect();
    assert_eq!(devices[0], "dev-bras-r6");
    assert_eq!(devices[1], "dev-sitea-r36");
    assert_eq!(devices[5], "dev-siteb-r37");
    assert_eq!(accepted[0].source_address, "192.0.2.12");

    let rejected = quarantined(&q);
    assert_eq!(rejected.len(), 1);
    assert_eq!(validate_quarantine(&rejected[0], &limits), Ok(()));
    assert_eq!(rejected[0].reason(), QuarantineReason::UnknownDevice);
    assert!(
        rejected[0].tenant_id.is_empty(),
        "an unknown sender has no tenant"
    );
}

#[test]
fn device_mode_quarantines_other_routers() {
    let s = Sandbox::new("device");
    let content = format!("{R6}{R37}");
    let input = s.minute("20", content.as_bytes());
    let (ev, q) = (s.out("events.jsonl"), s.out("q.jsonl"));
    let inv = inventory();
    let o = run(&[
        "--device",
        "dev-bras-r6",
        "--inventory",
        &inv,
        "--input",
        text(&input),
        "--out",
        text(&ev),
        "--quarantine",
        text(&q),
    ]);
    assert!(o.status.success(), "{o:?}");
    assert_eq!(events(&ev).len(), 1);
    assert_eq!(
        quarantined(&q)[0].reason(),
        QuarantineReason::DeviceIdentityMismatch
    );
}

#[test]
fn input_is_never_modified() {
    let s = Sandbox::new("readonly");
    let input = s.minute("20", R6.as_bytes());
    fs::set_permissions(&input, fs::Permissions::from_mode(0o400)).expect("chmod");
    let before = fs::metadata(&input).expect("metadata");
    let (ev, q) = (s.out("events.jsonl"), s.out("q.jsonl"));
    let o = run(&[
        "--measure",
        "--input",
        text(&input),
        "--out",
        text(&ev),
        "--quarantine",
        text(&q),
    ]);
    assert!(o.status.success(), "{o:?}");
    let after = fs::metadata(&input).expect("metadata");
    assert_eq!(fs::read(&input).expect("read"), R6.as_bytes());
    assert_eq!(after.len(), before.len());
    assert_eq!(after.mtime_nsec(), before.mtime_nsec());
    assert_eq!(after.ctime_nsec(), before.ctime_nsec());
    assert_eq!(
        after.atime_nsec(),
        before.atime_nsec(),
        "access time unchanged"
    );
    let names = fs::read_dir(input.parent().expect("parent"))
        .expect("list")
        .count();
    assert_eq!(names, 1, "nothing was created next to the input");
}

#[test]
fn unsafe_outputs_are_refused_before_anything_is_written() {
    let s = Sandbox::new("unsafe");
    let input = s.minute("20", R6.as_bytes());
    let measure =
        |flag: &str, path: &Path| run(&["--measure", "--input", text(&input), flag, text(path)]);

    // Inside the archive, at any level.
    for path in [
        s.root.join("archive/x.jsonl"),
        s.root.join("archive/2026/x.jsonl"),
        s.root.join("archive/2026/11/19/00/x.jsonl"),
    ] {
        let o = measure("--out", &path);
        assert_eq!(o.status.code(), Some(2), "{path:?}");
        assert!(!path.exists());
    }

    // The input itself.
    let o = measure("--out", &input);
    assert_eq!(o.status.code(), Some(2));
    assert_eq!(fs::read(&input).expect("read"), R6.as_bytes());

    // An existing file is never overwritten.
    let existing = s.out("existing.jsonl");
    fs::write(&existing, "keep me").expect("write");
    let o = measure("--report", &existing);
    assert_eq!(o.status.code(), Some(2));
    assert_eq!(fs::read_to_string(&existing).expect("read"), "keep me");

    // A symlink pointing into the archive.
    let link = s.out("link.jsonl");
    symlink(&input, &link).expect("symlink");
    let o = measure("--out", &link);
    assert_eq!(o.status.code(), Some(2));
    assert_eq!(fs::read(&input).expect("read"), R6.as_bytes());

    // A linked directory that leads into the archive.
    let dir_link = s.out("archive-link");
    symlink(s.root.join("archive"), &dir_link).expect("symlink");
    let path = dir_link.join("x.jsonl");
    let o = measure("--out", &path);
    assert_eq!(o.status.code(), Some(2));
    assert!(!s.root.join("archive/x.jsonl").exists());

    // The same output twice.
    let twice = s.out("twice.jsonl");
    let o = run(&[
        "--measure",
        "--input",
        text(&input),
        "--out",
        text(&twice),
        "--quarantine",
        text(&twice),
    ]);
    assert_eq!(o.status.code(), Some(2));
    assert!(!twice.exists());
}

#[test]
fn output_files_are_private() {
    let s = Sandbox::new("private");
    let input = s.minute("20", R6.as_bytes());
    let (ev, q, report) = (s.out("e.jsonl"), s.out("q.jsonl"), s.out("r.json"));
    let o = run(&[
        "--measure",
        "--input",
        text(&input),
        "--out",
        text(&ev),
        "--quarantine",
        text(&q),
        "--report",
        text(&report),
    ]);
    assert!(o.status.success(), "{o:?}");
    for path in [&ev, &q, &report] {
        let mode = fs::metadata(path).expect("metadata").permissions().mode();
        assert_eq!(mode & 0o777, 0o600, "{path:?}");
    }
    let json: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&report).expect("report")).expect("report JSON");
    assert_eq!(json["lines_read"], 1);
    assert_eq!(json["reconciled"], true);
    assert_eq!(json["routers"][0]["router"], "EXAMPLE-BRAS-R6");
}

#[test]
fn a_huge_line_is_quarantined_with_its_true_size() {
    let s = Sandbox::new("huge");
    let mut content = vec![b'x'; 5 * 1024 * 1024];
    content.push(b'\n');
    content.extend_from_slice(R6.as_bytes());
    let input = s.minute("20", &content);
    let (ev, q) = (s.out("e.jsonl"), s.out("q.jsonl"));
    let o = run(&[
        "--measure",
        "--input",
        text(&input),
        "--out",
        text(&ev),
        "--quarantine",
        text(&q),
    ]);
    assert!(o.status.success(), "{o:?}");
    assert_eq!(events(&ev).len(), 1, "the next line is still parsed");
    let rejected = quarantined(&q);
    assert_eq!(rejected[0].reason(), QuarantineReason::MessageTooLarge);
    assert_eq!(rejected[0].raw_length, 5 * 1024 * 1024);
    assert_eq!(rejected[0].raw_payload.len(), 8192);
    assert!(rejected[0].raw_payload_truncated);
    assert_eq!(
        validate_quarantine(&rejected[0], &ValidationLimits::default()),
        Ok(())
    );
}

#[test]
fn a_last_line_without_newline_is_counted_and_reported() {
    let s = Sandbox::new("unterminated");
    let input = s.minute("20", R6.trim_end().as_bytes());
    let o = run(&["--measure", "--input", text(&input)]);
    assert!(o.status.success(), "{o:?}");
    let out = stdout(&o);
    assert!(out.contains("lines_read=1 parsed=1"), "{out}");
    assert!(out.contains("files_without_final_newline=1"), "{out}");
}

#[test]
fn receive_time_comes_from_the_archive_path_or_the_flag() {
    let s = Sandbox::new("receive");
    let input = s.minute("20", R6.as_bytes());
    let ev = s.out("e.jsonl");
    let o = run(&["--measure", "--input", text(&input), "--out", text(&ev)]);
    assert!(o.status.success(), "{o:?}");
    let received = events(&ev)[0].receive_time_utc.expect("time");
    let want: jiff::Timestamp = "2026-11-18T19:20:59Z".parse().expect("time");
    assert_eq!(received.seconds, want.as_second());

    let plain = s.root.join("out/plain.log");
    fs::write(&plain, R6).expect("write");
    let o = run(&["--measure", "--input", text(&plain)]);
    assert_eq!(
        o.status.code(),
        Some(2),
        "a plain file needs --receive-time"
    );
    let o = run(&[
        "--measure",
        "--input",
        text(&plain),
        "--receive-time",
        "2026-11-18T19:20:01Z",
    ]);
    assert!(o.status.success(), "{o:?}");
}

#[test]
fn line_and_output_limits_stop_cleanly_and_still_reconcile() {
    let s = Sandbox::new("limits");
    let content = R6.repeat(10_000);
    let input = s.minute("20", content.as_bytes());

    let o = run(&["--measure", "--input", text(&input), "--max-lines", "7"]);
    assert!(o.status.success(), "{o:?}");
    assert!(stdout(&o).contains("lines_read=7 parsed=7 quarantined=0 reconciled=true"));

    let ev = s.out("capped.jsonl");
    let o = run(&[
        "--measure",
        "--input",
        text(&input),
        "--out",
        text(&ev),
        "--max-output-mib",
        "1",
    ]);
    assert_eq!(o.status.code(), Some(3), "{o:?}");
    let out = stdout(&o);
    assert!(out.contains("reconciled=true"), "{out}");
    assert!(out.contains("STOPPED"), "{out}");
    assert!(fs::metadata(&ev).expect("metadata").len() <= 1024 * 1024);
    let written = events(&ev).len();
    assert!(
        out.contains(&format!("lines_read={written} parsed={written}")),
        "{out}"
    );
}

#[test]
fn every_fixture_line_is_accounted_for() {
    let fixtures = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures");
    let o = run(&[
        "--measure",
        "--input",
        text(&fixtures),
        "--receive-time",
        "2026-11-18T19:20:01Z",
    ]);
    assert!(o.status.success(), "{o:?}");
    // 37 MikroTik and malformed files with 58 lines; 2 BNG files with 24 lines (ADR 0033). Measure
    // mode reads every line as MikroTik, so the BNG lines are quarantined there, never dropped.
    assert!(
        stdout(&o).contains("files=39 lines_read=82"),
        "{}",
        stdout(&o)
    );
    assert!(stdout(&o).contains("reconciled=true"));
}

#[test]
fn invalid_usage_is_rejected() {
    for args in [
        vec![],
        vec!["--measure"],
        vec!["--input", "x"],
        vec!["--measure", "--device", "d", "--input", "x"],
        vec!["--device", "d", "--input", "x"],
        vec!["--measure", "--input", "x", "--timezone", "Not/AZone"],
        vec!["--measure", "--input", "x", "--max-output-mib", "0"],
        vec!["--measure", "--input", "x", "--bogus"],
        vec!["--measure", "--inventory", "y", "--input", "x"],
        vec!["--measure", "--input", "/definitely/not/here"],
    ] {
        let code = run(&args).status.code();
        assert!(matches!(code, Some(1 | 2)), "{args:?} -> {code:?}");
    }
    assert!(run(&["--help"]).status.success());
    assert!(run(&["--version"]).status.success());
}

const BNG: &str = include_str!("../../../tests/fixtures/bng/session-pairs.log");

#[test]
fn measure_reads_bng_lines_with_its_parser_and_shows_no_values() {
    // Part B2 (ADR 0033): the counts-only command for a BNG sample.
    let sb = Sandbox::new("measure-bng");
    let input = sb.root.join("bng.log");
    fs::write(&input, BNG).expect("write");
    let o = run(&[
        "--measure",
        "--vendor",
        "bng",
        "--input",
        text(&input),
        "--receive-time",
        "2026-11-18T19:20:01Z",
    ]);
    assert_eq!(o.status.code(), Some(0), "{}", stdout(&o));
    let out = stdout(&o);
    for want in [
        "files=1 lines_read=10 parsed=10 quarantined=0 reconciled=true",
        "protocols: ICMP=2 TCP=5 UDP=3",
        "session time minus header time:",
        "2  CREATE  1 to 5 min before",
        "5  DELETE  within 1 s",
        "events with a subscriber reference: 9 (values not shown)",
    ] {
        assert!(out.contains(want), "missing {want:?}\n{out}");
    }
    // The fictional values never reach the summary: addresses, ports, hostname, usernames.
    for value in [
        "100.64.",
        "203.0.113.",
        "198.51.100.",
        "example-bng",
        "40001",
        "user.",
    ] {
        assert!(!out.contains(value), "{value} in summary\n{out}");
    }
    // Without --vendor the same lines go to the MikroTik parser, which does not read them.
    let o = run(&[
        "--measure",
        "--input",
        text(&input),
        "--receive-time",
        "2026-11-18T19:20:01Z",
    ]);
    assert!(
        stdout(&o).contains("parsed=0 quarantined=10"),
        "{}",
        stdout(&o)
    );
}

#[test]
fn crlf_lines_are_counted_and_stripped_only_on_request() {
    let sb = Sandbox::new("measure-crlf");
    let input = sb.root.join("bng-crlf.log");
    fs::write(&input, BNG.replace('\n', "\r\n")).expect("write");
    let base = [
        "--measure",
        "--vendor",
        "bng",
        "--input",
        text(&input),
        "--receive-time",
        "2026-11-18T19:20:01Z",
    ];
    let o = run(&base);
    let out = stdout(&o);
    assert!(
        out.contains("parsed=0 quarantined=10 reconciled=true"),
        "{out}"
    );
    assert!(out.contains("lines ending in CR LF: 10"), "{out}");
    let o = run(&[&base[..], &["--strip-cr"]].concat());
    let out = stdout(&o);
    assert!(
        out.contains("parsed=10 quarantined=0 reconciled=true"),
        "{out}"
    );
    assert!(out.contains("lines ending in CR LF: 10"), "{out}");
    // A file without CR reports none.
    assert!(
        !stdout(&run(&[
            "--measure",
            "--input",
            text(&sb.minute("00", R6.as_bytes())),
        ]))
        .contains("CR LF")
    );
}

#[test]
fn vendor_and_strip_cr_are_for_measure_only() {
    for extra in [&["--vendor", "bng"][..], &["--strip-cr"][..]] {
        let o = run(&[
            &[
                "--tenant",
                "t-1",
                "--input",
                "x",
                "--out",
                "a",
                "--quarantine",
                "b",
            ][..],
            extra,
        ]
        .concat());
        assert_eq!(o.status.code(), Some(2));
        assert!(String::from_utf8_lossy(&o.stderr).contains("only for --measure"));
    }
    let o = run(&["--measure", "--vendor", "cisco", "--input", "x"]);
    assert_eq!(o.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&o.stderr).contains("--vendor must be mikrotik or bng"));
}
