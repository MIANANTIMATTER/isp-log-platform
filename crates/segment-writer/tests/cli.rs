//! End-to-end tests of the `isp-segment` binary.

use std::fs;
use std::os::unix::fs::{DirBuilderExt, PermissionsExt, symlink};
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::time::{Duration, Instant};

use common::canonical::v1::{CanonicalEvent, IngestRef};
use pbjson_types::Timestamp;
use segment_writer::manifest::INPROGRESS_DIR;
use segment_writer::{
    PARTITION_DIR_MODE, SEGMENT_FILE_MODE, list_manifests, read_events, verify_segment,
};

const T0: i64 = 1_795_029_600;

struct Sandbox(PathBuf);

impl Sandbox {
    fn new(name: &str) -> Self {
        let root = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("segment-cli-{name}"));
        if root.exists() {
            fs::remove_dir_all(&root).expect("clean");
        }
        fs::create_dir_all(&root).expect("create");
        Self(root)
    }

    fn path(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }
}

fn base_event() -> CanonicalEvent {
    let text = include_str!("../../../tests/fixtures/mikrotik/udp-snat-basic.expected.json");
    let v: serde_json::Value = serde_json::from_str(text).expect("fixture");
    serde_json::from_value(v["events"][0].clone()).expect("event")
}

fn events_file(path: &Path, count: u64) {
    let base = base_event();
    let mut text = String::new();
    for i in 0..count {
        let mut e = base.clone();
        let t = T0 + (i % 280) as i64;
        e.event_time_utc = Some(Timestamp {
            seconds: t,
            nanos: 0,
        });
        e.receive_time_utc = Some(Timestamp {
            seconds: T0 + 281,
            nanos: 0,
        });
        e.ingest_ref = Some(IngestRef {
            stream: "test".to_owned(),
            position: i,
        });
        e.event_id = format!("test@{i}");
        text.push_str(&serde_json::to_string(&e).expect("json"));
        text.push('\n');
    }
    fs::write(path, text).expect("write events");
}

fn run(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_isp-segment"))
        .args(args)
        .output()
        .expect("run isp-segment")
}

fn text(p: &Path) -> &str {
    p.to_str().expect("utf-8")
}

fn stdout(o: &Output) -> String {
    String::from_utf8_lossy(&o.stdout).into_owned()
}

fn stderr(o: &Output) -> String {
    String::from_utf8_lossy(&o.stderr).into_owned()
}

#[test]
fn writes_verified_segments_and_reports_compression() {
    let s = Sandbox::new("basic");
    let input = s.path("events.jsonl");
    events_file(&input, 1000);
    let before = fs::read(&input).expect("read");
    let (out, report) = (s.path("segments"), s.path("report.json"));
    let o = run(&[
        "--input",
        text(&input),
        "--out-dir",
        text(&out),
        "--report",
        text(&report),
    ]);
    assert!(o.status.success(), "{}", stderr(&o));
    let summary = stdout(&o);
    assert!(
        summary.contains("events_read=1000 rows_written=1000 late_rows=0 reconciled=true"),
        "{summary}"
    );
    assert!(summary.contains("with raw_message"), "{summary}");
    assert!(summary.contains("without raw_message"), "{summary}");
    for leak in ["198.18", "203.0", "EXAMPLE", "xfnzgz"] {
        assert!(!summary.contains(leak), "{leak} leaked: {summary}");
    }

    assert_eq!(
        fs::read(&input).expect("read"),
        before,
        "input is unchanged"
    );
    let manifests = list_manifests(&out).expect("list");
    assert_eq!(manifests.len(), 1);
    let manifest = verify_segment(&manifests[0]).expect("verify");
    assert_eq!(manifest.row_count, 1000);
    assert_eq!(manifest.input_ranges[0].first_position, 0);
    assert_eq!(manifest.input_ranges[0].last_position, 999);
    let data = manifests[0].with_file_name(&manifest.file);
    assert_eq!(read_events(&data).expect("read").len(), 1000);
    // The writer's own modes, under whatever umask this test runs with (the server's unit sets
    // UMask=0027, which lets them through). Probed rather than assumed.
    let probe = s.path("umask-probe");
    fs::DirBuilder::new()
        .mode(0o777)
        .create(&probe)
        .expect("probe");
    let mode = |p: &Path| fs::metadata(p).expect("metadata").permissions().mode() & 0o7777;
    let allowed = mode(&probe);
    assert_eq!(
        mode(&data),
        SEGMENT_FILE_MODE & allowed,
        "the segment file is readable by the shared read group only"
    );
    let partition = data.parent().expect("partition");
    for dir in partition.ancestors().take_while(|d| *d != out) {
        assert_eq!(mode(dir), PARTITION_DIR_MODE & allowed, "{dir:?}");
    }
    for private in [&manifests[0], &report] {
        assert_eq!(mode(private), 0o600, "{private:?} stays private");
    }
    for private in [out.clone(), out.join(INPROGRESS_DIR)] {
        assert_eq!(mode(&private), 0o700, "{private:?} stays private");
    }
    assert_eq!(
        fs::read_dir(out.join(INPROGRESS_DIR))
            .expect("list")
            .count(),
        0,
        "no temp files remain"
    );

    let json: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&report).expect("report")).expect("json");
    assert_eq!(json["events_read"], 1000);
    assert_eq!(json["reconciled"], true);
    assert!(json["compression_ratio"].as_f64().expect("ratio") > 1.0);
    assert!(
        json["compression_ratio_without_raw_message"]
            .as_f64()
            .expect("ratio")
            > json["compression_ratio"].as_f64().expect("ratio")
    );
}

#[test]
fn refuses_unsafe_output_directories() {
    let s = Sandbox::new("unsafe");
    let input = s.path("events.jsonl");
    events_file(&input, 2);

    let full = s.path("full");
    fs::create_dir_all(&full).expect("create");
    fs::write(full.join("keep.txt"), "keep").expect("write");
    let o = run(&["--input", text(&input), "--out-dir", text(&full)]);
    assert_eq!(o.status.code(), Some(2), "{}", stderr(&o));
    assert_eq!(fs::read_dir(&full).expect("list").count(), 1);

    let archive = s.path("archive");
    fs::create_dir_all(archive.join("2026/11/19/00")).expect("create");
    for out in [
        archive.join("segments"),
        archive.join("2026/11/segments"),
        archive.join("2026/11/19/00/segments"),
    ] {
        let o = run(&["--input", text(&input), "--out-dir", text(&out)]);
        assert_eq!(o.status.code(), Some(2), "{out:?}: {}", stderr(&o));
        assert!(!out.exists(), "{out:?}");
    }
    let link = s.path("link");
    symlink(&archive, &link).expect("symlink");
    let through_link = link.join("segments");
    let o = run(&["--input", text(&input), "--out-dir", text(&through_link)]);
    assert_eq!(o.status.code(), Some(2));
    assert!(!archive.join("segments").exists());
}

#[test]
fn invalid_input_stops_without_leaking_values() {
    let s = Sandbox::new("invalid");
    let input = s.path("events.jsonl");
    events_file(&input, 3);
    let mut content = fs::read_to_string(&input).expect("read");
    content.push_str("{\"tenant_id\":\"secret-value\",\"bogus\":1}\n");
    fs::write(&input, content).expect("write");
    let out = s.path("segments");
    let o = run(&["--input", text(&input), "--out-dir", text(&out)]);
    assert_eq!(o.status.code(), Some(5), "{}", stderr(&o));
    let message = stderr(&o);
    assert!(message.contains("line 4"), "{message}");
    assert!(!message.contains("secret-value"), "{message}");
    assert!(list_manifests(&out).expect("list").is_empty());
    assert_eq!(
        fs::read_dir(out.join(INPROGRESS_DIR))
            .expect("list")
            .count(),
        0
    );
}

#[test]
fn the_output_limit_stops_the_run() {
    let s = Sandbox::new("limit");
    let input = s.path("events.jsonl");
    // Distinct positions and many rows, so a 1 MiB budget is exceeded.
    let base = base_event();
    let mut content = String::new();
    let mut state: u64 = 0x9E37_79B9_7F4A_7C15;
    for i in 0..60_000u64 {
        let mut e = base.clone();
        let noise: String = (0..4)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                format!("{state:016x}")
            })
            .collect();
        e.raw_message = format!("{} {noise}", e.raw_message);
        e.ingest_ref = Some(IngestRef {
            stream: "test".to_owned(),
            position: i,
        });
        e.event_id = format!("test@{i}");
        content.push_str(&serde_json::to_string(&e).expect("json"));
        content.push('\n');
    }
    fs::write(&input, content).expect("write");
    let out = s.path("segments");
    let o = run(&[
        "--input",
        text(&input),
        "--out-dir",
        text(&out),
        "--max-batch-events",
        "5000",
        "--max-output-mib",
        "1",
    ]);
    assert_eq!(o.status.code(), Some(3), "{}", stderr(&o));
    assert_eq!(
        fs::read_dir(out.join(INPROGRESS_DIR))
            .expect("list")
            .count(),
        0
    );
}

/// A process killed mid-write must leave nothing published that is not complete.
#[test]
fn a_killed_process_never_leaves_a_visible_partial_segment() {
    let s = Sandbox::new("kill");
    let input = s.path("events.jsonl");
    events_file(&input, 60_000);
    let out = s.path("segments");
    let mut child = Command::new(env!("CARGO_BIN_EXE_isp-segment"))
        .args([
            "--input",
            text(&input),
            "--out-dir",
            text(&out),
            "--max-batch-events",
            "1000",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn");

    // Kill it as soon as a temp file exists, while it is still writing.
    let inprogress = out.join(INPROGRESS_DIR);
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut saw_temp = false;
    while Instant::now() < deadline {
        if fs::read_dir(&inprogress).is_ok_and(|mut d| d.next().is_some()) {
            saw_temp = true;
            break;
        }
        if child.try_wait().expect("wait").is_some() {
            break;
        }
    }
    child.kill().expect("kill");
    child.wait().expect("reap");
    assert!(saw_temp, "the writer never created a temp file");

    // Whatever was published must verify; the temp file is not a segment.
    for manifest in list_manifests(&out).expect("list") {
        verify_segment(&manifest).expect("published segments are complete");
    }
    assert!(
        fs::read_dir(&inprogress).expect("list").count() >= 1,
        "the unfinished file stays in .inprogress"
    );
}

#[test]
fn invalid_usage_is_rejected() {
    for args in [
        vec![],
        vec!["--input", "x"],
        vec!["--out-dir", "y"],
        vec!["--input", "x", "--out-dir", "y", "--bogus"],
        vec![
            "--input",
            "/definitely/not/here",
            "--out-dir",
            "/tmp/never-created-by-test",
        ],
    ] {
        let code = run(&args).status.code();
        assert!(matches!(code, Some(1 | 2)), "{args:?} -> {code:?}");
    }
    let s = Sandbox::new("usage");
    let input = s.path("events.jsonl");
    events_file(&input, 1);
    for (flag, value) in [
        ("--window-minutes", "10"),
        ("--zstd-level", "0"),
        ("--zstd-level", "23"),
        ("--target-file-mib", "600"),
        ("--writer-id", "Bad_Id"),
    ] {
        let out = s.path(&format!("out-{}-{value}", flag.trim_start_matches('-')));
        let o = run(&[
            "--input",
            text(&input),
            "--out-dir",
            text(&out),
            flag,
            value,
        ]);
        assert_eq!(o.status.code(), Some(2), "{flag} {value}: {}", stderr(&o));
    }
    assert!(run(&["--help"]).status.success());
    assert!(run(&["--version"]).status.success());
}
