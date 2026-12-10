//! Opening segments safely, without PostgreSQL (part 2.1b). Segments are written by the real segment writer, and the
//! catalog row each test checks against is built from the writer's own manifest: what registration records.
//! `tests/postgres.rs` repeats the main case with rows from the real catalog.

use std::fs;
use std::os::unix::fs::{FileExt, symlink};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::mpsc;
use std::time::Duration;

use common::canonical::v1::{CanonicalEvent, IngestRef};
use pbjson_types::Timestamp;
use search_core::{DEFAULT_MAX_FOOTER_BYTES, DataRoot, Reason, SegmentRef};
use segment_writer::manifest::read_manifest;
use segment_writer::{SegmentConfig, SegmentWriter, list_manifests};

/// 2026-11-18T19:20:00Z, on a 5-minute boundary.
const T0: i64 = 1_795_029_600;
/// Rows in the full window `day_of` writes.
const FULL: i64 = 2_500;

struct Sandbox {
    dir: PathBuf,
}

impl Sandbox {
    fn new(test: &str) -> Self {
        let dir = Path::new(env!("CARGO_TARGET_TMPDIR"))
            .join(format!("files_{test}_{}", std::process::id()));
        if dir.exists() {
            fs::remove_dir_all(&dir).expect("clean");
        }
        fs::create_dir_all(dir.join("data")).expect("data root");
        fs::create_dir_all(dir.join("outside")).expect("outside");
        Self { dir }
    }

    fn root(&self) -> PathBuf {
        self.dir.join("data")
    }

    fn outside(&self) -> PathBuf {
        self.dir.join("outside")
    }

    fn open_root(&self) -> DataRoot {
        DataRoot::open(&self.root(), DEFAULT_MAX_FOOTER_BYTES).expect("data root")
    }

    /// Writes events with the real writer, in row groups of at most 1,000 rows.
    fn write(&self, writer_id: &str, events: Vec<CanonicalEvent>) {
        let mut config = SegmentConfig::new(self.root());
        config.writer_id = writer_id.to_owned();
        config.allowed_lateness_seconds = 0;
        config.max_batch_events = 1_000;
        let mut writer = SegmentWriter::new(config).expect("writer");
        for event in events {
            writer.push(event).expect("push");
        }
        writer.finish().expect("finish");
    }

    /// What the catalog would hold for every published segment under the root.
    fn catalog(&self) -> Vec<SegmentRef> {
        list_manifests(&self.root())
            .expect("manifests")
            .iter()
            .map(|m| catalog_row(&self.root(), m))
            .collect()
    }

    /// The tenant's full window.
    fn full(&self, tenant: &str) -> SegmentRef {
        self.catalog()
            .into_iter()
            .find(|r| r.tenant_id == tenant && r.row_count == FULL)
            .expect("the full window")
    }

    /// Puts a copy of a file under the root (or anywhere), creating its directories.
    fn place(&self, from: &Path, to: &Path) {
        fs::create_dir_all(to.parent().expect("parent")).expect("directories");
        fs::copy(from, to).expect("copy");
    }
}

impl Drop for Sandbox {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.dir);
    }
}

fn catalog_row(root: &Path, manifest: &Path) -> SegmentRef {
    let m = read_manifest(manifest).expect("manifest");
    let file = manifest.parent().expect("directory").join(&m.file);
    SegmentRef {
        segment_id: format!("{}-{}", m.writer_id, m.sequence),
        tenant_id: m.tenant_id,
        event_type: m.event_type,
        relative_path: file
            .strip_prefix(root)
            .expect("under the root")
            .to_str()
            .expect("UTF-8")
            .to_owned(),
        schema_version: i32::try_from(m.schema_version).expect("version"),
        segment_format_version: i32::try_from(m.segment_format_version).expect("version"),
        window_start_seconds: m.window_start_seconds,
        window_minutes: i16::try_from(m.window_minutes).expect("minutes"),
        is_late: m.late,
        event_time_min_ns: m.event_time_min_nanos,
        event_time_max_ns: m.event_time_max_nanos,
        size_bytes: i64::try_from(m.size_bytes).expect("size"),
        row_count: i64::try_from(m.row_count).expect("rows"),
        row_groups: i32::try_from(m.row_groups).expect("row groups"),
        sha256: m.sha256,
        codec: m.codec,
        page_index: m.page_index.map(|r| search_core::prune::PageIndexRef {
            offset: i64::try_from(r.offset).expect("offset"),
            length: i64::try_from(r.length).expect("length"),
            sha256: r.sha256,
        }),
    }
}

fn base_event() -> CanonicalEvent {
    let text = include_str!("../../../tests/fixtures/mikrotik/udp-snat-basic.expected.json");
    let v: serde_json::Value = serde_json::from_str(text).expect("fixture");
    serde_json::from_value(v["events"][0].clone()).expect("event")
}

/// One fictional event of `tenant` at `event_time`, received at `receive_time` (seconds).
fn event(tenant: &str, position: u64, event_time: i64, receive_time: i64) -> CanonicalEvent {
    let mut e = base_event();
    e.tenant_id = tenant.to_owned();
    e.event_time_utc = Some(Timestamp {
        seconds: event_time,
        nanos: 0,
    });
    e.receive_time_utc = Some(Timestamp {
        seconds: receive_time,
        nanos: 0,
    });
    e.ingest_ref = Some(IngestRef {
        stream: format!("test-{tenant}"),
        position,
    });
    e.event_id = format!("test-{tenant}@{position}");
    e.validation_flags.retain(|f| *f < 5);
    e
}

/// `FULL` rows in the window starting at `T0`, one row two windows later, then one late row for the first window.
fn day_of(tenant: &str) -> Vec<CanonicalEvent> {
    let mut events: Vec<_> = (0..FULL)
        .map(|i| event(tenant, i.unsigned_abs(), T0 + i % 290, T0 + i % 290))
        .collect();
    events.push(event(tenant, 2_500, T0 + 600, T0 + 600));
    events.push(event(tenant, 2_501, T0 + 10, T0 + 601));
    events
}

fn with_path(row: &SegmentRef, path: &str) -> SegmentRef {
    let mut row = row.clone();
    row.relative_path = path.to_owned();
    row
}

fn refused(root: &DataRoot, row: &SegmentRef) -> Reason {
    root.open_segment(row).expect_err("must be refused").reason
}

/// `../` enough times to climb from the file's directory to the root.
fn up_to_root(relative_path: &str) -> String {
    let depth = Path::new(relative_path)
        .parent()
        .expect("parent")
        .components()
        .count();
    "../".repeat(depth)
}

fn footer_length(file: &Path) -> u64 {
    let bytes = fs::read(file).expect("read");
    let tail = &bytes[bytes.len() - 8..bytes.len() - 4];
    u64::from(u32::from_le_bytes(tail.try_into().expect("4 bytes")))
}

fn overwrite(file: &Path, offset: u64, bytes: &[u8]) {
    fs::OpenOptions::new()
        .write(true)
        .open(file)
        .expect("open")
        .write_all_at(bytes, offset)
        .expect("write");
}

#[test]
fn a_published_segment_opens_with_its_row_groups() {
    let s = Sandbox::new("opens");
    s.write("w1", day_of("isp-a"));
    let rows = s.catalog();
    assert_eq!(
        rows.len(),
        3,
        "the full window, a later window, a late file"
    );
    assert!(rows.iter().any(|r| r.is_late), "a late file");
    let root = s.open_root();
    for row in &rows {
        let file = root.open_segment(row).expect("opens");
        let groups = &file.row_groups;
        assert_eq!(
            groups.len(),
            usize::try_from(row.row_groups).expect("count")
        );
        assert_eq!(
            groups.iter().map(|g| g.rows).sum::<u64>(),
            row.row_count.unsigned_abs()
        );
        assert_eq!(
            groups.iter().map(|g| g.event_time_min_ns).min(),
            Some(row.event_time_min_ns)
        );
        assert_eq!(
            groups.iter().map(|g| g.event_time_max_ns).max(),
            Some(row.event_time_max_ns)
        );
        for (index, group) in groups.iter().enumerate() {
            assert_eq!(group.index, index);
            assert!(
                group.rows <= 1_000 && group.compressed_bytes > 0,
                "{group:?}"
            );
            assert!(group.event_time_min_ns <= group.event_time_max_ns);
        }
        let data: u64 = groups.iter().map(|g| g.compressed_bytes).sum();
        assert!(data + file.footer_bytes < row.size_bytes.unsigned_abs());
        assert_eq!(file.metadata.num_row_groups(), groups.len());
        assert_eq!(file.path, s.root().join(&row.relative_path));
        file.verify_sha256().expect("checksum");
    }
    let full = root.open_segment(&s.full("isp-a")).expect("opens");
    assert!(
        full.row_groups.len() >= 3,
        "{} rows in groups of at most 1,000",
        FULL
    );
}

#[test]
fn unsafe_catalog_paths_are_refused_before_opening() {
    let s = Sandbox::new("paths");
    s.write("w1", day_of("isp-a"));
    let root = s.open_root();
    let good = s.full("isp-a");
    let real = s.root().join(&good.relative_path);
    // Each of these names a valid copy of the file, so only the path check can refuse it. The kernel alone would
    // follow a `..` that stays below the root.
    s.place(
        &real,
        &s.root().join(".superseded/run-1").join(&good.relative_path),
    );
    s.place(&real, &s.root().join(".inprogress/w1-1-000001.parquet"));
    let tenant_dir = good
        .relative_path
        .split('/')
        .next()
        .expect("tenant directory");
    for path in [
        real.to_str().expect("UTF-8").to_owned(),
        format!("{tenant_dir}/../{}", good.relative_path),
        format!("./{}", good.relative_path),
        format!(".superseded/run-1/{}", good.relative_path),
        ".inprogress/w1-1-000001.parquet".to_owned(),
        good.relative_path.replacen('/', "//", 1),
    ] {
        let reason = refused(&root, &with_path(&good, &path));
        assert!(matches!(reason, Reason::UnsafePath(_)), "{path}: {reason}");
    }
    root.open_segment(&good)
        .expect("the catalog's own path opens");
}

#[test]
fn symlinks_that_leave_the_root_are_refused() {
    let s = Sandbox::new("escape");
    s.write("w1", day_of("isp-a"));
    let root = s.open_root();
    let good = s.full("isp-a");
    let real = s.root().join(&good.relative_path);
    let dir = real.parent().expect("directory");
    // A byte-identical copy outside the root: only the path resolution can refuse it.
    let copy = s.outside().join("copy.parquet");
    s.place(&real, &copy);
    symlink(&copy, dir.join("absolute.parquet")).expect("link");
    symlink(
        format!("{}../outside/copy.parquet", up_to_root(&good.relative_path)),
        dir.join("relative.parquet"),
    )
    .expect("link");
    symlink(s.outside(), s.root().join("tenant=linked")).expect("link");
    symlink("../outside", s.root().join("tenant=linked-relative")).expect("link");
    // An absolute link is refused even when it points inside the root.
    symlink(&real, dir.join("absolute-inside.parquet")).expect("link");
    let parent = Path::new(&good.relative_path).parent().expect("parent");
    for path in [
        parent.join("absolute.parquet"),
        parent.join("relative.parquet"),
        PathBuf::from("tenant=linked/copy.parquet"),
        PathBuf::from("tenant=linked-relative/copy.parquet"),
        parent.join("absolute-inside.parquet"),
    ] {
        let path = path.to_str().expect("UTF-8");
        assert_eq!(
            refused(&root, &with_path(&good, path)),
            Reason::OutsideRoot,
            "{path}"
        );
    }
    // The copy itself is fine: opened through a root that contains it, it passes every check.
    let outside_root = DataRoot::open(&s.outside(), DEFAULT_MAX_FOOTER_BYTES).expect("root");
    outside_root
        .open_segment(&with_path(&good, "copy.parquet"))
        .expect("the same bytes inside their own root");
}

#[test]
fn a_symlink_inside_the_root_is_followed_and_still_checked() {
    let s = Sandbox::new("inside");
    s.write("w1", day_of("isp-a"));
    s.write("w2", day_of("isp-b"));
    let root = s.open_root();
    let a = s.full("isp-a");
    let b = s.full("isp-b");
    let dir = s.root().join(&a.relative_path);
    let dir = dir.parent().expect("directory");
    let name = Path::new(&a.relative_path).file_name().expect("name");
    symlink(name, dir.join("same.parquet")).expect("link");
    symlink(
        format!("{}{}", up_to_root(&a.relative_path), b.relative_path),
        dir.join("other-tenant.parquet"),
    )
    .expect("link");
    let parent = Path::new(&a.relative_path).parent().expect("parent");
    let same = parent.join("same.parquet");
    root.open_segment(&with_path(&a, same.to_str().expect("UTF-8")))
        .expect("a link to the catalogued file itself");
    // A link to another tenant's file inside the root resolves, and the checks refuse it.
    let other = parent.join("other-tenant.parquet");
    let reason = refused(&root, &with_path(&a, other.to_str().expect("UTF-8")));
    assert!(
        matches!(
            &reason,
            Reason::SizeDiffers { .. }
                | Reason::FooterDiffers {
                    field: "isp.tenant_id",
                    ..
                }
        ),
        "{reason}"
    );
}

type Change = Box<dyn Fn(&mut SegmentRef)>;

#[test]
fn a_file_that_differs_from_its_catalog_row_is_refused() {
    let s = Sandbox::new("differs");
    s.write("w1", day_of("isp-a"));
    let root = s.open_root();
    let good = s.full("isp-a");
    let cases: Vec<(&str, Change)> = vec![
        (
            "isp.tenant_id",
            Box::new(|r| r.tenant_id = "isp-b".to_owned()),
        ),
        (
            "isp.event_type",
            Box::new(|r| r.event_type = "dhcp_lease".to_owned()),
        ),
        (
            "isp.window_start_seconds",
            Box::new(|r| r.window_start_seconds += 300),
        ),
        ("isp.window_minutes", Box::new(|r| r.window_minutes = 15)),
        ("isp.late", Box::new(|r| r.is_late = true)),
        ("isp.schema_version", Box::new(|r| r.schema_version += 1)),
        (
            "isp.segment_format_version",
            Box::new(|r| r.segment_format_version = 1),
        ),
        ("row groups", Box::new(|r| r.row_groups += 1)),
        ("rows", Box::new(|r| r.row_count -= 1)),
        (
            "earliest event time",
            Box::new(|r| r.event_time_min_ns -= 1),
        ),
        ("latest event time", Box::new(|r| r.event_time_max_ns += 1)),
        ("codec", Box::new(|r| r.codec = "snappy".to_owned())),
    ];
    for (expected, change) in cases {
        let mut row = good.clone();
        change(&mut row);
        match refused(&root, &row) {
            Reason::FooterDiffers { field, .. } => assert_eq!(field, expected),
            other => panic!("{expected}: {other}"),
        }
    }
    let mut row = good.clone();
    row.size_bytes += 1;
    assert_eq!(
        refused(&root, &row),
        Reason::SizeDiffers {
            catalog: good.size_bytes + 1,
            file: good.size_bytes.unsigned_abs()
        }
    );
    root.open_segment(&good).expect("the unchanged row opens");
}

#[test]
fn missing_damaged_and_foreign_files_are_refused() {
    let s = Sandbox::new("damaged");
    s.write("w1", day_of("isp-a"));
    let root = s.open_root();
    let good = s.full("isp-a");
    let real = s.root().join(&good.relative_path);
    let size = good.size_bytes.unsigned_abs();
    let footer = footer_length(&real);
    let at = |name: &str| s.root().join("tenant=isp-a").join(name);
    let row = |name: &str| with_path(&good, &format!("tenant=isp-a/{name}"));

    assert_eq!(refused(&root, &row("none.parquet")), Reason::Missing);
    fs::create_dir_all(at("directory.parquet")).expect("directory");
    assert_eq!(refused(&root, &row("directory.parquet")), Reason::NotAFile);

    // A FIFO must be refused at once, not block the search waiting for a writer.
    let status = Command::new("mkfifo")
        .arg(at("fifo.parquet"))
        .status()
        .expect("mkfifo");
    assert!(status.success());
    let (send, receive) = mpsc::channel();
    let fifo_root = s.open_root();
    let fifo_row = row("fifo.parquet");
    std::thread::spawn(move || {
        let _ = send.send(fifo_root.open_segment(&fifo_row).map(|_| ()));
    });
    let answer = receive
        .recv_timeout(Duration::from_secs(10))
        .expect("no blocking");
    assert_eq!(answer.expect_err("refused").reason, Reason::NotAFile);

    let short = at("short.parquet");
    s.place(&real, &short);
    fs::OpenOptions::new()
        .write(true)
        .open(&short)
        .expect("open")
        .set_len(size - 1)
        .expect("truncate");
    assert!(matches!(
        refused(&root, &row("short.parquet")),
        Reason::SizeDiffers { .. }
    ));

    fs::write(
        at("zeros.parquet"),
        vec![0u8; usize::try_from(size).expect("size")],
    )
    .expect("zeros");
    assert_eq!(refused(&root, &row("zeros.parquet")), Reason::NotParquet);

    let long = at("long-footer.parquet");
    s.place(&real, &long);
    overwrite(
        &long,
        size - 8,
        &u32::try_from(size).expect("size").to_le_bytes(),
    );
    assert_eq!(
        refused(&root, &row("long-footer.parquet")),
        Reason::BadFooter("longer than the file".to_owned())
    );

    let blank = at("blank-footer.parquet");
    s.place(&real, &blank);
    overwrite(
        &blank,
        size - 8 - footer,
        &vec![0u8; usize::try_from(footer).expect("footer")],
    );
    assert!(matches!(
        refused(&root, &row("blank-footer.parquet")),
        Reason::BadFooter(_)
    ));

    let encrypted = at("encrypted.parquet");
    s.place(&real, &encrypted);
    overwrite(&encrypted, size - 4, b"PARE");
    assert_eq!(
        refused(&root, &row("encrypted.parquet")),
        Reason::BadFooter("encrypted footer".to_owned())
    );

    // The footer limit is applied before the footer is read.
    let small = DataRoot::open(&s.root(), 64).expect("root");
    assert_eq!(
        refused(&small, &good),
        Reason::FooterTooLarge {
            bytes: footer,
            limit: 64
        }
    );
    root.open_segment(&good).expect("the original still opens");
}

#[test]
fn the_checksum_catches_a_change_the_footer_cannot() {
    let s = Sandbox::new("checksum");
    s.write("w1", day_of("isp-a"));
    let root = s.open_root();
    let good = s.full("isp-a");
    let real = s.root().join(&good.relative_path);
    root.open_segment(&good)
        .expect("opens")
        .verify_sha256()
        .expect("matches");
    // One byte changed in the data, well before the footer: same size, same footer.
    let flipped = s.root().join("tenant=isp-a/flipped.parquet");
    s.place(&real, &flipped);
    let mut byte = [0u8; 1];
    fs::File::open(&flipped)
        .expect("open")
        .read_exact_at(&mut byte, 100)
        .expect("read");
    overwrite(&flipped, 100, &[byte[0] ^ 0xff]);
    let row = with_path(&good, "tenant=isp-a/flipped.parquet");
    let file = root
        .open_segment(&row)
        .expect("size and footer still agree");
    assert_eq!(
        file.verify_sha256().expect_err("checksum").reason,
        Reason::ChecksumDiffers
    );
}
