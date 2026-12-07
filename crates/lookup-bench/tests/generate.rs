//! The generator against the real parser and the real segment writer (part 2.2a1), at a small size.

use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};

use jiff::tz::TimeZone;
use lookup_bench::generate::{directories, parse_line, receive_time, registry, stamp};
use lookup_bench::model::ZONE;
use lookup_bench::{Model, Probe, Shape, generate};
use segment_writer::manifest::read_manifest;
use segment_writer::{list_manifests, read_events};

fn sandbox(test: &str) -> PathBuf {
    let dir =
        Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("bench_{test}_{}", std::process::id()));
    if dir.exists() {
        fs::remove_dir_all(&dir).expect("clean");
    }
    fs::create_dir_all(&dir).expect("sandbox");
    dir
}

fn small(lines_per_second: u32, seconds: u32) -> Shape {
    Shape {
        tenants: 2,
        routers_per_tenant: 2,
        lines_per_second,
        seconds,
        ..Shape::default()
    }
}

#[test]
fn every_line_parses_into_the_event_it_describes() {
    let dir = sandbox("parse");
    let model = Model::new(&small(1_000, 3)).expect("model");
    let inventory = dir.join("devices.yaml");
    fs::write(&inventory, model.inventory_yaml()).expect("inventory");
    let directories = directories(&model, &inventory).expect("inventory loads");
    let registry = registry().expect("registry");
    let zone = TimeZone::get(ZONE).expect("zone");
    let mut text = String::new();
    for k in 0..model.shape.lines() {
        let d = model.draw(k);
        let router = &model.routers[d.router as usize];
        text.clear();
        let local = stamp(&zone, model.shape.start + i64::from(d.second)).expect("stamp");
        model.text(&d, &local, &mut text);
        let receive = receive_time(&model.shape, d.second, d.offset_ns);
        let e = parse_line(
            &model,
            &directories,
            &registry,
            "bench:test",
            k,
            &text,
            receive,
        )
        .unwrap_or_else(|why| panic!("{why}\n{text}"));
        assert_eq!(e.tenant_id, router.tenant_id);
        assert_eq!(e.device_id, router.device_id);
        assert_eq!(
            e.event_time_utc.as_ref().map(|t| t.seconds),
            Some(model.shape.start + i64::from(d.second))
        );
        assert_eq!(e.receive_time_utc, Some(receive));
        assert_eq!(e.protocol, if d.tcp { 1 } else { 2 });
        assert_eq!(e.public_ip, d.public_ip.to_string());
        assert_eq!(e.public_port, Some(u32::from(d.public_port)));
        assert_eq!(e.private_ip, d.private_ip.to_string());
        assert_eq!(e.private_port, Some(u32::from(d.private_port)));
        assert_eq!(e.destination_ip, d.destination_ip.to_string());
        assert_eq!(e.destination_port, Some(u32::from(d.destination_port)));
        assert_eq!(e.raw_message, text);
    }
    fs::remove_dir_all(&dir).expect("clean");
}

#[test]
fn a_small_run_reconciles_and_every_probe_is_in_the_data() {
    let dir = sandbox("run");
    // 330 seconds: two 5-minute windows. Lines per second kept small for a debug build.
    let shape = small(200, 330);
    let report = generate(&shape, &dir, 100).expect("generate");
    assert_eq!(report.lines, shape.lines());
    assert_eq!(report.rows, report.lines, "every line is a row");
    assert_eq!(report.windows, 2);
    // Two tenants, two windows, two writer shards: at least one file each.
    assert!(report.segments >= 8, "{report:?}");
    assert!(report.row_groups >= report.segments);

    let mut rows = 0u64;
    let mut by_id = HashMap::new();
    for manifest in list_manifests(&dir.join("data")).expect("manifests") {
        let m = read_manifest(&manifest).expect("manifest");
        let file = manifest.parent().expect("directory").join(&m.file);
        let events = read_events(&file).expect("events");
        rows += events.len() as u64;
        for e in events {
            by_id.insert(e.event_id.clone(), e);
        }
    }
    assert_eq!(rows, report.rows);
    assert_eq!(by_id.len() as u64, report.rows, "event ids are unique");

    let probes: Vec<Probe> = fs::read_to_string(dir.join("probes.jsonl"))
        .expect("probes")
        .lines()
        .map(|l| serde_json::from_str(l).expect("probe"))
        .collect();
    assert_eq!(probes.len() as u64, report.probes);
    assert!(probes.len() >= 90, "{}", probes.len());
    for p in &probes {
        let e = by_id
            .get(&p.event_id)
            .unwrap_or_else(|| panic!("probe {} not written", p.line));
        assert_eq!(
            (
                e.public_ip.as_str(),
                e.public_port,
                e.protocol,
                e.event_time_utc.as_ref().map(|t| t.seconds)
            ),
            (
                p.public_ip.as_str(),
                Some(p.public_port),
                if p.protocol == "tcp" { 1 } else { 2 },
                Some(p.event_time_seconds)
            )
        );
    }
    let again = generate(&shape, &dir, 100).expect_err("never writes over a dataset");
    assert!(again.contains("not empty"), "{again}");
    fs::remove_dir_all(&dir).expect("clean");
}
