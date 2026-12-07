//! Writes the fictional dataset: lines from the model, parsed by the real MikroTik parser (`parser-core`, the same
//! call `isp-parse` makes) and written by the real segment writer with its production settings, one writer per
//! shard. Any line the parser would quarantine stops the run: it would mean the generator is wrong.

use std::collections::BTreeMap;
use std::fs;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::time::Instant;

use common::canonical::v1::CanonicalEvent;
use isp_parse::inventory::{FileDirectory, Scope};
use jiff::Timestamp as Moment;
use jiff::tz::TimeZone;
use parser_core::admission::AdmissionLimits;
use parser_core::{IngestContext, ParseOutcome, ParserLimits, ParserRegistry, process_record};
use parser_mikrotik::MikrotikParser;
use pbjson_types::Timestamp;
use segment_writer::manifest::read_manifest;
use segment_writer::{SegmentConfig, SegmentWriter, list_manifests};
use serde::{Deserialize, Serialize};

use crate::model::{Model, Shape, ZONE};

/// Receive time is the line's position in its second plus this delay.
const RECEIVE_DELAY_NS: u32 = 150_000_000;
/// Collector id recorded in every event.
const COLLECTOR: &str = "bench";

/// A sampled line: what a lookup for it must find.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Probe {
    /// Line number.
    pub line: u64,
    /// Tenant.
    pub tenant_id: String,
    /// Router.
    pub device_id: String,
    /// The event's id, `stream@position`.
    pub event_id: String,
    /// Event time, seconds since the epoch.
    pub event_time_seconds: i64,
    /// `tcp` or `udp`.
    pub protocol: String,
    /// Public NAT address.
    pub public_ip: String,
    /// Public NAT port.
    pub public_port: u32,
    /// Subscriber address.
    pub private_ip: String,
    /// Subscriber port.
    pub private_port: u32,
    /// Destination address.
    pub destination_ip: String,
    /// Destination port.
    pub destination_port: u32,
}

impl Probe {
    fn from_event(line: u64, e: &CanonicalEvent) -> Self {
        Self {
            line,
            tenant_id: e.tenant_id.clone(),
            device_id: e.device_id.clone(),
            event_id: e.event_id.clone(),
            event_time_seconds: e.event_time_utc.as_ref().map_or(0, |t| t.seconds),
            protocol: match e.protocol {
                1 => "tcp",
                2 => "udp",
                _ => "other",
            }
            .to_owned(),
            public_ip: e.public_ip.clone(),
            public_port: e.public_port.unwrap_or_default(),
            private_ip: e.private_ip.clone(),
            private_port: e.private_port.unwrap_or_default(),
            destination_ip: e.destination_ip.clone(),
            destination_port: e.destination_port.unwrap_or_default(),
        }
    }
}

/// What a run wrote.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Report {
    /// The shape it was written from.
    pub shape: Shape,
    /// Lines generated and parsed.
    pub lines: u64,
    /// Rows in the published segments.
    pub rows: u64,
    /// Published segments.
    pub segments: u64,
    /// Row groups in them.
    pub row_groups: u64,
    /// Their bytes.
    pub bytes: u64,
    /// Bytes per row.
    pub bytes_per_row: f64,
    /// Distinct event-time windows.
    pub windows: u64,
    /// Segments per window, the busiest window.
    pub most_segments_in_a_window: u64,
    /// Row groups per window, the busiest window.
    pub most_row_groups_in_a_window: u64,
    /// Sampled lines written to `probes.jsonl`.
    pub probes: u64,
    /// Wall time of the run.
    pub seconds_elapsed: f64,
    /// Rows written per second of wall time.
    pub rows_per_second: f64,
}

/// What one writer shard did.
struct ShardResult {
    lines: u64,
    probes: Vec<Probe>,
}

/// The router's local time of a second, as an RFC 3164 timestamp (`Nov 18 23:20:00`).
///
/// # Errors
/// If the second is out of range.
pub fn stamp(zone: &TimeZone, second: i64) -> Result<String, String> {
    let local = Moment::from_second(second)
        .map_err(|e| e.to_string())?
        .to_zoned(zone.clone());
    Ok(format!(
        "{} {:2} {}",
        local.strftime("%b"),
        local.day(),
        local.strftime("%H:%M:%S")
    ))
}

/// The receive time of a draw.
#[must_use]
pub fn receive_time(shape: &Shape, second: u32, offset_ns: u32) -> Timestamp {
    let nanos = u64::from(offset_ns) + u64::from(RECEIVE_DELAY_NS);
    Timestamp {
        seconds: shape.start + i64::from(second) + (nanos / 1_000_000_000) as i64,
        nanos: (nanos % 1_000_000_000) as i32,
    }
}

/// Parsers for every tenant, built from the fictional inventory in `dir`.
///
/// # Errors
/// If the inventory does not load.
pub fn directories(model: &Model, inventory: &Path) -> Result<Vec<FileDirectory>, String> {
    (0..model.shape.tenants)
        .map(|t| {
            FileDirectory::load(
                inventory,
                Scope::Tenant(&format!("bench-t{}", t + 1)),
                AdmissionLimits::default(),
            )
            .map_err(|e| format!("inventory: {e}"))
        })
        .collect()
}

/// The parsers' registry: the MikroTik parser only, as in `isp-parse`.
///
/// # Errors
/// Never in practice; the registry refuses only a second parser with the same id.
pub fn registry() -> Result<ParserRegistry, String> {
    let mut registry = ParserRegistry::new();
    registry
        .register(Box::new(MikrotikParser))
        .map_err(|e| e.to_string())?;
    Ok(registry)
}

/// Parses line `k` exactly as `isp-parse` would.
///
/// # Errors
/// If the parser quarantines it.
pub fn parse_line(
    model: &Model,
    directories: &[FileDirectory],
    registry: &ParserRegistry,
    stream: &str,
    k: u64,
    text: &str,
    receive: Timestamp,
) -> Result<CanonicalEvent, String> {
    let (router, _) = model.route(k);
    let tenant = model
        .routers
        .get(router as usize)
        .map_or(0, |r| r.tenant as usize);
    let directory = directories
        .get(tenant)
        .ok_or_else(|| format!("no inventory for tenant {tenant}"))?;
    let ingest = IngestContext {
        stream,
        position: k,
        receive_time_utc: receive,
        source_address: directory.source_for(text.as_bytes()),
        collector_id: COLLECTOR,
    };
    match process_record(
        text.as_bytes(),
        &ingest,
        directory,
        registry,
        &ParserLimits::default(),
    ) {
        ParseOutcome::Event(event) => Ok(*event),
        ParseOutcome::Quarantine(q) => Err(format!(
            "line {k} was quarantined ({:?}): the generator is wrong",
            q.reason
        )),
    }
}

/// Writes one shard's lines.
fn shard(
    model: &Model,
    inventory: &Path,
    data: &Path,
    me: u32,
    probe_every: u64,
) -> Result<ShardResult, String> {
    let directories = directories(model, inventory)?;
    let registry = registry()?;
    let zone = TimeZone::get(ZONE).map_err(|e| e.to_string())?;
    let streams: Vec<String> = model
        .routers
        .iter()
        .map(|r| format!("bench:{}", r.device_id))
        .collect();
    let mut config = SegmentConfig::new(data.to_path_buf());
    config.writer_id = format!("benchw{me}");
    let mut writer = SegmentWriter::new(config).map_err(|e| e.to_string())?;
    let (mut lines, mut probes) = (0u64, Vec::new());
    let (mut stamped, mut local) = (u32::MAX, String::new());
    let mut text = String::with_capacity(320);
    for k in 0..model.shape.lines() {
        if model.route(k).1 != me {
            continue;
        }
        let d = model.draw(k);
        if d.second != stamped {
            local = stamp(&zone, model.shape.start + i64::from(d.second))?;
            stamped = d.second;
        }
        text.clear();
        model.text(&d, &local, &mut text);
        let stream = streams
            .get(d.router as usize)
            .map_or("bench", String::as_str);
        let receive = receive_time(&model.shape, d.second, d.offset_ns);
        let event = parse_line(model, &directories, &registry, stream, k, &text, receive)?;
        if k % probe_every == 0 {
            probes.push(Probe::from_event(k, &event));
        }
        writer.push(event).map_err(|e| e.to_string())?;
        lines += 1;
    }
    writer.finish().map_err(|e| e.to_string())?;
    Ok(ShardResult { lines, probes })
}

/// Writes the dataset under `out`: `devices.yaml`, `data/`, `probes.jsonl` and `report.json`.
///
/// # Errors
/// If the shape is invalid, `out/data` already holds files, or anything fails.
pub fn generate(shape: &Shape, out: &Path, probes: u64) -> Result<Report, String> {
    let model = Model::new(shape)?;
    let data = out.join("data");
    if data.exists()
        && fs::read_dir(&data)
            .map_err(|e| e.to_string())?
            .next()
            .is_some()
    {
        return Err(format!(
            "{} is not empty; choose a new --out",
            data.display()
        ));
    }
    fs::create_dir_all(&data).map_err(|e| format!("cannot create {}: {e}", data.display()))?;
    let inventory = out.join("devices.yaml");
    fs::write(&inventory, model.inventory_yaml()).map_err(|e| e.to_string())?;
    let probe_every = (shape.lines() / probes.max(1)).max(1);
    let started = Instant::now();
    let results: Vec<Result<ShardResult, String>> = std::thread::scope(|scope| {
        let handles: Vec<_> = (0..shape.writers)
            .map(|me| {
                let (model, inventory, data) = (&model, &inventory, &data);
                scope.spawn(move || shard(model, inventory, data, me, probe_every))
            })
            .collect();
        handles
            .into_iter()
            .map(|h| {
                h.join()
                    .unwrap_or_else(|_| Err("a writer thread panicked".to_owned()))
            })
            .collect()
    });
    let elapsed = started.elapsed().as_secs_f64();
    let mut lines = 0;
    let mut sampled = Vec::new();
    for result in results {
        let result = result?;
        lines += result.lines;
        sampled.extend(result.probes);
    }
    sampled.sort_by_key(|p| p.line);
    let report = summarize(shape, &data, lines, sampled.len() as u64, elapsed)?;
    write_jsonl(&out.join("probes.jsonl"), &sampled)?;
    let text = serde_json::to_string_pretty(&report).map_err(|e| e.to_string())?;
    fs::write(out.join("report.json"), text + "\n").map_err(|e| e.to_string())?;
    Ok(report)
}

fn write_jsonl(path: &PathBuf, probes: &[Probe]) -> Result<(), String> {
    let mut file = fs::File::create(path).map_err(|e| e.to_string())?;
    for probe in probes {
        let line = serde_json::to_string(probe).map_err(|e| e.to_string())?;
        writeln!(file, "{line}").map_err(|e| e.to_string())?;
    }
    Ok(())
}

/// Sums the published manifests.
fn summarize(
    shape: &Shape,
    data: &Path,
    lines: u64,
    probes: u64,
    elapsed: f64,
) -> Result<Report, String> {
    let (mut rows, mut segments, mut row_groups, mut bytes) = (0u64, 0u64, 0u64, 0u64);
    let mut windows: BTreeMap<i64, (u64, u64)> = BTreeMap::new();
    for path in list_manifests(data).map_err(|e| e.to_string())? {
        let m = read_manifest(&path).map_err(|e| e.to_string())?;
        rows += m.row_count;
        segments += 1;
        row_groups += m.row_groups;
        bytes += m.size_bytes;
        let window = windows.entry(m.window_start_seconds).or_default();
        window.0 += 1;
        window.1 += m.row_groups;
    }
    Ok(Report {
        shape: shape.clone(),
        lines,
        rows,
        segments,
        row_groups,
        bytes,
        bytes_per_row: if rows == 0 {
            0.0
        } else {
            bytes as f64 / rows as f64
        },
        windows: windows.len() as u64,
        most_segments_in_a_window: windows.values().map(|w| w.0).max().unwrap_or(0),
        most_row_groups_in_a_window: windows.values().map(|w| w.1).max().unwrap_or(0),
        probes,
        seconds_elapsed: elapsed,
        rows_per_second: if elapsed > 0.0 {
            rows as f64 / elapsed
        } else {
            0.0
        },
    })
}
