//! Offline benchmark of the worker's processing path, for the allocator decision (D-29).
//!
//! It reads a log file, wraps each line in an envelope and runs the real `process` function on
//! several threads. It prints counts and timing only, never log content.

use std::io::{BufRead, BufReader};
use std::path::Path;
use std::time::Instant;

use common::canonical::v1::IngestEnvelope;
use common::envelope::ENVELOPE_VERSION;
use inventory::{InventoryHandle, PlatformSettings};
use parser_core::ReportedNames;
use parser_core::admission::{AdmissionLimits, AdmissionMode};
use parser_core::envelope::parse_header;
use pbjson_types::Timestamp;
use prost::Message;

use crate::WorkerError;
use crate::process::{Engine, Output, RawRecord, process};
use crate::run::registry;

const MAX_LINES: usize = 10_000_000;
const MAX_LINE_BYTES: usize = 8192;
const RECEIVE_SECONDS: i64 = 1_795_029_600;
const UNKNOWN_SOURCE: &str = "192.0.2.1";

/// What a benchmark run measured.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct BenchResult {
    /// Lines processed.
    pub lines: u64,
    /// Events produced.
    pub events: u64,
    /// Quarantine records produced.
    pub quarantined: u64,
    /// Seconds of processing.
    pub seconds: f64,
    /// Peak resident memory in KiB.
    pub peak_rss_kib: u64,
}

fn peak_rss_kib() -> u64 {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|text| {
            text.lines()
                .find_map(|l| l.strip_prefix("VmHWM:"))
                .and_then(|v| v.split_whitespace().next())
                .and_then(|v| v.parse().ok())
        })
        .unwrap_or(0)
}

/// Runs the benchmark.
///
/// # Errors
/// Fails if the input or inventory cannot be read.
pub fn run(
    input: &Path,
    inventory: &Path,
    threads: usize,
    rounds: usize,
) -> Result<BenchResult, WorkerError> {
    let admission = AdmissionLimits {
        mode: AdmissionMode::Monitor,
        late_window_seconds: 86_400 * 365,
    };
    let handle = InventoryHandle::open(inventory, PlatformSettings::offline(admission))
        .map_err(|e| WorkerError::Config(e.to_string()))?;
    let snapshot = handle.snapshot();
    let registry = registry()?;
    let zone = jiff::tz::TimeZone::UTC;
    let engine = Engine {
        directory: &snapshot,
        registry: &registry,
        limits: parser_core::ParserLimits::default(),
        admission,
        archive_zone: &zone,
    };

    let file = std::fs::File::open(input)
        .map_err(|e| WorkerError::Io(format!("cannot open {}: {e}", input.display())))?;
    let mut reader = BufReader::new(file);
    let mut line = Vec::with_capacity(MAX_LINE_BYTES);
    let mut records = Vec::new();
    while records.len() < MAX_LINES {
        line.clear();
        let read = reader
            .read_until(b'\n', &mut line)
            .map_err(|e| WorkerError::Io(format!("cannot read {}: {e}", input.display())))?;
        if read == 0 {
            break;
        }
        if line.last() == Some(&b'\n') {
            line.pop();
        }
        line.truncate(MAX_LINE_BYTES);
        // Each line must come from its own router, or the parser would never run.
        let source = std::str::from_utf8(&line)
            .ok()
            .and_then(parse_header)
            .and_then(|h| snapshot.device_by_names(ReportedNames::from_header(&h)))
            .and_then(|d| d.source_addresses.first().cloned())
            .unwrap_or_else(|| UNKNOWN_SOURCE.to_owned());
        let envelope = IngestEnvelope {
            envelope_version: ENVELOPE_VERSION,
            receive_time_utc: Some(Timestamp {
                seconds: RECEIVE_SECONDS,
                nanos: 0,
            }),
            collector_id: "bench".to_owned(),
            source_address: source,
            device_id: String::new(),
            tenant_id: String::new(),
            raw_payload: line.clone(),
            raw_length: line.len() as u64,
            ingest_id: String::new(),
            replay_generation: 0,
            replay_of: String::new(),
        };
        records.push(RawRecord {
            partition: 0,
            offset: i64::try_from(records.len()).unwrap_or(i64::MAX),
            payload: envelope.encode_to_vec(),
            broker_time_ms: None,
        });
    }

    let chunk = records.len().div_ceil(threads.max(1)).max(1);
    let started = Instant::now();
    let (mut events, mut quarantined) = (0u64, 0u64);
    for _ in 0..rounds.max(1) {
        let totals = std::thread::scope(|scope| {
            let handles: Vec<_> = records
                .chunks(chunk)
                .map(|part| {
                    let engine = &engine;
                    scope.spawn(move || {
                        let (mut e, mut q) = (0u64, 0u64);
                        for record in part {
                            match process(engine, "bench", record).output {
                                Output::Event(_) => e += 1,
                                Output::Quarantine(..) => q += 1,
                            }
                        }
                        (e, q)
                    })
                })
                .collect();
            let mut sum = Ok((0u64, 0u64));
            for handle in handles {
                match (handle.join(), &mut sum) {
                    (Ok((e, q)), Ok((se, sq))) => {
                        *se += e;
                        *sq += q;
                    }
                    _ => sum = Err(WorkerError::Io("a benchmark thread failed".to_owned())),
                }
            }
            sum
        })?;
        events += totals.0;
        quarantined += totals.1;
    }
    Ok(BenchResult {
        lines: records.len() as u64 * rounds.max(1) as u64,
        events,
        quarantined,
        seconds: started.elapsed().as_secs_f64(),
        peak_rss_kib: peak_rss_kib(),
    })
}
