//! Parser throughput: lines per second on one core, over the anonymized real fixture lines.

use std::hint::black_box;

use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use parser_core::{IngestContext, ParseOutcome, ParserLimits, process_record};
use pbjson_types::Timestamp;

#[path = "../tests/support/mod.rs"]
mod support;

const LINES: &[(&str, &str)] = &[
    (
        "192.0.2.12",
        include_str!("../../../tests/fixtures/mikrotik/udp-snat-basic.log"),
    ),
    (
        "192.0.2.14",
        include_str!("../../../tests/fixtures/mikrotik/tcp-flags-ack-psh-hairpin.log"),
    ),
    (
        "192.0.2.11",
        include_str!("../../../tests/fixtures/mikrotik/repeated-message.log"),
    ),
    (
        "192.0.2.13",
        include_str!("../../../tests/fixtures/mikrotik/packet-mark-double-space.log"),
    ),
    (
        "192.0.2.12",
        include_str!("../../../tests/fixtures/mikrotik/identical-duplicates.log"),
    ),
];

fn bench_parse(c: &mut Criterion) {
    let directory = support::load_directory();
    let registry = support::registry();
    let limits = ParserLimits::default();
    let lines: Vec<(&str, &[u8])> = LINES
        .iter()
        .flat_map(|(source, text)| text.lines().map(|l| (*source, l.as_bytes())))
        .collect();
    let receive = Timestamp {
        seconds: 1_795_029_601,
        nanos: 0,
    };

    let mut group = c.benchmark_group("mikrotik");
    group.throughput(Throughput::Elements(lines.len() as u64));
    group.bench_function("process_record", |b| {
        b.iter(|| {
            let mut accepted = 0u32;
            for (position, (source, line)) in lines.iter().enumerate() {
                let ingest = IngestContext {
                    stream: "bench",
                    position: position as u64,
                    receive_time_utc: receive,
                    source_address: source,
                    collector_id: "collector-dev-01",
                };
                let outcome =
                    process_record(black_box(line), &ingest, &directory, &registry, &limits);
                if matches!(outcome, ParseOutcome::Event(_)) {
                    accepted += 1;
                }
            }
            assert_eq!(accepted as usize, lines.len());
            accepted
        });
    });
    group.finish();
}

criterion_group!(benches, bench_parse);
criterion_main!(benches);
