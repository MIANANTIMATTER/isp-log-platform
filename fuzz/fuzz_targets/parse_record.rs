//! Every input line must yield exactly one schema-valid outcome that preserves the raw evidence.
//! Lines whose tag is the BNG's `NAT` go to a BNG device (ADR 0033), every other line to a MikroTik
//! device, so both parsers are fuzzed in the same run and time budget. The corpus is seeded from
//! every fixture, BNG ones included.
#![no_main]

use std::sync::LazyLock;

use common::canonical::v1::Vendor;
use common::validation::{ValidationLimits, validate_event, validate_quarantine};
use jiff::tz::TimeZone;
use libfuzzer_sys::fuzz_target;
use parser_core::{
    DeviceContext, DeviceDirectory, DeviceLookup, IngestContext, ParseOutcome, ParserLimits,
    ParserRegistry, ReportedNames, SourceInfo, process_record,
};
use parser_mikrotik::MikrotikParser;
use pbjson_types::Timestamp;

/// Accepts any router name, so mutated lines reach a vendor parser: the BNG for the tag `NAT`,
/// MikroTik otherwise.
struct AnyDevice {
    mikrotik: DeviceContext,
    bng: DeviceContext,
}

impl DeviceDirectory for AnyDevice {
    fn source(&self, _source: &str) -> Option<SourceInfo<'_>> {
        Some(SourceInfo {
            tenant_id: &self.mikrotik.tenant_id,
            vendor: Vendor::Other,
        })
    }

    fn device(&self, _source: &str, names: ReportedNames<'_>) -> DeviceLookup<'_> {
        if names.tag == parser_bng::APP_NAME {
            DeviceLookup::Found(&self.bng)
        } else {
            DeviceLookup::Found(&self.mikrotik)
        }
    }
}

fn device(id: &str, vendor: Vendor, parser_id: &str, parser_version: &str) -> DeviceContext {
    DeviceContext {
        tenant_id: "tenant-example".into(),
        device_id: id.into(),
        hostname: "EXAMPLE-FUZZ".into(),
        vendor,
        model: String::new(),
        parser_id: parser_id.into(),
        parser_version: parser_version.into(),
        timezone: TimeZone::get("Asia/Karachi").ok(),
        clock_skew_tolerance_seconds: 300,
        admission: parser_core::admission::AdmissionPolicy::default(),
    }
}

static DIRECTORY: LazyLock<AnyDevice> = LazyLock::new(|| AnyDevice {
    mikrotik: device(
        "dev-fuzz",
        Vendor::Mikrotik,
        parser_mikrotik::PARSER_ID,
        parser_mikrotik::PARSER_VERSION,
    ),
    bng: device(
        "dev-fuzz-bng",
        Vendor::Bng,
        parser_bng::PARSER_ID,
        parser_bng::PARSER_VERSION,
    ),
});

static REGISTRY: LazyLock<ParserRegistry> = LazyLock::new(|| {
    let mut registry = ParserRegistry::new();
    assert!(registry.register(Box::new(MikrotikParser)).is_ok());
    assert!(registry.register(Box::new(parser_bng::BngParser)).is_ok());
    registry
});

fuzz_target!(|data: &[u8]| {
    let limits = ValidationLimits::default();
    for raw in data.split(|b| *b == b'\n') {
        let ingest = IngestContext {
            stream: "fuzz",
            position: 0,
            receive_time_utc: Timestamp {
                seconds: 1_795_029_601,
                nanos: 0,
            },
            source_address: "192.0.2.12",
            collector_id: "collector-fuzz",
        };
        let outcome = process_record(
            raw,
            &ingest,
            &*DIRECTORY,
            &*REGISTRY,
            &ParserLimits::default(),
        );
        match outcome {
            ParseOutcome::Event(e) => {
                assert_eq!(validate_event(&e, &limits), Ok(()));
                assert_eq!(e.raw_message.as_bytes(), raw);
            }
            ParseOutcome::Quarantine(q) => {
                assert_eq!(validate_quarantine(&q, &limits), Ok(()));
                assert_eq!(q.raw_length, raw.len() as u64);
                assert!(raw.starts_with(&q.raw_payload));
            }
        }
    }
});
