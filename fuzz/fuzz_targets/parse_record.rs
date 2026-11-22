//! Every input line must yield exactly one schema-valid outcome that preserves the raw evidence.
#![no_main]

use std::sync::LazyLock;

use common::canonical::v1::Vendor;
use common::validation::{ValidationLimits, validate_event, validate_quarantine};
use jiff::tz::TimeZone;
use libfuzzer_sys::fuzz_target;
use parser_core::{
    DeviceContext, DeviceDirectory, DeviceLookup, IngestContext, ParseOutcome, ParserLimits,
    ParserRegistry, SourceInfo, process_record,
};
use parser_mikrotik::{MikrotikParser, PARSER_ID, PARSER_VERSION};
use pbjson_types::Timestamp;

/// Accepts any router name, so mutated lines reach the vendor parser.
struct AnyDevice(DeviceContext);

impl DeviceDirectory for AnyDevice {
    fn source(&self, _source: &str) -> Option<SourceInfo<'_>> {
        Some(SourceInfo {
            tenant_id: &self.0.tenant_id,
            vendor: self.0.vendor,
        })
    }

    fn device(&self, _source: &str, _name: &str) -> DeviceLookup<'_> {
        DeviceLookup::Found(&self.0)
    }
}

static DIRECTORY: LazyLock<AnyDevice> = LazyLock::new(|| {
    AnyDevice(DeviceContext {
        tenant_id: "tenant-example".into(),
        device_id: "dev-fuzz".into(),
        hostname: "EXAMPLE-FUZZ".into(),
        vendor: Vendor::Mikrotik,
        model: String::new(),
        parser_id: PARSER_ID.into(),
        parser_version: PARSER_VERSION.into(),
        timezone: TimeZone::get("Asia/Karachi").ok(),
        clock_skew_tolerance_seconds: 300,
        admission: parser_core::admission::AdmissionPolicy::default(),
    })
});

static REGISTRY: LazyLock<ParserRegistry> = LazyLock::new(|| {
    let mut registry = ParserRegistry::new();
    assert!(registry.register(Box::new(MikrotikParser)).is_ok());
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
