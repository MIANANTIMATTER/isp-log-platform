# ISP Log Management and CGNAT Search Platform

A self-hosted platform that collects syslog and NAT events from ISP routers of different vendors
(MikroTik first; Cisco, Huawei and others later). It normalizes them into one versioned schema,
stores them compressed, and answers the core CGNAT question: **"which subscriber used public IP X,
port Y, protocol Z at time T?"** All core ingest and storage runs on ISP-owned infrastructure with
no public-cloud dependency.

Authoritative design: [docs/spec/ISP_Log_Platform_Spec_v1.0.md](docs/spec/ISP_Log_Platform_Spec_v1.0.md).
MikroTik log format: [docs/spec/MIKROTIK_LOG_FORMAT.md](docs/spec/MIKROTIK_LOG_FORMAT.md).

## Architecture

```
routers (MikroTik, BNG, Cisco, Huawei) --syslog--> rsyslog :514 --> existing log archive
                                                       | forwarded copy
                                                       v
                                         Vector 127.0.0.1:5514 --> Kafka raw.syslog
                                                                   |
                       Rust parser workers (1 adapter per vendor) <-+
                         |-- valid ------> Kafka normalized.events --> Rust segment writers
                         '-- invalid ----> Kafka quarantine.events  | Parquet + Zstd, checksum,
                                           (original bytes kept)    | atomic publish, sidecar index
                                                                    v
                         PostgreSQL catalog (metadata only) <-- searchable only after commit
                                                                    |
                         Go API + web UI <-- DataFusion/Arrow selective query
```

Production is **one Rocky Linux 9 server** (ADR 0014). The existing rsyslog keeps writing its files
and forwards a copy to the collector, which writes to a single-node Kafka buffer. Rust parser workers normalize valid records into a versioned Protobuf canonical event;
anything that fails goes to quarantine and nothing is silently dropped. Segment writers batch events
by event-time window into Parquet files compressed with Zstandard. Each file is published
atomically with a checksum and a rebuildable sidecar index, and registered in a PostgreSQL catalog
that never holds raw events. A Go API prunes candidates through the catalog and indexes, then reads
only the needed row groups. Details: [docs/architecture/overview.md](docs/architecture/overview.md).

## Phase status

| Phase | Scope | Status |
|-------|-------|--------|
| Step 0 | Dev environment + empty repository foundation | ✅ Done |
| Phase 0 | Requirements freeze: canonical schema v1, ADRs, fixtures, configs, capacity plan, threat model | 🟡 Delivered; remaining gaps tracked in the phase plan |
| Phase 1 | Durable ingestion, first parser (MikroTik), segment writer, catalog | 🟡 **Step 1.7 done; next is 1.8 (Vector and rsyslog forward)** |
| Phase 2 | CGNAT search, sidecar index, minimal API/UI, CSV export | ⬜ Not started |
| Phase 3 | Multi-vendor parsers and production hardening | ⬜ Not started |
| Phase 4 | Scale-out and product-grade capabilities | ⬜ Not started |

Plan and exit criteria: [docs/phase-plan.md](docs/phase-plan.md). Open decisions:
[docs/open-questions.md](docs/open-questions.md).

## Repository layout

| Path | Contents |
|------|----------|
| `proto/canonical/v1/event.proto` | Canonical event contract (Protobuf) |
| `crates/common/` | Generated Rust types, shared record validation, and tests over every golden fixture |
| `crates/isp-parse/` | Offline, read-only CLI that measures real log files |
| `crates/kafka-io/` | Kafka topics, the durable producer, and archive replay with the `isp-kafka` CLI |
| `crates/inventory/` | Validated device inventory, controlled reload and per-device metrics |
| `crates/catalog/` | PostgreSQL catalog: migrations, segment registration, reconciliation, and the `isp-catalog` CLI |
| `migrations/` | Versioned catalog schema |
| `deploy/dev/` | Development PostgreSQL and Kafka (Compose). Never used in production |
| `crates/segment-writer/` | Parquet + Zstd segments with crash-safe publication, and the `isp-segment` CLI |
| `crates/forward-receiver/` | `isp-forward`: loopback receiver for rsyslog's forward, acknowledges after Kafka (ADR 0020) |
| `crates/replay-tool/` | `isp-replay`: synthetic logs and paced sending for tests |
| `crates/ingest-worker/` | `isp-ingest-worker`: `raw.syslog` to canonical events or quarantine, one Kafka transaction per batch (ADR 0021) |
| `crates/segment-service/` | `isp-segment-writer`: catalogued segments, pipeline reconciliation and exact-byte archive checks (ADR 0021) |
| `crates/monitor/` | `isp-monitor`: the platform's own monitoring: collector and rule checks, then the alert lifecycle, history and email (ADR 0022) |
| `crates/parser-core/` | Parser trait, registry and shared syslog record pipeline |
| `crates/parser-mikrotik/` | Token-based MikroTik NAT parser, golden, property and edge-case tests, benchmark |
| `services/api-go/` | `isp-api` (Go): the API the browser reaches through nginx; its skeleton and `openapi.yaml` (ADR 0002, part 2.4a1) |
| `fuzz/` | Parser fuzz target (pinned nightly, separate workspace) |
| `configs/*.example.yaml`, `configs/schema/` | Example device inventory and platform config, with JSON Schemas |
| `tests/fixtures/` | Golden fixtures: raw inputs (`.log`) and expected outputs (`.expected.json`), `manifest.yaml` |
| `scripts/` | Helper tooling: config validation, fixture checks + PII guard, MikroTik anonymizer, corpus statistics |
| `docs/adr/` | Architecture Decision Records 0001-0016 |
| `docs/runbooks/` | Operator procedures, including measuring real logs |
| `docs/deployment/` | Single-server plan (current) and multi-server production plan (future) |
| `docs/schema/canonical-v1.md` | Human-readable schema: every field, rule and example |
| `docs/schema/segment-v1.md` | Parquet segment format and publication protocol |
| `docs/schema/catalog-v1.md` | PostgreSQL catalog tables, roles and search views |
| `docs/architecture/`, `docs/threat-model/` | Architecture overview, STRIDE threat model |
| `docs/capacity-plan.md`, `docs/open-questions.md`, `docs/phase-plan.md` | Planning |
| `docs/spec/` | Specification, phase prompts, MikroTik and vendor log formats, source admission policy (anonymized copies) |
| `docs/dev-setup.md` | Dev environment setup and pinned tool versions |

## Running checks

Prerequisites: see [docs/dev-setup.md](docs/dev-setup.md).

```bash
make venv    # once: helper Python venv with hash-pinned dependencies
make check   # CI gate: fmt, clippy, buf lint/format/breaking, cargo test,
             #          config schema validation, fixture checks + PII guard, cargo deny,
             #          and the Go checks for isp-api (make go-check)
make govulncheck   # known vulnerabilities in isp-api's Go code, modules and Go release (needs the network)
make bench   # parser lines per second on one core
make build-static  # every static isp-* binary for Rocky Linux 9
make test-pipeline # worker and writer end to end in throwaway containers (needs Docker)
make test-integration  # catalog and Kafka tests against dev services (needs Docker)
make help    # all targets
```

## Data handling

Never commit secrets, real customer data, real subscriber identifiers or real IP addresses.
Fixtures are anonymized outside the repository with `scripts/anonymize_mikrotik.py`; its key and
mapping files stay outside the repository. Allowed address ranges in committed files: RFC 1918,
`100.64.0.0/10`, RFC 5737 (`192.0.2.0/24`, `198.51.100.0/24`, `203.0.113.0/24`) and RFC 2544
`198.18.0.0/15`. `make check-fixtures` enforces this for IPv4 addresses.
