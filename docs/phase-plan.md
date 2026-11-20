# Phase plan

Source: spec section 15. Work proceeds one approved phase at a time; every phase ends with a
buildable milestone, tests, documentation, a demo and an acceptance review. Moving to the next phase
needs explicit owner approval.

## Phase 0: requirements freeze and repository foundation (current)

| Deliverable | Exit criterion (spec 15) | Evidence |
|---|---|---|
| Sample corpus | Each supported format has representative fixtures | `tests/fixtures/` (30 fixtures, 49 lines), `tests/fixtures/manifest.yaml` (`missing:` lists gaps) |
| Canonical schema v1 | Fields, types, nullability, time and compatibility reviewed | `proto/canonical/v1/event.proto`, `docs/schema/canonical-v1.md`; **owner review pending** |
| Repo skeleton + CI | Reproducible build, test and lint | `make check`, `.github/workflows/ci.yml` |
| Capacity plan | Method to measure average, peak, EPS and storage documented | `docs/capacity-plan.md`; numbers pending D-02 |

## Phase 1: basic durable ingestion and the first parser (MikroTik)

Goal (spec 15): device inventory and trusted mapping, TCP collector, Kafka buffer, MikroTik adapter,
quarantine, bounded segment writer with atomic publication, PostgreSQL metadata, reconciliation
counters and metrics.

Input for Phase 1 (D-12): **log files** in the rsyslog archive format, including the anonymized
~500 MB corpus. The live collector is connected and tested only after the rest of the system works
(step 1.11).

Proposed breakdown into small, reviewable PRs. Each PR keeps `make check` green and adds its own
tests.

| Step | PR scope | Acceptance test |
|---|---|---|
| 1.1 | `crates/config`: load and validate `devices` / `platform` YAML in Rust (same rules as the JSON Schemas + cross-checks); device resolver for both input modes: `(source address, router name)` for live input, `(archive -> tenant, router name)` for file input (ADR 0010) | All `configs/*.example.yaml` load; the 17 self-test mutations are rejected in Rust too; resolver tests incl. unknown router name -> mismatch |
| 1.2 | `crates/syslog-envelope`: RFC 3164 (file and `<PRI>` wire form) + RFC 5424 header parsing; timestamp policy (ADR 0009) | Header and timestamp fields of every fixture match the golden JSON; year-rollover, ambiguous and invalid timestamp fixtures; property test: never panics on arbitrary bytes |
| 1.3 | `crates/parser-mikrotik`: token parser (no backtracking regex) -> `CanonicalEvent` / `QuarantineRecord`; parser-core trait for future vendors | **All golden fixtures reproduced exactly** (JSON equality); the full anonymized corpus parses with every line accounted for (event or quarantine) and no panic; `cargo fuzz` 10 minutes clean |
| 1.4 | File-archive reader: rsyslog minute files (`YYYY/MM/DD/HH/MM.log`), byte offsets (`file:` ingest refs), size/UTF-8 limits, bounded memory; quarantine writer | Reader reproduces fixture `ingest_ref` offsets; oversized/empty/invalid-UTF-8 fixtures; constant memory on the 500 MB corpus; restart resumes from the last committed offset |
| 1.5 | Dev Kafka (single broker, dev only; D-17) + producer/consumer library with ADR 0003 settings; schema identity on messages (D-16) | Produce/consume with `acks=all` and idempotence; consumer crash before commit -> replay yields identical `event_id`s, no gaps or duplicates |
| 1.6 | Parser worker service: file reader -> `raw.syslog.v1` -> parser -> `canonical.v1` / `quarantine.v1`; offsets committed after produce acks; metrics | End-to-end over Kafka: fixture corpus in -> golden events and quarantine out; counters reconcile (read = parsed + quarantined); kill/restart loses nothing |
| 1.7 | PostgreSQL catalog: migrations for tenants, devices, parser_versions, segments, segment_ip_ranges, audit identities; least-privilege roles | Migrations apply up and down on an empty DB; role tests; no event tables exist |
| 1.8 | Segment writer: event-time windows (1/5/15), size rotation, Parquet + Zstd, in-progress -> fsync -> validate -> SHA-256 -> rename -> catalog commit; late segments (ADR 0011) | Files readable, row counts and time bounds match the catalog; crash injected at each publication step -> never searchable and reconciled on restart; late fixture lands in a late segment |
| 1.9 | Metrics and health endpoints; reconciliation report across stages | Prometheus endpoint exposes read, parse, queue, write, disk and error metrics; the report shows zero unexplained difference |
| 1.10 | Phase 1 acceptance run on the dev host: replay the anonymized 500 MB corpus from files end to end; measure throughput and compression on stated hardware; documentation and rollback notes | Spec 15 Phase 1 acceptance table: parser, no silent loss, durability, segments, recovery, metrics, all with evidence |
| 1.11 | **Live input, after the system is complete (D-12):** collector (Vector config or minimal Rust TCP/UDP receiver, decided via ADR), allowlist, trusted context, counters | Unknown source rejected and counted; received = accepted + rejected; live traffic from a test router produces the same events as the same lines replayed from a file |

## Phase 2: CGNAT search, index and minimal API/UI

Catalog pruning; sidecar index prototype and benchmark (ADR 0012); DataFusion selective query; Go
API with auth, tenant authorization, validation, limits, audit and export lifecycle; minimal UI
(ADR 0013); tests for exact lookup, time tolerance, IPv4/IPv6, TCP/UDP, repeats and late arrivals.

Exit criteria (spec 15): accuracy (fixture searches return only the expected records), selective
reads measured, unauthenticated and cross-tenant access denied with audit written, CSV export
correct and bounded, numeric SLA agreed (D-06) and demonstrated on stated hardware.

## Phase 3: multi-vendor and production hardening

Cisco, Huawei and other adapters one at a time, each with real anonymized fixtures and a
compatibility matrix; retention automation; dashboards, alerts and runbooks; RBAC and access
reviews; credential and certificate rotation; automated backup/restore drills; a seven-day soak
with 100+ devices and end-to-end reconciliation (AT-11).

## Phase 4: scale-out and product-grade capabilities

Independent scaling of collectors, Kafka, parsers, writers and search; multi-site resilience; tenant
isolation hardening; SSO/MFA; rolling upgrades and DR; object-storage tiers after validation;
benchmark toward the long-term SRS target on documented hardware (not an initial guarantee).
