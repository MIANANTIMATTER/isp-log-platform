# Architecture overview

Source: spec sections 3, 4, 6, 7 and 11. Decisions: `docs/adr/`. Status: Phase 0 (design only;
nothing below is deployed yet).

## Data flow

```
 ROUTERS (MikroTik first; Cisco, Huawei later)          one parser adapter per vendor/format
   | syslog: TCP/TLS preferred, UDP only where required (RouterOS: see D-03)
   v
 COLLECTOR (Vector evaluated; rsyslog/syslog-ng alternatives)
   | - allowlist: only inventory source addresses / certificates
   | - attaches trusted context: source_address, collector_id, receive_time_utc
   | - never blocks on disk/DB; bounded buffer; counts received/accepted/rejected
   v
 KAFKA  raw.syslog.v1   (acks=all, RF 3, min.insync 2, idempotent producer; ADR 0003)
   |                        \__ raw records retained for replay (and raw archive)
   v
 RUST PARSER WORKERS
   | resolve device from (source, reported name) -> tenant, vendor, parser   (ADR 0010)
   | syslog envelope -> timestamp policy (ADR 0009) -> vendor adapter -> validation
   |-----------------------------------------------> QuarantineRecord -> quarantine.v1
   v                                                 (original bytes + reason, never dropped)
 KAFKA  canonical.v1    (CanonicalEvent, Protobuf; ADR 0004)
   v
 RUST SEGMENT WRITERS
   | event-time window (1/5/15 min) + size rotation (ADR 0007), late segments (ADR 0011)
   | Parquet + Zstd -> fsync -> validate -> SHA-256 -> atomic rename (ADR 0005)
   |--> sidecar index (ADR 0012)
   |--> PostgreSQL catalog commit (metadata only; ADR 0006)   => searchable
   v
 QUERY ENGINE (Rust, DataFusion/Arrow): catalog pruning -> index -> selective row-group reads
   v
 GO API (auth, tenant isolation, validation, limits, audit, bounded CSV export) -> WEB UI

 OPERATIONS: Prometheus metrics (Phase 1) | Grafana dashboards + alerts (Phase 2)
             OpenTelemetry traces | structured JSON logs | systemd + Ansible
```

## Components

| Component | Responsibility | Scales by | State |
|---|---|---|---|
| Collector | Receive syslog, allowlist, attach trusted context, produce to Kafka | more collectors behind per-device routing | stateless (bounded buffer) |
| Kafka | Durable decoupling, burst absorption, replay | brokers / partitions | replicated log |
| Parser workers | Device resolution, envelope + timestamp, vendor adapters, validation, quarantine | consumer-group members | stateless (offsets in Kafka) |
| Segment writers | Windowing, sorting, Parquet/Zstd, checksums, publication, index | writer shards | in-progress files, catalog |
| Catalog (PostgreSQL) | Segments, devices, parsers, users, audit, exports, retention jobs | vertical + replicas | authoritative metadata |
| Query engine | Pruned, selective reads; exact filters | instances | stateless |
| Go API / UI | AuthN/Z, tenant enforcement, search, export lifecycle, audit | instances | sessions, export jobs |

Data plane, storage, query/control plane and UI scale independently (spec 1.2).

## Tenancy (ADR 0010)

- The tenant comes **only** from the transport source (address or certificate) in device inventory.
  All devices behind one source address belong to one tenant.
- The device comes from `(source address, reported router name)`; a mismatch is quarantined, not
  guessed.
- Every event, segment path, catalog row, export and audit record carries `tenant_id`; the API
  resolves the tenant from the authenticated user, never from request parameters alone.

## Failure model (spec 11.3)

| Failure | Required behaviour | Mechanism |
|---|---|---|
| Collector restart/loss | Reconnect; gaps visible | TCP senders retry; per-device counters; UDP loss acknowledged as residual risk |
| Kafka broker loss | No acknowledged data lost | RF 3, min ISR 2, acks=all, no unclean election |
| Parser crash | Replay, no silent offset advance | Offsets committed only after output is durable |
| Writer crash mid-file | Partial file never searchable | In-progress dir, rename after validation, catalog commit last, restart reconciliation |
| Disk full | Back-pressure + alert, no RAM growth | `min_free_space_percent`, bounded queues |
| PostgreSQL down | Nothing becomes searchable without a catalog commit | Writers hold finalized files and retry |
| Network interruption | Back-off, bounded queues, visible lag | Consumer lag metrics; replay |
| Corrupt segment/index | Detect, quarantine, rebuild index | SHA-256 in catalog; index rebuildable from Parquet |
| Restore | Catalog + config + segments restored, checksums verified | Separate segment and metadata backups (spec 11.4) |

**Reconciliation:** counters at every stage (received, accepted, rejected, parsed, quarantined,
committed, indexed, searchable, exported) with device and Kafka partition/offset context must add
up. Identity is per delivery (ADR 0008), so counts can be reconciled exactly.

## Phase 1 input (D-12)

Phase 1 is built and tested on **log files** in the rsyslog archive format, replayed through the
same parser path (`file:<path>@<byte offset>` ingest refs, ADR 0008). The live collector is
connected and tested only after the rest of the system is complete.

## What exists today (Phase 0)

Contracts and evidence only: `proto/canonical/v1/event.proto`, `crates/common` (generated types,
fixture tests), example configs and their JSON Schemas, golden fixtures, ADRs, the capacity plan,
open questions and the threat model. No services are implemented.
