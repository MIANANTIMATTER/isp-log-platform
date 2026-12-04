# Architecture overview

Source: spec sections 3, 4, 6, 7 and 11. Decisions: `docs/adr/`. Status: Phase 0 (design only;
nothing below is deployed yet).

## Data flow (single Rocky Linux 9 server, ADR 0014)

```
 ROUTERS (MikroTik first; BNG, Cisco, Huawei later)     one parser adapter per vendor/format
   | text syslog to :514 (allowlisted router addresses; transport per router: D-03)
   v
 RSYSLOG (existing) ---------------------------> <log-archive>/YYYY/MM/DD/HH/MM.log
   | forwarded copy, own bounded disk-assisted       current evidence store; never blocked
   | queue; carries fromhost-ip + receive time
   v
 isp-forward on 127.0.0.1:5514 (restricted to the rsyslog account; ADR 0020)
   | builds the trusted envelope with a unique ingest id; acknowledges only after Kafka has the batch
   v
 KAFKA raw.syslog   (single KRaft node, loopback, acks=all, idempotent producer; ADR 0003)
   v
 RUST INGEST WORKERS (isp-ingest-worker; ADR 0021)
   | output + consumer offsets in ONE Kafka transaction; a repeated ingest id is dropped, by id only
   | resolve device from (fromhost-ip, reported router name) -> tenant, vendor, parser (ADR 0010)
   | syslog envelope -> timestamp policy (ADR 0009) -> vendor adapter -> validation
   |-----------------------------------------------> QuarantineRecord -> quarantine.events
   v                                                 (original bytes + reason, never dropped)
 KAFKA normalized.events   (CanonicalEvent, Protobuf; ADR 0004)
   v
 RUST SEGMENT WRITERS (isp-segment-writer@shard; ADR 0021)
   | event-time window (1/5/15 min) + size rotation (ADR 0007), late segments (ADR 0011)
   | rows sorted by (public IP, public port, protocol, time); Parquet + Zstd -> fsync -> validate
   |   -> SHA-256 -> atomic rename (ADR 0005)
   |--> sidecar index (ADR 0012, open)
   |--> PostgreSQL: segments + offsets in ONE transaction (metadata only; ADR 0006)   => searchable
   v
 QUERY ENGINE (Rust, DataFusion/Arrow): catalog pruning -> index -> selective row-group reads
   v
 GO API (auth, tenant isolation, validation, limits, audit, bounded CSV export) -> WEB UI

 RECOVERY: forward drops or lost Kafka data are detected by reconciliation against the archive
           and backfilled from it (steps 1.8, 1.10)
 OPERATIONS: isp-monitor email alerts (Phase 1) | Web UI alerts and operations pages, our own UI (Phase 2)
             OpenTelemetry traces | structured JSON logs | systemd + Ansible
```

The multi-server layout in `docs/deployment/production-plan.md` is the future scale-out path.

## Components

| Component | Responsibility | Scales by | State |
|---|---|---|---|
| rsyslog (existing) | Receive syslog on :514, write the archive, forward a copy | not scaled by this platform | archive files, bounded forward queue |
| Collector (`isp-forward`, ADR 0020) | Receive the local forward, build the envelope, produce to Kafka, acknowledge after Kafka | more collectors in the multi-node path | stateless; rsyslog's bounded queue holds unacknowledged lines |
| Kafka | Durable decoupling, burst absorption, replay | partitions now; brokers in the multi-node path | single-copy log (ADR 0014) |
| Ingest workers (`isp-ingest-worker`, ADR 0021) | Device resolution, envelope + timestamp, vendor adapters, admission, quarantine, repeated-id drop | consumer-group members | offsets committed in the output transaction; bounded id memory |
| Segment writers (`isp-segment-writer`, ADR 0021) | Windowing, sorting, Parquet/Zstd, checksums, publication, index | writer shards with fixed partitions | in-progress files; segments and offsets in the catalog |
| Catalog (PostgreSQL) | Segments, devices, parsers, users, audit, exports, retention jobs | vertical + replicas | authoritative metadata |
| Query engine | Pruned, selective reads; exact filters | instances | stateless |
| Go API / UI | AuthN/Z, tenant enforcement, search, export lifecycle, audit | instances | sessions, export jobs |

Data plane, storage, query/control plane and UI remain separate services (spec 1.2). On one host they share hardware, so systemd limits protect rsyslog and ingestion.

## Tenancy (ADR 0010)

- The tenant comes **only** from the transport source in device inventory. On the live path that is
  rsyslog's `fromhost-ip`, never the receiver's `127.0.0.1` peer. All devices behind one source address
  belong to one tenant. Unknown senders are quarantined as `UNKNOWN_DEVICE`.
- The device comes from `(source address, reported router name)`; a mismatch is quarantined, not
  guessed.
- Every event, segment path, catalog row, export and audit record carries `tenant_id`; the API
  resolves the tenant from the authenticated user, never from request parameters alone.

## Source admission (owner requirement)

A line becomes searchable only if every layer passes: **L1** firewall and **L2** rsyslog allowlists,
then **L3** identity, **L4** assigned-parser format and **L5** content checks. The key L5 check is
that the NAT IP belongs to that router's configured pools. L1/L2 failures are blocked and counted;
L3-L5 failures are quarantined with a reason and never deleted. See
[`SOURCE_ADMISSION_POLICY.md`](../spec/SOURCE_ADMISSION_POLICY.md) and ADR 0010.

## Failure model (spec 11.3)

| Failure | Required behaviour | Mechanism |
|---|---|---|
| Collector restart/loss | rsyslog keeps writing files; gaps visible | Forward queue, per-device counters, reconciliation and backfill from the archive |
| Forward queue full | File writing continues; the forward drops | Drops counted and alerted, then backfilled from the archive |
| Kafka restart/loss | Clean restart loses nothing; power or disk loss can lose acknowledged records | One copy (accepted risk, ADR 0014), RAID, flush policy, reconciliation and backfill from the archive |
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
same parser path (`file:<path>@<byte offset>` ingest refs, ADR 0008). The rsyslog forward is written
and tested locally in step 1.8, but applied to the real server only after the pilot passes, and
then in shadow mode.

## What exists today (Phase 0)

Contracts and evidence only: `proto/canonical/v1/event.proto`, `crates/common` (generated types,
fixture tests), example configs and their JSON Schemas, golden fixtures, ADRs, the capacity plan,
open questions and the threat model. No services are implemented.
