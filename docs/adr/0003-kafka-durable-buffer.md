# ADR 0003: Kafka as the durable buffer

- **Status:** Proposed (settings to be validated by failure tests in Phase 1). Revised 2026-11-21
  for the single-host production decision (ADR 0014).
- **Date:** 2026-11-20

## Context

Collectors must never block on disk or database work, routers burst, and parsers/writers restart.
The spec (sections 3, 4.2, 11) requires a durable buffer between ingest and processing, with no
silent loss, replay, and offsets committed only after durable output. The owner chose **one
production server** (ADR 0014), so Kafka runs as a single KRaft node. The three-broker layout stays
as the scale-out path.

## Decision

Apache Kafka is the durable buffer. Settings (defaults in `configs/platform.example.yaml`, enforced
by `configs/schema/platform.schema.json` and `scripts/validate_configs.py`):

| Setting | Single host (current) | Multi-node (future) | Why |
|---|---|---|---|
| Brokers | 1, KRaft, loopback only | 3, separate failure domains | ADR 0014 |
| `replication.factor` | 1 | 3 | One copy on one host |
| `min.insync.replicas` | 1 | 2 | Cannot exceed the replica count |
| Security | plaintext on loopback only | TLS + client certificates | Traffic never leaves the host |
| Producer `acks` | `all` | `all` | Ack only after the in-sync replicas have the record |
| Producer `enable.idempotence` | `true`, in-flight <= 5 | same | No duplicates or reordering on retry |
| `unclean.leader.election.enable` | `false` | `false` | Never elect an out-of-sync replica |
| Consumer `enable.auto.commit` | `false` | `false` | The application commits offsets... |
| Commit policy | after durable write | same | ...only after output is durably accounted for |
| Consumer `isolation.level` | `read_committed` | same | Ignore aborted transactional writes |
| Compression | producer `zstd` | same | Reduce broker disk |
| Topics | `raw.syslog`, `normalized.events`, `quarantine.events` | same | Raw kept for replay; quarantine is first-class |
| Retention | 24 h (to be sized for the real disk) | to be sized | Absorb outages and allow replay |

**What an ack means on one node:** `acks=all` with one replica means the broker accepted the record
into its log, **not** that it was fsynced. A power loss or kernel crash can lose recently
acknowledged records. Forcing fsync per message is too slow at this volume, so the mitigation is
RAID with a protected write cache, a bounded flush policy tuned in step 1.7, and **reconciliation and
backfill from the rsyslog archive**. Step 1.7 records the measured limits.

**Partition key:** `device_id` (the trusted, inventory-resolved identity). It preserves per-device
order and spreads load across many devices. If one device becomes a hot partition, the key becomes
`device_id + "/" + (receive_second mod N)` for that device only; this is recorded per device in
inventory, not hard-coded. Partition count starts at 12 and is tuned by benchmark.

**Acknowledgement:** the collector reports a record as accepted only after the broker
acknowledgement succeeds. Rejected/failed produces are counted, never silently dropped.

**Message size:** one syslog record per Kafka message (bounded by `ingest.max_message_bytes`); never
multi-GB batches in one message.

## Alternatives

- **No broker; collectors write directly to segment writers.** Rejected: no replay, collector
  blocks on downstream back-pressure, no decoupling.
- **Redpanda (Kafka API compatible).** Compatible with this design; can be evaluated later behind
  the same client settings. Not the baseline because the spec names Kafka.
- **NATS JetStream / RabbitMQ streams.** Viable, but the spec baseline is Kafka, and the ecosystem
  (Vector sink, tooling, exactly-once semantics) favours Kafka.
- **Disk spool at the collector only.** Useful as a last-resort local buffer, but not a replacement
  for replicated storage.

## Consequences

- Kafka disk must be sized for `ingest rate x retention x replication factor` (see
  `docs/capacity-plan.md`; at 33.33 MB/s, 24 h, RF 1 that is about 2.9 TB before producer
  compression).
- Replay safety comes from idempotent producers + idempotent segment publication keyed by Kafka
  coordinates (ADR 0008), not by deduplicating payloads. On one node this does **not** protect
  against losing the broker's disk; that gap is recovered from the rsyslog archive.
- UDP senders remain lossy before the collector; Kafka cannot fix that (spec 11.1).
- Failure tests in Phase 1 must prove the documented single-node fault model (broker restart,
  consumer crash before commit, disk full).
