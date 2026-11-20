# ADR 0003: Kafka as the durable buffer

- **Status:** Proposed (settings to be validated by failure tests in Phase 1)
- **Date:** 2026-11-20

## Context

Collectors must never block on disk or database work, routers burst, and parsers/writers restart.
The spec (sections 3, 4.2, 11) requires a durable buffer between ingest and processing, with no
silent loss, replay, and offsets committed only after durable output. Production starts with a
3-broker cluster; development may use one broker (not HA).

## Decision

Apache Kafka is the durable buffer. Settings (defaults in `configs/platform.example.yaml`, enforced
by `configs/schema/platform.schema.json`):

| Setting | Value | Why |
|---|---|---|
| Brokers (production) | 3, separate failure domains | Survive one broker loss |
| `replication.factor` | 3 | Two copies survive one loss |
| `min.insync.replicas` | 2 | An ack means at least two durable copies |
| Producer `acks` | `all` | Ack only after the ISR has the record |
| Producer `enable.idempotence` | `true`, `max.in.flight.requests.per.connection` <= 5 | No duplicates or reordering on producer retry |
| `unclean.leader.election.enable` | `false` | Never elect an out-of-sync replica (silent loss) |
| Consumer `enable.auto.commit` | `false` | Offsets are committed by the application... |
| Commit policy | after durable write | ...only after the output segment (or quarantine record) is durably accounted for |
| Consumer `isolation.level` | `read_committed` | Ignore aborted transactional writes |
| Compression | producer `zstd` | Reduce broker disk and network |
| Topics | `raw.syslog.v1`, `canonical.v1`, `quarantine.v1` | Raw kept for replay; quarantine is a first-class stream |
| Retention | 72 h (to be sized, see capacity plan) | Absorb outages and allow replay |

**Partition key:** `device_id` (the trusted, inventory-resolved identity). It preserves per-device
order and spreads load across many devices. If one device becomes a hot partition, the key becomes
`device_id + "/" + (receive_second mod N)` for that device only; this is recorded per device in
inventory, not hard-coded. Partition count starts at 12 and is tuned by benchmark.

**Acknowledgement:** the collector reports a record as accepted only after the broker
acknowledgement (`acks=all`) succeeds. Rejected/failed produces are counted, never silently dropped.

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
  `docs/capacity-plan.md`; at 33.33 MB/s, 72 h, RF 3 that is about 26 TB before producer
  compression).
- Exactly-once from collector to segment is achieved by idempotent producers + idempotent segment
  publication keyed by Kafka coordinates (ADR 0008), not by deduplicating payloads.
- UDP senders remain lossy before the collector; Kafka cannot fix that (spec 11.1).
- Failure tests in Phase 1 must prove the documented fault model (broker loss, ISR shrink,
  consumer crash before commit).
