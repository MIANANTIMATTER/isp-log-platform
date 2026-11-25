# ADR 0019: Kafka on one node: envelope, keys, retention and durability limits

- **Status:** Proposed (implemented in Phase 1 step 1.7)
- **Date:** 2026-11-22

## Context

ADR 0003 chose Kafka as the durable buffer and ADR 0014 put it on one server. Step 1.7 had to fix the
record format, stop one router from overloading a partition (D-32), keep `event_id` unique when a
topic is recreated (ADR 0008), bound disk use, and state exactly what an acknowledgement protects.

## Decision

**Envelope.** Each `raw.syslog` record is one `IngestEnvelope` (Protobuf, version 1) holding the receive
time, collector, sender address, device, tenant and the original bytes. Non-UTF-8 bytes survive
exactly. A Vector 0.61.0 test confirmed it can write this format (ADR 0020 later chose `isp-forward` as
the writer and added `ingest_id`). A record is size-checked before
decoding, and one that fails goes to quarantine as `INVALID_ENVELOPE`.

**The envelope's device and tenant are for routing only.** The ingest worker resolves identity again
from the current inventory, so a stale or forged value cannot assign a record to the wrong tenant.

**Partition key (D-32).** A normal device uses `device_id`, which keeps its records in order. A very
busy device sets `partitioning.key_buckets` in the inventory and uses `device_id/<bucket>`, with the
bucket chosen per line. Unknown senders use 12 buckets. All producers use `murmur2_random`. Identity
comes from the Kafka offset, so a device spread over partitions loses only cross-partition order. The
writer already sorts by event time. **Changed by ADR 0021:** the per-line bucket now comes from the line's
ingest id instead of a counter, so a retried line reaches the same partition as its first attempt. Ids are
random per line, so the spread is unchanged. Measured on the real sample with 12 partitions:

| Key | Busiest partition | Peak lines/s on one partition |
|---|---:|---:|
| `device_id` only | 82.95% | 8,624 |
| Busy router, 96 buckets per second | not chosen: a whole second lands on one partition | 8,877 or more |
| **Busy router, 96 buckets per line** | **13.34%** | **1,167** |

**Topic identity.** `stream = kafka:<topic>:<topic-id>/<partition>`. The topic ID is read from the
broker, so offsets that restart after a topic is recreated cannot collide with old events. The
catalog-epoch fallback in ADR 0008 is not needed.

**Retention.** Time limits are 24 hours for raw and normalized, 7 days for quarantine. `disk_budget_gib`
also caps every topic by size, so Kafka cannot fill the disk.

**Flush policy.** Topics use `flush.ms=1000`. The broker **must** also set:

```properties
log.flush.scheduler.interval.ms=200
log.flush.interval.ms=9223372036854775807
```

Without the first line, `flush.ms` does nothing. Without the second, every topic silently inherits the
scheduler interval. Measured with 400,000 synthetic records, median of three runs:

| Policy | Records/s | Fsynced shortly after writing |
|---|---:|---:|
| Operating system only | 340,084 | **0%** |
| 5,000 ms | 391,462 | 100% |
| **1,000 ms** | **321,113** | **100%** |
| 200 ms | 356,000 | 100% |

The speed differences are within run-to-run noise, so 1 second was chosen as a short loss window.

**Tools.** `rdkafka` 0.40.0 (librdkafka 2.16.0, static, no TLS or SASL) is the client. `kafka-protocol`
reads topic IDs, because the C client has no safe API for them. Kafka stays on loopback.

## What an acknowledgement protects

| Failure | Result |
|---|---|
| Broker process crash | **Tested:** no acknowledged record lost, none duplicated |
| Producer retry after a broker restart | No duplicates (idempotent producer) |
| Power loss or kernel crash | **Up to about 1.2 s of acknowledged records can be lost**, if the disk honours fsync. Not tested here |
| Disk failure | Everything in Kafka is lost. There is one copy |
| A consumer stays down past retention | The oldest unread records are deleted |

The rsyslog archive is the recovery source for all of the last three. Step 1.10 detects the gaps.

## Alternatives

- **`rskafka` (pure Rust).** Rejected: it has no idempotent producer.
- **JSON envelope.** Rejected: larger, and needs base64 to keep non-UTF-8 bytes.
- **fsync on every message.** Rejected: too slow at this volume.
- **Hash the line to choose a bucket.** Rejected: a repeated flow would all land on one partition.

## Consequences

- The flush results come from a laptop's virtual disk, which may treat fsync differently. **Re-measure
  on the production disks.**
- `disk_budget_gib` is a placeholder until the server's disks are known (D-18).
- Step 1.10 must alert before consumer lag approaches retention.
