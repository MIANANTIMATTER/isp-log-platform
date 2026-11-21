# ADR 0008: Event identity and idempotency

- **Status:** Proposed. Revised 2026-11-21: Kafka identity includes the topic incarnation.
- **Date:** 2026-11-20

## Context

Byte-identical log lines are often distinct real events (the same flow logged at the same second,
several packets; see `tests/fixtures/mikrotik/identical-duplicates`). Deduplicating by payload hash
would silently delete evidence (spec 5.3, 11.2, 17.1). At the same time, retries, consumer
rebalances and replays must not create duplicates.

## Decision

- Identity comes from **where a record was delivered**, never from what it contains:
  `event_id = "<ingest_ref.stream>@<ingest_ref.position>"`, where
  - Kafka: `stream = "kafka:<topic>:<topic-incarnation>/<partition>"`, `position = <offset>`.
    Offsets restart at 0 if a topic is recreated (a realistic recovery step on one node), so the
    incarnation keeps old and new ids distinct. It is the Kafka topic ID; if the Rust client cannot
    read it (checked in step 1.7), it is an epoch registered in the catalog;
  - file archive import: `stream = "file:<archive path>"`, `position = <byte offset of line>`;
  - fixtures: `stream = "fixture:<path>"`, `position = <byte offset>`.
- `QuarantineRecord.quarantine_id` uses the same format. One input record produces exactly one
  output record (event or quarantine).
- Replaying the same Kafka coordinates yields the same `event_id`; segment publication is idempotent
  per `(tenant, window, writer, input offset range)`, recorded in the catalog. A retried publish of
  an already-committed range is a no-op.
- **Never deduplicate by payload or payload hash.** Two identical lines have different offsets and
  therefore different ids.
- "message repeated N times" collapsed by the collector is one record with `repeat_count = N`; it is
  never expanded into N fabricated rows (they would have no real offsets).

## Alternatives

- **Payload hash (+ timestamp).** Rejected: collapses legitimate repeats.
- **Random UUID per record.** Rejected: replay produces new ids, so duplicates are undetectable.
- **Collector-assigned sequence number.** Viable for a single collector, but needs persistent
  per-collector state; Kafka coordinates already provide a durable, unique position.

## Consequences

- If the ingest path changes (e.g. collector re-produces records into a new topic), ids change;
  the raw topic coordinates should therefore be carried forward as `ingest_ref` through all stages.
- Exports and searches never merge records with equal content.
