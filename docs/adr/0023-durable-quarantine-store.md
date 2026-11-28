# ADR 0023: Durable quarantine store and replay

- **Status:** Proposed (Phase 1 Step 1.10c; not applied to production)
- **Date:** 2026-11-26
- **Decided by:** the owner's requirements for Step 1.10c, 2026-11-26
- **Changes:** `QuarantineRecord` (new field), catalog migration 8, a new file kind under `storage.quarantine_root`

## Context

The ingest worker writes every record it cannot accept to `quarantine.events`, with the original bytes and
the reason (ADR 0021). Kafka keeps that topic for 168 hours (`kafka.quarantine_retention_hours`). After that
the records are gone. A record quarantined as `NO_PARSER` can then never be searched, even after its parser
exists. Reconciliation also reads the whole topic, so its quarantine count shrinks once retention expires.

The owner's requirements, 2026-11-26:
- keep quarantined records beyond Kafka retention, under `/data/quarantine` with catalog rows, and never
  delete them automatically;
- replay the replayable reasons through the worker's normal path, exactly once, bounded, resumable and
  counted;
- give admins a listing and a sample export, and never show quarantine to normal users;
- let reconciliation count the store;
- test retention expiry, exactly-once replay, a crash mid-replay, and disk-full.

The catalog holds metadata only (ADR 0006), and a test enforces it.

## Decision

1. **Files hold the records, and the catalog holds their metadata.**
   - Quarantine files are Parquet under `storage.quarantine_root`. They hold every field of the record, the
     original bytes included.
   - The catalog gets one row per file, `isp_catalog.quarantine_files`, and one row per record,
     `isp_catalog.quarantined_records`. A record row holds the quarantine id, ingest id, reason, tenant,
     device, receive time, archive reference, length, truncation flag, and file and row number.
   - No payload and no `reason_detail` go in the catalog, because the detail can quote field values. The
     metadata-only test stays as it is.
2. **A record is stored once.** `quarantine_id` (`<stream>@<position>`) is unique in the catalog. A copy read
   again after a crash is detected, counted and not stored twice.
3. **The ingest id is added to `QuarantineRecord`** as field 55, `ingest_id`, set by the worker from the
   envelope. Adding a field breaks no reader. It joins a quarantined line to its forward receipt (ADR 0020).
4. **File format.**
   - **Columns:** one per record field, plus the Kafka topic, partition and offset.
   - **Sorting:** rows are in arrival order.
   - **Footer:** the format version, `QUARANTINE_FORMAT_VERSION = 1`, and the row count.
   - **Writing:** each file is written to `.inprogress/`, synced, renamed into
     `<root>/YYYY/MM/DD/`, and the directory is synced.
   - **Checksum:** the catalog keeps the file's SHA-256 and size.
   - **Permissions:** files are mode 0600 and directories 0700, for the writer's user.
5. **Never deleted automatically.**
   - No code removes a quarantine file or row.
   - No role is granted `DELETE` on the quarantine tables.
   - Removal needs an owner decision and the database owner.
6. **Access.**
   - `catalog_writer` may insert, and read what it needs to check a registration.
   - `catalog_admin` and `catalog_auditor` may read.
   - `catalog_reader`, which normal users' search uses, gets nothing. That is the Phase 2 rule.
7. **Replayable reasons** (Step 1.10c4) are the ones a configuration or parser change can fix: `NO_PARSER`,
   `UNKNOWN_DEVICE`, `DEVICE_DISABLED`, `DEVICE_IDENTITY_MISMATCH`, `UNSUPPORTED_FORMAT`,
   `AMBIGUOUS_TIMESTAMP`, `NAT_POOL_MISMATCH` and `CLOCK_SKEW`. Damaged input would only be quarantined
   again, so it is not replayable: empty, too large, invalid UTF-8, missing header, truncated, malformed,
   invalid IP, port or timestamp, missing NAT translation, field too long, invalid envelope, invalid field.
8. **Replay needs a marker** (Step 1.10c4, recorded here so the store is built for it). The worker remembers
   every committed ingest id, so a line sent again with the same id would be dropped as a repeat. A replayed
   line therefore carries a replay generation in its envelope. The worker then treats
   `(ingest id, generation)` as the identity. The design is completed in an addendum before 1.10c4 is built.

## Plan

| Part | Scope |
|---|---|
| 1.10c1 | This ADR, `QuarantineRecord.ingest_id`, migration 8, the file format, registration in the catalog. Unit and integration tests |
| 1.10c2 | The store service: `quarantine.events` into files, catalog rows and offsets in one PostgreSQL transaction; crash and disk-full; end to end with a Kafka retention expiry |
| 1.10c3 | Admin listing by reason and device, sample export, reconciliation counting the store |
| 1.10c4 | Replay: the envelope marker, exactly once, bounded, resumable, counted; end to end with a crash mid-replay |

## Notes from Step 1.10c2

- **The store** is `isp-segment-writer quarantine-store`, with one instance and the unit
  `isp-quarantine-store.service`. It runs as the writer's user and holds a catalog lock, so two stores cannot
  run at once.
- **Checkpoint:** every `checkpoint_seconds` it leaves out records already stored, writes one file, then
  registers the file, its records and the offsets in one transaction.
- **After a crash,** its unregistered files are moved to `.superseded/<run>/` and their records are read again.
  Nothing is deleted.
- **Unreadable bytes are kept:** a record in `quarantine.events` that is not a quarantine record is stored with
  its bytes under the reason `UNSPECIFIED`, and counted.
- **Disk:** below `storage.min_free_space_percent` the store stops reading. Kafka keeps the records for its
  retention.
- **Offsets:** they reset to an error, never to the newest record. An offset Kafka has already expired stops the
  store and is reported.
- **Monitoring:** `isp-monitor` polls it (port 9630), with its lag and a `quarantine_store_down` warning. It
  does not inhibit device alerts, because search does not depend on it.

## Notes from Step 1.10c3

- **Admin listing:** `isp-catalog quarantine-list`, counts only.
- **Sample export:** `isp-catalog quarantine-export`, at most 1,000 records. It writes a new file of mode 0600
  with the exact bytes in base64, and verifies each file first.
- **Admin login required:** both commands refuse to run without an admin login. The grants still decide what
  the login may read.
- **Reconciliation** reads the store's rows of the current topics as well as `quarantine.events`. Its
  quarantined count is the union. A stored record whose Kafka copy expired still counts, and still meets its raw
  record if Kafka has that.
- **New reconcile fields:** `quarantine_stored`, `quarantine_only_in_store` and `quarantine_not_stored`.
- **Tested:** the archive equation stays at 0 unexplained after the topic's records are deleted.

## Addendum: replay (Step 1.10c4)

**Problem.** The worker remembers every committed ingest id, parsed or quarantined, and drops a repeat. A
quarantined line sent again with the same id would be dropped. Reconciliation also keys raw records by ingest
id, so it would see two outputs for one line.

1. **A replay generation in the envelope.** `IngestEnvelope.replay_generation` (field 10) is 0 for an original
   receipt and *n* for the *n*-th replay of a line. `IngestEnvelope.replay_of` (field 11) names the stored
   quarantine record it replays. Adding fields breaks no reader.
2. **The receipt key is the identity:**
   - **Original lines:** the key is the ingest id, as before.
   - **Replays:** the key is the first 128 bits of SHA-256 over the ingest id and the generation.
   - **Who uses it:** the worker's repeat check, the worker's seeding from Kafka, and reconciliation. A replay is
     never taken for its original, and two copies of the same replay are one record.
3. **Replay goes through the normal path.** `isp-segment-writer quarantine-replay` writes the stored original
   bytes to `raw.syslog` with the original receive time, source and ingest id. The worker re-resolves identity,
   runs admission and parses, exactly as for a live line. Each replayed line ends in exactly one output: a
   Parquet row if it now parses, or a new quarantine record with its current reason.
4. **Claims make it exactly once and resumable** (migration 9, `isp_catalog.quarantine_replays`).
   - A run first claims a bounded batch of originals, with a generation per original, and commits.
   - It then writes them to Kafka, waits until Kafka has acknowledged them, and marks them sent.
   - **After a crash** between writing and marking, the next run sends the unsent claims again with the same
     generation. That gives the same receipt key, so the worker keeps one copy.
   - **Originals stay:** an original is never deleted, only marked replayed.
5. **Only the replayable reasons** of decision 7. An original with a truncated payload or without an ingest id
   is skipped and counted. A truncated line needs its full bytes from the archive (D-08).
6. **Bounded and counted:**
   - `--limit` per run, at most 100,000, in batches of 1,000.
   - Each run prints a summary of claimed, sent again, sent and skipped records.
7. **Reconciliation and the audit:**
   - Replay raw records are counted as `replays` in the audit, not as retries or extra lines.
   - In reconciliation they are counted as `replayed`, and an original whose replay is in Kafka no longer counts
     as quarantined. `archive lines = parsed + quarantined − replayed + discards + queued` keeps 0 unexplained.

## Note from Step 1.11a1 (2026-11-28): reason names with digits, migration 11

- **Found by** the e2e scenario `hostile-input`: binary lines from a known router are quarantined as
  `INVALID_UTF8`. Migration 8 limited `quarantined_records.reason` to `^[A-Z][A-Z_]{1,62}$`, without digits.
  The store's transaction failed on the first such record and it retried the same batch forever. Every
  quarantine record after it waited in Kafka. Nothing was lost while the topic kept them, but after the
  168-hour retention it would have been.
- **Fix:** migration 11 changes the check to `^[A-Z][A-Z0-9_]{1,62}$`. It only widens a check: no data
  changes, and no row that passed before fails now.
- **Tests:** a unit test checks that every `QuarantineReason` name fits the catalog's pattern, so a future
  reason cannot stop the store again. A catalog integration test stores one record of every reason.
- **Still true:** a record the catalog refuses for any other reason holds the store at that batch. It never
  skips a record. It is visible: `isp_quarantine_store_session_failures_total` rises and the store's consumer
  lag grows, which the monitor's lag check alerts on. The store leaves `/ready` after each failed session but
  starts the next one at once, so `quarantine_store_down` (300 seconds not ready) may not fire; an alert on
  repeated session failures is a candidate for later.

## Options considered

| Option | Result |
|---|---|
| Keep quarantine only in Kafka, with longer retention | Rejected: still expires, costs broker disk, and gives no listing |
| Original bytes in catalog rows | Rejected: the catalog is metadata only (ADR 0006) |
| One catalog row per file only, records only in files | Rejected: exactly-once replay and the admin listing need per-record state |
| **Parquet files plus per-record metadata rows** | **Chosen** |

## Consequences

- One catalog row per quarantined record, about 150 bytes with indexes. A device with no parser sends all its
  lines to quarantine, so volume is measured in 1.10c2 and watched with a disk alert (ADR 0022).
- Quarantine files hold real log lines, so they get the same care as the archive: no copies in the repository
  or in reports.
- **Truncated records.** A record longer than `quarantine_payload_limit_bytes` keeps only its first bytes. Its
  `raw_archive_ref` points to its Kafka position, which also expires. Replaying it needs the full line from
  the archive, so replay skips and counts such records until D-08 is settled.

## Rollback

Stop the store service. Kafka keeps `quarantine.events` for 168 hours as before. Migration 8 only adds tables
and a proto field. Stored files and rows stay.
