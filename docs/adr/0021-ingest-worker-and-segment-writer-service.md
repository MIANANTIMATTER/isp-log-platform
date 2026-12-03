# ADR 0021: Ingest worker, segment writer service and segment format v2

- **Status:** Proposed (implemented in Phase 1 step 1.9; not applied to production)
- **Date:** 2026-11-25
- **Changes:**
  - Segment format v1 becomes v2: a new row order and one new manifest field (ADR 0005, `docs/schema/segment-v1.md`).
  - Catalog schema becomes version 3, with the writer's checkpoints (ADR 0017).
  - A busy router's partition key bucket now comes from the ingest id (ADR 0019).
  - Reconciliation no longer registers a segment that a checkpoint never committed (ADR 0017).
  - The static worker and writer link mimalloc (D-29).

## Context

Step 1.9 turns `raw.syslog` into searchable segments. The rules:

- Nothing is lost or silently dropped. A record that cannot be used goes to quarantine with its original bytes.
- Delivery from the forward is at least once (ADR 0020). A few records reach Kafka twice, with the same
  ingest id. Identical lines have different ids and are separate events.
- Offsets are committed only after the output is durable. A file is searchable only after the catalog commit.
- Memory, batches and queues are bounded.
- The target is Parquet without `raw_message`, with the archive reference only. `raw_message` stays until
  D-20's four removal conditions pass (decision 12).

The obvious design breaks these rules in four places:

| Problem | Why it matters |
|---|---|
| A worker that produces output and then commits offsets separately | A crash between the two writes the output twice |
| A writer that holds rows in a five-minute window and commits offsets per file | A crash replays rows that are already in a published file. ADR 0017's idempotency key misses this when the replay splits the same offsets into different files |
| Segment format v1 sorts rows by time only | A CGNAT lookup asks for one public IP, port and protocol at a time. Time order spreads that key over the whole file |
| `isp-forward` chose a busy router's bucket from a counter | A retried line could land on a different partition from its first copy, so a per-partition memory of ids would miss it |

## Decision

### Ingest worker (`isp-ingest-worker`)

**1. One Kafka transaction per batch.** The worker writes its outputs to `normalized.events` or
`quarantine.events` and adds the consumer offsets to the same transaction (`send_offsets_to_transaction`).
A crash commits both or neither. The transactional id is `isp-worker-<worker.instance_id>`, so a restarted
worker fences its predecessor and aborts what that one left open. Consumers read with `read_committed`. After
any broker error the session is rebuilt and resumes at the committed offsets. A batch holds at most 20,000
records or 32 MiB, and waits at most 200 ms.

**2. Identity comes from the inventory.** The envelope's device and tenant are ignored (ADR 0010, ADR 0019).
The sender address and the current inventory snapshot decide. The worker then runs admission L3 to L5 and
the parser registry. An unusable envelope is quarantined as `INVALID_ENVELOPE`. The record keeps the original
line if the envelope still decodes, and the record's own bytes otherwise. A device without a parser gives
`NO_PARSER`.

**3. Repeated ingest ids are dropped, by id only.**

- The worker remembers accepted ids exactly, up to `worker.recent_ids` (2,000,000).
- At start and after a rebalance, it restores them from the raw records just before the committed offsets
  (`worker.seed_records_per_partition`, 200,000).
- An id counts as accepted only after its transaction commits.
- A record whose id was already accepted is dropped and counted (`isp_worker_repeated_ids_total`).
- Two identical lines have different ids, so both stay. A record without an id is never dropped.
- Content is never compared.

**4. A retry lands on the same partition.** `isp-forward` and `isp-kafka replay` now take a busy router's
key bucket from the ingest id instead of a counter. The rest of the ADR 0019 key rule is unchanged.

**5. One output partition per input partition.** Raw partition `p` writes to output partition
`p mod partitions`. Positions of each input stream then rise inside an output partition, which decision 9
relies on. Changing the partition count needs a migration plan.

### Segment format v2

**6. Rows are sorted by the CGNAT search key.** Inside each row group the order is `public_ip`,
`public_port`, `protocol`, `event_time_utc`, with empty values last and equal keys in arrival order.

- The Parquet footer records this in `sorting_columns`.
- Page-level statistics (the column and offset index) are written for every column.
- The catalog keeps each segment's public IP range (`segment_ip_ranges`).
- Rows are sorted inside a row group, not across a whole file.
- The sidecar index stays open (ADR 0012, D-10).

The columns are unchanged, so v1 files stay readable. The manifest gains `checkpointed`.
`SEGMENT_FORMAT_VERSION` is 2.

### Segment writer service (`isp-segment-writer`)

**7. Segments and offsets commit in one PostgreSQL transaction.** Every `writer_service.checkpoint_seconds`
(60), a checkpoint runs these steps in order:

1. Publish every open window: fsync, verify, SHA-256, atomic link and manifest, as before.
2. Confirm any writer quarantine records with Kafka.
3. In one transaction, register the segments, their IP and input ranges, and the shard's next offsets
   (`writer_checkpoints`) with the highest positions per input stream (`writer_stream_positions`).

The catalog holds the authoritative position. Kafka's group offset is updated afterwards, for lag monitoring
only. A file is searchable only after the transaction. A checkpoint also closes files, so a window can have
several files.

**8. Each shard owns fixed partitions.** Shard `s` reads partitions `p` where `p mod writer_shards = s`.
There is no rebalance, so open files never change hands. A PostgreSQL session lock allows one process per
shard. A second process waits.

**9. Overlapping replays are detected by position.** The writer keeps the highest committed ingest position
per output partition and input stream. A row at or below it is a replay of a committed row. It is skipped and
counted (`isp_writer_replay_overlap_rows_total`). This fixes the ADR 0017 limit and needs no content
comparison.

**10. Restart recovery moves work aside and never deletes it.** At start the writer moves these into
`.superseded/<run>/` by rename:

- segments it published but never committed;
- temp files left by a killed process.

Their rows are then replayed from the committed offsets. Reconciliation never registers a `checkpointed`
manifest and reports it as `uncommitted_checkpoint`. After a handled error the process still removes its own
unfinished temp file, as in step 1.4.

**11. Backpressure and bounds.**

- **Free space:** when it falls below `storage.min_free_space_percent`, the writer stops reading, and Kafka
  keeps the input.
- **Worker:** batch size, consumer prefetch (16 MiB per partition), producer queue and id memory are bounded.
- **Writer:** buffered rows (`writer_service.max_buffered_bytes`), open windows and published-but-uncommitted
  segments (128) are bounded.
- **Shutdown:** on SIGTERM the worker finishes and commits its batch, and the writer runs a final checkpoint.

### Evidence and accounting

**12. Archive reference (D-20).** Every complete line carries the reference defined in ADR 0020 decision 8:
`rsyslog-archive:v1:<YYYY/MM/DD/HH/MM.log>:sha256:<hash of the exact line>`.

- The minute file comes from the receive time in `worker.archive_timezone`.
- The live forward cannot know the line's number in the file. The reference therefore names the file and
  the exact bytes.
- `isp-segment-writer verify-raw` finds the line in that minute file or the one before or after it, and
  compares the bytes.

**`raw_message` is still written today.** Segment format v2 has both `raw_message` and `raw_archive_ref`, and
the writer fills both in every row. The target (D-20) is Parquet with `raw_archive_ref` only. `raw_message` is
removed, in a segment format v3 change, only when all four conditions pass:

1. Exact-byte retrieval proven: **done** in this step, 20,000 of 20,000 real rows.
2. Archive checksums, backup and retention (D-08): **open**.
3. Compression never slows rsyslog: **open**.
4. Ratios confirmed on a busy hour: **open**.

The owner decided on 2026-11-25 to keep writing it until D-08 is settled. Until then the production rsyslog
archive, which this platform does not yet back up or retain, would otherwise be the only copy of each line. The
reference keeps the text format from ADR 0020 (D-37).

**13. Reconciliation.** `isp-segment-writer reconcile` checks three things:

1. Each logical record has exactly one output. A logical record is one ingest id, or one raw record without
   an id.
2. Each parsed record is in exactly one searchable row.
3. Archive lines = parsed + quarantined + counted discards + lines still queued.

Every count must close with 0 unexplained. It reports counts only. It holds at most 20 million raw records.
Continuous production reconciliation is Step 1.10.

**14. The static worker and writer link mimalloc (D-29).** musl's default allocator gets **slower** as threads
are added. The benchmark ran the worker's real processing path on the real sample: envelope, identity,
admission, parser and encoding, without Kafka.

| Allocator | 1 thread | 4 threads | 8 threads |
|---|---:|---:|---:|
| musl default | 79,113 lines/s | 70,323 | 52,586 |
| **musl + mimalloc** | **98,991** | **378,691** | **614,821** |
| glibc, for reference | 149,823 | 573,356 | 719,322 |

These are medians of 3 runs on the development laptop (8 vCPU, shared). At the sample's 274 bytes per line,
2 GB/min needs about 122,000 lines/s. The default static build cannot reach that at any thread count.
mimalloc 0.1.52 (MIT) is linked into `isp-ingest-worker` and `isp-segment-writer` through their `mimalloc`
feature, which `make build-static` turns on. It replaces only Rust's allocator. librdkafka and other C code
still use musl's `malloc`, and the remaining gap to glibc is mostly musl's slower string functions. Other
binaries are unchanged. The pilot server must confirm the result (Step 1.12).

**15. A Kafka call that never returns ends the worker (added 2026-11-25, D-39).** After a broker restart,
librdkafka's `send_offsets_to_transaction` was seen to block forever, ignoring its timeout. A watchdog marks every
Kafka call with its own deadline plus 30 seconds. When one is overdue, the process logs the call and exits, and
systemd (`Restart=always`) starts it again. That is safe because of decision 1: the new process aborts the old
transaction and resumes at the committed offsets.

**16. The worker overlaps parsing with the transaction (added 2026-11-27, Step 1.10d).** A batch's transaction
(sends, offsets, commit) runs on a commit thread while the main thread reads and parses the next batch. The
rules that keep decision 1 and the id check exact:

- At most one transaction is open. The next one begins only after the previous one returned.
- A batch's ids join the accepted ids, and its counters move, only after its commit returned. The next batch
  is checked against them only after that. A failed commit ends the session, which resumes at the committed
  offsets with the id memory read back from Kafka, as before.
- With nothing new to read, the loop still applies a finished transaction at once.
- A revocation waits until the open transaction has committed or failed (`pre_rebalance`), so a partition never
  moves to another worker while its records are in an open transaction.
- Every wait of the main thread for the open transaction is limited to 360 seconds. The limit is above the
  commit's own retries (300 + 30 seconds). With the watchdog's 5-second check it stays below
  `max.poll.interval.ms` (600 seconds), so the group never removes a worker for waiting. A compile-time check
  keeps these numbers in order. If the limit is passed, the watchdog ends the process (decision 15).
- **A session's Kafka clients close under the watchdog (added 2026-11-29, Step 1.12c).** Dropping a consumer polls
  until it has left its group, with no limit of its own, so a hang there would leave the worker silent. The close
  now has a 60-second limit; past it the process ends and resumes from the committed offsets. The worker's
  `/metrics` shows each thread's current Kafka call and how long it has run (`isp_worker_call_seconds`).
- **Open question: a possible deadlock at revocation (owner's decision 29 Nov 2026: recorded, not changed).** The
  revocation wait runs inside `poll`, so the rebalance cannot finish while it waits. If the open transaction's
  `send_offsets_to_transaction` waited for that same rebalance, neither would move until the watchdog ended the
  process (a safe restart). **It has not been observed.** The revocation wait has its own watchdog name
  (`revocation_wait`) so that a stall shows which wait it was. In 38 local `kafka-restart` runs the watchdog ended
  the worker 6 times, each on `send_offsets_to_transaction` hanging by itself after the broker restart (the known
  librdkafka hang, D-39). Each time the worker resumed from the committed offsets and the run passed. In the 3
  hangs where the two waits could be told apart, the main thread was in the ordinary join, not the revocation wait.
  Kafka's KIP-447 would cover a moved partition without the wait; removing it is a change to this design and needs
  its own evidence.
- **The CI stall of 29 Nov 2026 is not explained.** There the worker made no progress for six minutes after the
  broker answered, without a watchdog exit. Locally Kafka's coordinators answered 2.7 to 3.7 seconds (group) and
  5.3 to 6.9 seconds (transaction) after the broker did, so slow coordinators do not explain it here. The test now
  waits for both coordinators and records the times and the worker's failure timeline, so a recurrence in CI shows
  where the time went.
- **What the CI log suggests (checked 2026-12-02).** The broker answered at 08:25:50 and the scenario reached its
  limit 374 seconds later, with 11 worker session failures; the four log lines kept were all
  `Meta data fetch error: OperationTimedOut`. rust-rdkafka reports a timeout of `committed_offsets` and of
  `fetch_watermarks` with that text, and `seed` calls both with a 30-second limit; with the 2-second backoff that
  is 32 seconds a session. So the worker was probably retrying and failing in `seed`, not hung in one call, which
  fits the watchdog staying quiet. **This is inferred:** the saved log has no time for each failure, does not say
  which call failed, and does not show why Kafka did not answer. The close limits above would not change it.
- **So that a recurrence can say more (added 2026-12-02):** a `seed` failure names its call (`seed:
  committed_offsets` or `seed: fetch_watermarks`), and every session failure line carries its UTC time.
- **Local runs of the committed change (2026-12-02):** `kafka-restart` passed 10 of 10; the watchdog ended the
  worker twice, both on `send_offsets_to_transaction`; the coordinators answered after 2.9 to 5.2 seconds (group)
  and 5.5 to 8.0 seconds (transaction); the longest `seed` seen was 5.9 seconds.
- **The stall explained in part (2 and 3 Dec 2026).** Reproduced on the laptop at CI's size with 2 CPUs per
  container (3 stalls in 22 runs). Every failure is `seed: committed_offsets`; librdkafka asks a `read_committed`
  consumer's committed offsets as stable ones and retries "unstable" until its timeout. At the stall the
  transaction coordinator holds nothing open, and the group's committed offsets sum to the records committed
  before the kill (4,471, the same in every stall because the scenario kills at a fixed point of a fixed input).
  **A new worker process does not recover:** the state is in Kafka. Aborting the hanging transactions with
  Kafka's tool let the same process recover, but 242 records then had two outputs in `normalized.events`: the
  transaction had most likely committed its output, and only its offsets were left unstable. The segment
  writer kept each record once in the segments. Kafka 4.3.2 runs with `transaction.version` 2 and `group.version`
  1. **The cause is investigated on the pilot (owner, 3 Dec 2026)**, not on the laptop.
  - **Detection:** `isp_worker_committed_offsets_failing_seconds` and the `OffsetsUnstable` alert (10 minutes).
  - **Remedy:** none automatic. The runbook keeps the abort as a last resort, with its consequence.
  - **Tests (owner, 3 Dec 2026):** `kafka-restart` kills Kafka while no transaction is open and stays strict.
    `kafka-crash` kills it mid-transaction and passes either by draining exactly, or by a detected stall in
    which every record before the committed offsets has an output, every record without one is still in
    `raw.syslog`, and no record has two outputs.
- **Still open:** `seed` (reading accepted ids back at start) keeps its 600-second limit, because a full topic can
  take minutes. Its reads fail after 30 seconds without data, but its temporary reader's close is inside that
  limit.
- The watchdog keeps its marks per thread, so the main thread's `poll` neither hides nor clears the commit
  thread's mark. A nested wait gives the outer call its full limit again when it returns.
- Memory: two batches can be held at once (each at most `max_batch_records` and `max_batch_bytes` of input,
  plus its encoded output).

Measured on the laptop: +19% to +30% (details in
[`2026-11-27-worker-pipeline.md`](../measurements/2026-11-27-worker-pipeline.md)). Not enough for 2 GB/min.

## Options considered

| Option | Result |
|---|---|
| At-least-once worker, with the writer dropping repeated event ids | Rejected: the writer would need unbounded memory or a catalog lookup per row |
| Writer commits Kafka offsets after each published file | Rejected: windows hold rows from many offsets for minutes, so a crash replays rows into new files |
| Deterministic file boundaries, so a replay rewrites identical files | Rejected: late data and inventory reloads make a replay produce different files |
| **Offsets stored in the catalog, in the same transaction as the segments** | **Chosen** |

## Test results

All of these ran on one development laptop. Details are in
[`2026-11-25-ingest-pipeline.md`](../measurements/2026-11-25-ingest-pipeline.md).

| Test | Result |
|---|---|
| Every quarantine reason through the worker's real path, both modes | 21 of 21 reasons, original bytes kept |
| Catalog checkpoint tests (commit, retried commit, refused commit, shard lock, reconciliation) | Passed |
| Quick profile, 13 scenarios with fictional data | 13 of 13 |
| Full-size suite, 13 scenarios with 200,000 fictional lines each | 13 of 13 |
| Real sample, 920,806 lines | 0 unexplained in both modes; 0 records or rows twice |
| Exact-byte retrieval (D-20) | 20,000 of 20,000 sampled real rows |
| Same archive replayed twice | 50,000 same-id copies, all dropped |

**Throughput is not yet enough.** On the laptop the worker committed about 50,000 lines/s and the writer, with
2 shards, 59,000 to 68,000 rows/s. 2 GB/min needs about 121,700 lines/s at the real sample's 274 bytes per
line. In the worker, 73% of the time is producing and committing the transaction, and only 27% is parsing.
The next change is to overlap the two, then measure on the pilot server (D-35). Neither 2 GB/min nor
4 GB/min is claimed.

## Known limits

| Limit | Effect | Where it is handled |
|---|---|---|
| Worker and writer throughput (above) | Below 2 GB/min on the laptop (8 vCPU), also with the pipelined worker (decision 16), lz4, 8 threads, two worker processes and 4 writer shards (Step 1.10d3): at most 94,538 lines/s and 101,494 rows/s measured | Measured on the pilot (Step 1.12, D-35). lz4 about doubles `normalized.events` on disk; two worker processes hit the next limit |
| The id memory is bounded (2,000,000) and not shared between worker processes | A copy further back than that, or one that reaches another worker after an inventory change, gets through | Reconciliation reports it as `with_multiple_outputs`. Run one worker process on the single server |
| The writer's watermark is not saved | After a restart, replayed rows can go to an on-time file instead of a late file | Rows are never lost. ADR 0011 still holds for the window |
| Nothing cleans `.superseded/` | It grows with every crash | Visible and counted. Cleanup needs an owner decision |
| Quarantine records live only in Kafka (168 h) | Resolved in Step 1.10c: durable quarantine store and replay | [ADR 0023](0023-durable-quarantine-store.md) |
| `reconcile` holds at most 20 million records and compares whole topics | Suits tests and short windows | Resolved for production ranges in Step 1.10e: `reconcile-range`, bounded per minute and independent of Kafka retention ([ADR 0024](0024-range-reconciliation.md)) |
| Rows are sorted inside a row group, not across a file, and each checkpoint closes files | More, smaller files per window | Compaction, later |
| The archive reference costs more than `raw_message` (8.9 against 6.6 bytes per row on the real sample) | Rows carry both today, about 15.5 of 22.0 bytes per row | Kept as is (D-37). `raw_message` goes in format v3, after D-08 and the other D-20 conditions |
| librdkafka still uses musl's `malloc` | The Kafka client gains nothing from mimalloc | Measured on the pilot |
| A partition count change breaks the one-to-one mapping in decision 5 | Overlap detection would see rows from a new order | Needs a migration plan |
| The systemd units have not run under systemd, and SELinux is unproven | Deployment risk | Pilot VM (Step 1.12) |

## Consequences

- Two new services. They keep no state of their own outside Kafka and the catalog.
- The catalog becomes the writer's offset store. A PostgreSQL outage stops new data becoming searchable but
  loses nothing: Kafka keeps the input.
- Kafka transactions add the commit cost measured above.
- Segment format v2 needs v2-aware readers. v1 files remain readable.

## Rollback

Stop the worker and the writers. The forward keeps writing to `raw.syslog`, and Kafka keeps 24 hours.
Published segments, the catalog and `.superseded/` stay as they are. Migration 3 only adds tables. Keep
v2-aware binaries to verify v2 files. Steps are in [the runbook](../runbooks/ingest-pipeline.md).

