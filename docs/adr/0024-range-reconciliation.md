# ADR 0024: Range reconciliation from durable stores

- **Status:** Accepted for Phase 1 (Steps 1.10e1 to 1.10e3; not applied to production)
- **Date:** 2026-11-28
- **Decided by:** the owner's requirement for Step 1.10e and the split approved on 2026-11-28
- **Changes:** catalog migration 10 (segment receive-time bounds), a new `reconcile-range` command (1.10e2)

## Context

Step 1.10e asks for a command that, **for a time range**, shows
`archive lines = parsed + quarantined + counted discards + still queued` with 0 unexplained, and asks to lift
or document the 20 million record cap.

Today's `isp-segment-writer reconcile` (ADR 0021 decision 13) reads all of `raw.syslog` and keeps one entry per
raw record, which is where the 20 million cap comes from. It needs the raw topic, so it stops working for a
range once Kafka retention has removed it. It suits tests and short windows, not production ranges.

Everything a range check needs outlives Kafka:

| Term | Durable source | How it names the archive line |
|---|---|---|
| Archive lines | rsyslog's minute files, `<log-archive>/YYYY/MM/DD/HH/MM.log` | The file and the line itself |
| Parsed | Published Parquet segments | Each row's `raw_archive_ref`: the minute file and the SHA-256 of the line (ADR 0020 decision 8) |
| Quarantined | The quarantine store (ADR 0023) | Each record's `raw_archive_ref` |
| Replayed | Replay claims (migration 9) | The claimed original |

One piece is missing. The catalog records segments by **event time** only. In monitor mode an accepted event
can carry any event time, so event time cannot say which segments hold the rows **received** in a range.

## Decision

1. **Segments carry their receive-time bounds (1.10e1, migration 10).**
   - `isp_catalog.segments` gains `receive_time_min_ns` and `receive_time_max_ns`, both set or both NULL, with
     a partial index on published segments.
   - Registration reads them from the Parquet footer: the exact Int64 statistics of `receive_time_utc` in
     every row group, the same way the address ranges are read. If any row group lacks exact statistics, the
     bounds stay NULL. The manifest format and the segment format are unchanged.
   - **NULL means "always read".** Segments registered before migration 10 keep NULL, so a missing bound
     never hides a row. It only costs reading time.
   - `catalog_writer` keeps its UPDATE limited to the status columns, so recorded bounds cannot be changed.
   - `quarantined_records` gains an index on `receive_time`, for the same selection in the store.

2. **A range is a set of archive minute files (1.10e2).** `--from` and `--to` are minute boundaries in the
   archive's timezone (`worker.archive_timezone`), so a range maps exactly to minute files.

3. **Each archive line is matched to one output by its reference, by count and never by content.** An output is
   a segment row, or a stored quarantine record that has not been replayed. A line matches an output whose
   reference names the same line hash in the same minute file, or in the minute before or after. That
   tolerance is the same one retrieval already uses, because rsyslog chooses the file when it writes. Identical
   lines have identical hashes, so they are matched by count: n copies in the files need n outputs.

4. **The terms of the equation, per range.**
   - **Parsed:** segment rows matched to the range's lines.
   - **Quarantined:** stored quarantine records matched to the range's lines, minus replayed originals. The
     replay's own output, a row or a new quarantine record, carries the same reference and is matched instead.
   - **Counted discards:** rsyslog's forward discards in the range, from its statistics file.
   - **Still queued:** lines the pipeline holds but has not yet made durable: the forward's queue, raw records
     after the worker's committed offsets, and events after the writers' checkpoints.
   - **Unexplained:** archive lines with no output that the discards and the queue do not cover, plus outputs
     whose reference names a range file but matches no line there or next to it. Only 0 passes.

5. **Memory is bounded per minute, not per range (lifts the 20 million cap for ranges).** The command walks the
   range one minute at a time. It holds the hashes of one minute file and its two neighbours, and the outputs
   whose receive time falls in that window. The limit per minute is documented in the runbook and checked at
   run time, and it is far above the 4 GB/min rate (about 14.6 million lines per minute). The whole-topic
   `reconcile` keeps its 20 million cap and is documented as a tool for tests and short windows.

6. **Counts only.** The report never prints a line, an address or a name. File names are archive minute paths
   relative to the archive root.

## Notes from 1.10e2 (2026-11-28)

- **Discards per range work.** Every impstats line begins with rsyslog's local time, for example
  `Sat Nov 28 13:13:02 2026: {...}`, every 10 seconds (checked in the test stack). The range's discards are the
  rise of the cumulative counter from the last sample at or before the range's start to the first sample at or
  after its end. The discards in the two samples that straddle the edges are shown as `discards_at_edges`. A
  counter that falls (an rsyslog restart) keeps the total before it.
- **Still queued** reads Kafka from each consumer's committed position to the end: `raw.syslog` from the
  worker's group, `normalized.events` from the writers' checkpoints, `quarantine.events` from the store's
  checkpoints, both in `isp_catalog.writer_checkpoints`. These records count by the minute of their receive time.
  While the pipeline lags this may include retried copies that the worker will drop.
- **rsyslog's forward queue** is one number per sample, not per minute, so it explains missing lines only in a
  range that reaches the minute of the latest sample.
- **Lines above the Kafka message limit and truncated records** carry no hash of the whole line (the worker
  gives a truncated record a stream reference). They are matched by count within the same minute tolerance.
- **Replay claims not yet marked sent** are counted as quarantined and reported, because their replay may or
  may not be in Kafka yet.
- A range across a change of the archive timezone's offset is refused, so that minutes map to files one to one.

## Test results (Step 1.10e3, development laptop, fictional data)

The e2e scenario `range` sends lines in three batches a minute apart, with unknown senders among them, so the
range has segment rows and stored quarantine records over three archive minute files.

| Check | Result |
|---|---|
| Whole range (49,998 lines, 3 files) | Reconciled: every line matched once, 0 missing, 0 extra |
| Partial range (the middle minute, 16,666 lines) | Reconciled, discards counted as 0 |
| A line moved into the next minute's file | Still reconciled: matched in the neighbour file |
| One added line with no output, one line removed | Found: 1 missing, 1 extra, 1 unexplained, exit code 4 |
| After Kafka retention deleted every record of `raw.syslog`, `normalized.events` and `quarantine.events` | Reconciled with the same counts, from the archive, the segments and the store alone |
| Replay scenario, over its whole range | Reconciled, with the 350 replayed originals replaced by their replays' outputs |

- When rsyslog's statistics file has no sample at or before the range's start (rsyslog started, or the file
  was rotated, inside the range), the discards are reported as unknown. With nothing missing the range still
  reconciles. With lines missing it does not, rather than assuming 0 discards.
- The full-size suite is deferred to Step 1.12e by the owner's rule (working rule 3); Step 1.10 ended with the
  quick profile.

## Options considered

| Option | Result |
|---|---|
| Keep reading Kafka for each range | Rejected: a range older than retention cannot be checked |
| Select segments by event time, widened by the late window | Rejected: monitor mode accepts any event time, so rows could be missed |
| Add receive-time bounds to the manifest | Rejected for now: a manifest format change, when the footer already holds exact bounds |
| Count lines per minute file without hashes | Rejected: a line written one minute off would show as one missing and one extra |
| **Footer bounds in the catalog, hash matching with a one-minute tolerance, one minute at a time** | **Chosen** |

## Consequences

- One new migration that only adds nullable columns and indexes. Older segments stay valid and are read in full.
- A range check reads every segment whose receive time overlaps the range, plus one minute on each side, so
  its cost grows with the data in the range, not with Kafka retention.
- Discards depend on rsyslog's statistics file covering the range. A range outside it is reported as
  "discards unknown", never as 0.

## Rollback

Migration 10 only adds columns and indexes. Older binaries ignore them. Drop the new command by deploying the
previous binary. Nothing is deleted.
