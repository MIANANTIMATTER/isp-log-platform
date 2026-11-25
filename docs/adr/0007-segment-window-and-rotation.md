# ADR 0007: Segment window (configurable 1/5/15 min) and size-based rotation

- **Status:** Proposed (5-minute window and 256-512 MiB target are benchmark starting points)
- **Date:** 2026-11-20

## Context

The SRS specifies 15-minute event-time segments; the current discussion considers 1 or 5 minutes
(spec 6.2). At 2 GB/min, a 5-minute window is about 10 GB of raw input, so a window cannot be one
file. Too many small files hurt the catalog and query planning; very large files hurt write
latency, recovery time and selective reads.

## Decision

- The logical **window** is configurable: `segments.window_minutes` in `{1, 5, 15}`
  (schema-enforced). Default for benchmarking: **5 minutes**. Windows are aligned to event time
  (`event_time_utc`), not receive time.
- Within a window, each writer shard rotates files by **size**: target
  `segments.target_file_size_mib` (start at 384 MiB compressed, inside the 256-512 MiB tuning
  range), hard cap `segments.max_file_size_mib` (512 MiB).
- A window closes when its allowed lateness has passed (ADR 0011); a file is finalized when it hits
  the size target, when its window closes, or on shutdown (graceful flush). **Added by ADR 0021:** the
  segment writer service also finalizes every open file at each checkpoint
  (`writer_service.checkpoint_seconds`), so a window can have several files.
- Writer shards (`segments.writer_shards`) scale file creation; each shard writes its own sequence
  numbers, so no coordination is needed for file names.

## Alternatives

- **Fixed 15-minute windows (SRS).** Fewer windows, but larger late-data exposure and longer
  recovery; kept as an allowed value.
- **1-minute windows.** Tighter time pruning, but about 5x more files and catalog rows; allowed
  value, benchmark.
- **Pure size-based rotation without windows.** Rejected: time pruning in the catalog relies on
  bounded, aligned time ranges.

## Consequences

- Benchmarks (D-09) must report file-size distribution, files/day, catalog rows/day, write latency
  and query latency for 1/5/15 minutes.
- Files per day at scenario A, 5-minute windows, about 10:1 compression: about 288 windows x
  (about 1 GB / 384 MiB = 3 files) = roughly 860 files/day per tenant before sharding effects.
