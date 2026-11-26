# Measurement: `isp-monitor` samples and summaries (Steps 1.10b3b1 and 1.10b3b2)

**Laptop numbers, not server numbers.** WSL2 on a laptop, PostgreSQL in a throwaway container, fictional data.
They size the table. They do not predict server throughput.

## What was measured

The pipeline end to end clean run (`scripts/e2e_pipeline.py`, quick profile, 50,000 lines). The monitor polled
every 2 s, which the test sets instead of 15 s. Every service answered: the forward, the worker and 2 writer
shards. The inventory has 5 test devices.

| Value | Measured |
|---|---|
| Series sampled per poll | 133 |
| Polls written | 17 |
| Sample rows | 2,242 |
| `isp_monitor.samples` with its two indexes | 294,912 bytes |
| Bytes per row | 131.5 |
| `isp_monitor.series` | 106,496 bytes |
| Samples skipped | 0 |
| Expired samples removed (one row backdated 49 hours) | 1 |

**Bytes per row is an upper bound.** The table is tiny, so whole 8 KB pages dominate it. A row holds about
44 bytes in the table: a 24-byte header, a 4-byte series id, an 8-byte time, an 8-byte value, plus a 4-byte
item pointer. Each of the two indexes adds about 16 to 24 bytes. A large table therefore needs about 90 to
130 bytes per row.

## What 48 hours would hold

At the production poll of 15 s, 48 hours is 11,520 polls.

| Series per poll | Rows in 48 h | At 90 to 130 bytes per row |
|---|---|---|
| 133 (this test) | 1.5 million | 0.14 to 0.2 GB |
| 2,000 (estimate: about 200 devices at 8 series each, plus the services) | 23 million | 2.1 to 3.0 GB |
| 5,000 (the default `max_sample_series` cap) | 57.6 million | 5.2 to 7.5 GB |

**Delete load equals insert load** in steady state: about 133 rows/s at 2,000 series. That is far below the
20,000 rows each poll may remove.

## Open points

- **The real series count is unknown** until the pilot (Step 1.12) runs with the real inventory. Measure it
  there, with `isp_monitor_history_series_known` and the table size.
- **If the size is too large** for the catalog disk, lower `max_sample_series`. Alternatively, sample less
  often than every poll. That option is not built yet, and it is a tuning decision for the owner.

## One-minute summaries (Step 1.10b3b2)

Measured in the same clean run: one closed minute.

| Value | Measured |
|---|---|
| Summary rows | 133: one minute of 133 series |
| Most samples in one minute | 6 (2 s test poll) |
| `isp_monitor.minute_summaries` with its two indexes | 73,728 bytes |
| Expired summaries removed (one row backdated 31 days) | 1 |

**The measured 554 bytes per row means nothing yet.** One minute of rows fills only a few pages. A row holds
about 68 bytes in the table: a 24-byte header, a 4-byte series id, an 8-byte minute, three 8-byte values, a
4-byte count, plus a 4-byte item pointer. The primary key and the minute index add about 50 bytes. A large
table therefore needs about 110 to 130 bytes per row.

30 days is 43,200 minutes:

| Series per minute | Rows in 30 days | At 110 to 130 bytes per row |
|---|---|---|
| 133 (this test) | 5.7 million | 0.6 to 0.75 GB |
| 2,000 (the default `max_summary_series` cap) | 86 million | 9.5 to 11 GB |

**At the default caps, summaries need more space than samples:** about 10 GB against 5 to 7.5 GB. If the
catalog disk is small, the owner can lower `max_summary_series`, or keep summaries for fewer days. Both are
settings. Measure the real series count on the pilot first (Step 1.12).
