# Ingest pipeline measurements (2026-11-25)

**Scope:** `isp-ingest-worker`, `isp-segment-writer` (2 shards), rsyslog 8.2604, `isp-forward`, Kafka 4.3.2 and
PostgreSQL 18.7, in throwaway containers on one development laptop (Docker Desktop on WSL2, 8 vCPU, 7.5 GiB).
Every component shared those 8 vCPU. Synthetic runs used fictional data. The real sample stayed in memory-only
containers, which were destroyed afterwards, and only counts were recorded.

**How far to trust it:** these numbers compare designs and find bottlenecks on one machine. **They are not
server numbers. Neither 2 GB/min nor 4 GB/min is claimed.** The decisions are in
[ADR 0021](../adr/0021-ingest-worker-and-segment-writer-service.md).

## 1. Correctness

| Run | Result |
|---|---|
| Quick profile: 13 scenarios, 50,000 fictional lines each | **13 of 13 passed** |
| Full-size suite: 13 scenarios, 200,000 fictional lines each | **13 of 13 passed** (section 6) |
| Real sample, monitor mode | 920,806 archive lines = 920,504 parsed + 302 quarantined + 0 counted discards, **0 unexplained** |
| Real sample, enforce mode (30-day late window, see section 3) | 920,806 = 919,898 parsed + 908 quarantined, **0 unexplained** |
| Exact-byte retrieval from the archive (D-20) | **20,000 of 20,000** sampled real rows matched, all in the minute file the reference names |
| Records written twice, rows stored twice | 0 in every run |

## 2. Failure tests (quick profile)

Each test must also prove that its failure really happened. Otherwise it fails.

| Scenario | Proof that the failure happened | Outcome |
|---|---|---|
| Worker killed mid-batch, 3 times | 13,862 records committed before the kills. The last process did exactly the remaining 36,138 | 0 unexplained, 0 copies |
| Writer killed mid-file | 2 Parquet files open at the kill, 2 moved to `.superseded/` | 0 unexplained, 0 copies |
| `isp-forward` killed | It restored 14,202 ids at restart. No same-id copy reached Kafka in this run | 0 unexplained, exactly 1 output per id |
| Worker rebalance (second worker joins, first is killed) | Second worker: 3,074 records before the kill, 29,646 after | 0 unexplained, 0 copies |
| Kafka restart | Worker replayed 1 session, writers resumed 11 | 0 unexplained, 0 copies |
| PostgreSQL down | No commit while it was down. Writers resumed 14 sessions and moved 2 uncommitted segments aside | 0 unexplained, 0 copies |
| Disk full, below the free-space guard | Writers paused for 24 s, no commit while full | 0 unexplained |
| Disk full during a write | 2 real out-of-space errors, 0 rows committed while full | 0 unexplained |
| Same archive replayed twice | 50,000 same-id copies in `raw.syslog`, all dropped by the worker | Exactly 1 output per id |
| Same file sent twice | 100,000 lines, each identical to another, all kept | 0 dropped |
| Consumer-group reset re-emits every event | 50,000 replayed rows skipped by position | Segment rows unchanged |
| Clean stop (SIGTERM) | Worker and both writers stopped in 1.4 s | Nothing changed afterwards |
| Every quarantine reason (unit tests, 21 reasons) | Through the worker's real path, in both admission modes | Original bytes kept |

## 3. Real sample: quarantine by reason

| Reason | Monitor mode | Enforce mode |
|---|---:|---:|
| `UNKNOWN_DEVICE` | 302 | 302 |
| `NAT_POOL_MISMATCH` | 0 (kept and flagged, never used for a CGNAT answer) | 606 |
| All 19 other reasons | 0 | 0 |

The replay happens days after the router wrote these lines, so every line would look late. The enforce run
widened `ingest.late_window_seconds` to 30 days to remove only that artefact. The 606 NAT pool mismatches are
lines whose public IP is outside the pools in the derived inventory. The real pools are still owed by the
network team (D-30).

## 4. Throughput

The real sample averages **274 bytes per line**. At that size **2 GB/min needs about 121,700 lines/s** and
**4 GB/min about 243,300**.

| Stage | Data | Measured | Same rate in MB/min at 274 B/line |
|---|---|---:|---:|
| Worker processing path, offline, mimalloc, 4 threads | Real sample | 378,691 lines/s (median of 3) | 6,222 |
| Worker processing path, offline, mimalloc, 8 threads | Real sample | 614,821 lines/s (median of 3) | 10,102 |
| **Worker with Kafka transactions**, Kafka preloaded | 1,000,000 fictional lines | **49,933 and 50,683 lines/s** (2 runs) | **about 820 to 830** |
| **Writer, 2 shards**, Kafka preloaded | 1,000,000 fictional rows | **68,275 and 58,660 rows/s** (2 runs) | **about 960 to 1,120** |
| Whole pipeline, real sample, running together | 920,806 real lines | All searchable within 34.0 to 38.0 s of the first line being sent | An upper bound, because it includes a fixed 10 s quiet wait |

**On this laptop the worker reaches about 41% of 2 GB/min, and the writer, with 2 shards, about 50%.**

Where the worker's time goes, in the second 1,000,000-line run (51 transactions):

| Part | Seconds | Share |
|---|---:|---:|
| Parsing (4 threads) | 4.8 | 27% |
| Producing the outputs and committing the transaction | 12.7 | 73% |

Parsing is not the limit. Each batch is parsed and then committed, one after the other. Overlapping the two
is the next change to measure, on the pilot server (D-35). The writer spent 0.9 s of its run in its 9
checkpoints. The rest is decoding, validating and buffering rows on one thread per shard. Production config
has 4 shards. That was not measured here.

## 5. Allocator (D-29) and storage per row

The worker's real processing path ran on the real sample, without Kafka. Medians of 3 runs:

| Allocator | 1 thread | 4 threads | 8 threads |
|---|---:|---:|---:|
| musl default | 79,113 lines/s | 70,323 | 52,586 |
| **musl + mimalloc (now linked)** | **98,991** | **378,691** | **614,821** |
| glibc, for reference | 149,823 | 573,356 | 719,322 |

Parquet bytes per row (format v2, Zstd level 3), from the manifests:

| Data | All columns | `raw_message` | `raw_archive_ref` |
|---|---:|---:|---:|
| Fictional, unique lines (50,000) | 98.9 | 29.6 | 33.1 |
| Fictional, 1,000,000 lines | 103.1 | not split | not split |
| Real sample (920,504 rows) | 22.0 to 22.2 | 6.6 to 6.7 | 8.9 |

Only 177,871 of the real sample's 920,806 lines are distinct, so **80.7% are byte-identical to an earlier
line**. That is why it compresses so well. **In both data sets the archive reference costs more than the line
it is meant to replace** (D-37).

## 6. Full-size suite

Run once at the end of the step, in the background, with 200,000 fictional lines per scenario and a 20-minute
limit for each one. It took 14.4 minutes.

| Scenario | Proof that the failure happened | Seconds | Result |
|---|---|---:|---|
| Clean run, then a clean stop | 199,979 parsed, 21 unknown senders quarantined, stopped in 1.5 s | 45 | Passed |
| Same file sent twice | 400,000 lines kept | 49 | Passed |
| Same archive replayed twice | 200,000 same-id copies dropped | 22 | Passed |
| Consumer-group reset | 200,000 replayed rows skipped, segment rows unchanged | 48 | Passed |
| Worker killed mid-batch, 3 times | 58,120 committed before the kills, the last process did exactly the remaining 141,880 | 124 | Passed |
| Writer killed mid-file | 2 open files at the kill, 2 moved aside | 55 | Passed |
| `isp-forward` killed | 59,144 ids restored, 234 retries suppressed by the receiver, 0 same-id copies in Kafka | 83 | Passed |
| Worker rebalance | Second worker: 5,327 records before the kill, 114,734 after | 99 | Passed |
| Kafka restart | 1 worker session replayed, 20 writer sessions resumed | 100 | Passed |
| PostgreSQL down | No commit while down, 12 writer sessions resumed, 2 uncommitted segments moved aside | 58 | Passed |
| Disk full, below the guard | Paused 24 s, no commit while full | 56 | Passed |
| Disk full during a write | 1 real out-of-space error, after 29,222 rows had fitted into the space left | 55 | Passed |
| Throughput | 200,000 records. The window is a few seconds, so use section 4 for rates | 60 | Passed |

Every scenario ended with 0 unexplained, 0 records written twice and 0 rows stored twice. Each scenario that
sent through the archive had 2,000 of 2,000 sampled rows retrieved exactly.

## Raw results

`2026-11-25-ingest-pipeline-raw/` holds the machine output of the fictional runs. Results from the real
sample, and the allocator runs on it, are kept outside the repository.
