# 2026-11-27: pipelined worker, before and after (Step 1.10d)

**Laptop numbers, not server numbers.** One development laptop, 8 vCPU, shared by every container of the test:
one Kafka broker on tmpfs, rsyslog, `isp-forward`, PostgreSQL, the worker and the writers. Counts only; no
content of the real sample appears here.

## Setup

| Item | Value |
|---|---|
| Binaries | Static musl build with mimalloc (`make build-static`) |
| Worker | 1 process, `worker.threads: 4`, `max_batch_records: 20000`, `max_batch_bytes: 32 MiB` |
| Writer | 2 shards (`writer_shards: 2` in the test; production default is 4) |
| Kafka | 1 broker, 12 partitions, `acks: all`, idempotent transactional producer, `linger_ms: 20` |
| Method | Kafka is loaded first, then the worker is started and timed alone, then the writers alone, then the run is reconciled against the archive (`scripts/e2e_pipeline.py`, throughput method) |
| Generator | 1,000,000 fictional lines |
| Real sample | 920,806 lines, read-only, sent only into memory-only containers |
| Required | about 121,700 lines/s for 2 GB/min, about 243,000 for 4 GB/min, at 274 bytes per line |

Each row is one run. Every run reconciled with 0 unexplained, 0 extra lines and 0 records with more than one
output.

## Worker lines per second

| Input | Producer compression | Before (serial) | After (pipelined) | Change |
|---|---|---:|---:|---:|
| Generator | zstd (current setting) | 49,983 | 59,621 | +19% |
| Generator | lz4 | 63,281 | 77,308 | +22% |
| Generator | none | 56,951 | 72,762 | +28% |
| Real sample | zstd (current setting) | 55,301 | 71,870 | +30% |
| Real sample | lz4 | 61,780 | 76,217 | +23% |
| Real sample | none | 60,799 | 77,678 | +28% |

**Neither 2 GB/min nor 4 GB/min is reached.** The best measured rate is 77,678 lines/s, 64% of 121,700.

## Where the worker's time goes (seconds, summed over the run)

| Input, compression | Parse, before | Transaction, before | Parse, after | Transaction, after | Of which sends | Main thread waited |
|---|---:|---:|---:|---:|---:|---:|
| Generator, zstd | 4.9 | 12.3 | 4.6 | 14.8 | 5.0 | 5.0 |
| Generator, lz4 | 4.5 | 8.4 | 3.9 | 11.1 | 5.1 | 1.9 |
| Generator, none | 5.1 | 9.1 | 5.1 | 11.7 | 5.3 | 1.9 |
| Real, zstd | 4.8 | 9.5 | 4.0 | 10.7 | 4.3 | 2.0 |
| Real, lz4 | 4.3 | 8.1 | 3.6 | 9.8 | 4.3 | 1.7 |
| Real, none | 4.4 | 8.1 | 4.1 | 10.6 | 4.7 | 1.8 |

- "Transaction" is begin, every send, the offsets and the commit, on the commit thread. "Of which sends" is the
  part spent handing records to the producer. "Main thread waited" is the part of the transaction that reading
  and parsing the next batch did not hide.
- With the overlap, the main thread waits little. Each transaction is now slower than before, because parsing,
  the producer's threads and the broker share the same 8 vCPUs.
- The worker writes about 875 bytes per event on the generator and 945 on the real sample (the canonical
  event with `raw_message` and `raw_archive_ref`, D-20), so about 3.4 times the input bytes go to one broker.

## Writer rows per second (2 shards)

| Input | zstd | lz4 | none |
|---|---:|---:|---:|
| Generator, before | 54,267 | 51,618 | 36,560 |
| Generator, after | 53,078 | 44,336 | 36,013 |
| Real, before | 69,804 | 65,110 | 36,205 |
| Real, after | 70,773 | 68,764 | 39,168 |

The writer is unchanged in this step and is timed alone, so its rate does not depend on the worker. With 2 shards
it is below 121,700 rows/s. The production default is 4 shards, measured in Step 1.10d3 below.

## Step 1.10d3 (2026-11-28): lz4, two worker processes, 8 threads, 4 writer shards

Same laptop, same binaries as 1.10d2 (pipelined worker), same method and inputs. The machine has 8 vCPU: 4 cores
with 2 threads each (Intel i7-1185G7), and about 7.6 GB of memory for WSL, shared by every container of the
test. One run per row. Every run reconciled with 0 unexplained, 0 extra lines and 0 records with more than one
output.

| Input | Workers x threads | Writer shards | Compression | Worker lines/s | Writer rows/s |
|---|---|---:|---|---:|---:|
| Generator | 1 x 4 (1.10d2) | 2 | zstd | 59,621 | 53,078 |
| Generator | 1 x 4 (1.10d2) | 2 | lz4 | 77,308 | 44,336 |
| Generator | 2 x 4 | 4 | zstd | 70,717 | 50,562 |
| Generator | 2 x 4 | 4 | lz4 | 66,946 | 66,292 |
| Generator | 1 x 8 | 4 | lz4 | 76,556 | 47,662 |
| Real sample | 1 x 4 (1.10d2) | 2 | zstd | 71,870 | 70,773 |
| Real sample | 1 x 4 (1.10d2) | 2 | lz4 | 76,217 | 68,764 |
| Real sample | 2 x 4 | 4 | zstd | 82,699 | 96,059 |
| Real sample | 2 x 4 | 4 | lz4 | **94,538** | **101,494** |
| Real sample | 1 x 8 | 4 | lz4 | 70,211 | 91,177 |

Partitions: 12 in every run. With two workers each owns 6 (range assignment).

**Result: 121,700 lines/s is not reached on this laptop by any combination.** The best worker rate is 94,538
lines/s (78%), two processes with lz4 on the real sample; the best writer rate is 101,494 rows/s (83%), 4
shards. 243,000 lines/s is far off.

- **More parser threads do not help.** 8 threads gave the same or less than 4. Parsing is not the limit.
- **A second process helps little and not reliably.** On the generator, two processes with lz4 were slower than
  one. These are single runs and their spread was not measured, so small differences may be noise.
- **The machine looks saturated, not the code.** The broker, rsyslog, the forward, PostgreSQL, the workers and
  the writers share 8 vCPU (4 physical cores). Adding workers or threads moves CPU between them.
- **4 writer shards raise the writer** on the real sample (about 70,000 to 96,000 to 101,000 rows/s), but not on
  the generator.

### lz4 costs Kafka disk

On-disk bytes of `normalized.events` after the run, minus the bytes of the nearly empty `quarantine.events` on
the same broker (its preallocated index files; the same in every run). Approximate.

| Input | zstd | lz4 | lz4 / zstd |
|---|---:|---:|---:|
| Generator, 1,000,000 events | about 137 MB | about 211 MB | about 1.5 |
| Real sample, 920,806 events | about 40 MB | about 88 MB | about 2.2 |

On the real sample lz4 about doubles what `normalized.events` needs on disk for the same retention. This is a
capacity decision for the owner, not a default change in this step.

### Two worker processes are a safety trade-off

ADR 0021 (known limits) keeps the id memory per process. A retried copy that reaches the other process, for
example after an inventory change gives a source another device and so another partition, is not dropped;
reconciliation reports it as `with_multiple_outputs`. ADR 0021 therefore says to run one worker process. The
two-process runs here are measurements, not a recommendation.

### What the pilot server needs to show (Step 1.12, D-35)

Nothing here predicts a server rate. To decide, measure on the pilot with the same method:

- one worker process at 4 and 8 threads, zstd and lz4, with the CPU use of each process;
- the writer at 4 shards;
- the broker on its own disk, and whether the worker and the broker still compete for cores.

Two known levers remain, each needing an owner decision: the event carries `raw_message` and
`raw_archive_ref` (about 3.4 times the input bytes reach the broker) until D-08 and D-20 allow `raw_message` to
go; and two worker processes, if a shared or per-partition id memory makes them safe.

## Still open

- The pilot server (Step 1.12, D-35).
- Repeated runs, to give a spread instead of single values.

Raw results are kept outside the repository with the other measurement files.
