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
it is below 121,700 rows/s. The production default is 4 shards. A 4-shard measurement is still open.

## Not yet measured (open for the next part)

- lz4 for the worker's output, with its Kafka disk cost.
- Two worker processes, each owning different partitions.
- The writer with 4 shards.
- The pilot server (Step 1.12, D-35).

Raw results are kept outside the repository with the other measurement files.
