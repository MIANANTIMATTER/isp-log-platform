# Lookup index report (Phase 2 part 2.2a3, 9 Dec 2026)

The report that closes part 2.2a and supports ADR 0012's proposed decision.
- **Data:** fictional only.
- **Machine:** the development laptop (8 vCPU, WSL2). **Laptop latencies are not server numbers.** Bytes, pages, row
  groups and read requests do not depend on the machine.
- **Details:**
  - the dataset: `2026-12-07-lookup-dataset.md`;
  - statistics and the page index: `2026-12-09-lookup-statistics.md`;
  - bloom filters, smaller pages and cold reads: `2026-12-09-lookup-bloom-pages.md`.

## What was measured, and on what

- **Dataset reached:** one 5-minute window at the production rate assumed for 2 GB/min of log lines (121,700
  lines/s).
  - **Size:** 36,510,000 rows, 4 tenants, 10 files, 734 row groups, 2.1 GB.
  - **How it was written:** fictional MikroTik lines through the real parser and the real segment writer at
    production settings.
- **Copies:** with the same rows, row groups and row order (checked), and other writer settings:

  | Copy | Bloom filters | Rows per data page | `public_port` encoding | Size | Written in |
  |---|---|---|---|---|---|
  | original | none | 20,000 (library default) | dictionary | 2,114.9 MB | (the writer) |
  | bloom + small pages | `public_ip`, `public_port`, 1% | 1,024 | dictionary | 2,234.3 MB (+5.6%) | 79 s |
  | **proposed** | none | 1,024 | delta, no dictionary | **2,133.6 MB (+0.9%)** | 39 s |

  "Written in" is the time to rewrite all 10 files on 8 threads.
- **Lookups:** 300 exact (sampled lines), 300 port-block (1,024 ports) and 300 random (hits and misses).
  - **Window:** each ± 60 s, in the sampled line's tenant.
  - **First step:** catalog pruning by time (2.1a).
  - **Cold pass:** 50 exact lookups were run again after the dataset's own files were dropped from the VM's page
    cache.
- **Checked:** every answer, with every method, on every copy, equals one full scan of all 36.5 million rows: 0
  differences. Every sampled line was found.

## Results per exact lookup (mean; p95 latency)

| Files written as | Method | Row groups | Rows decoded | Bytes read | Read requests | Warm p50 / p95 | Cold p50 / p95 / p99 |
|---|---|---|---|---|---|---|---|
| original | row-group statistics | 118 | 5.87 M | 35.7 MB | 3,760 | 155 / 261 ms | 581 / 1,042 / 1,363 ms |
| original | page index | 118 | 2.33 M | 13.1 MB | 1,112 | 62 / 132 ms | 271 / 681 / 914 ms |
| bloom + small pages | page index | 117 | 0.27 M | 8.4 MB | 1,541 | 25 / 42 ms | 197 / 295 / 737 ms |
| bloom + small pages | bloom, then page index | 87 | 0.21 M | 10.1 MB | 1,383 | 17 / 37 ms | 218 / 510 / 584 ms |
| **proposed** | **page index** | **117** | **0.27 M** | **0.43 MB** | **1,424** | **12 / 27 ms** | **150 / 312 / 432 ms** |

- **Port blocks and random lookups** cost the same as exact ones with the page index. On the proposed files: block
  0.44 MB, p95 28 ms; random 0.41 MB, p95 22 ms.
- **The cold pass's 50 lookups** kept fewer row groups (about 90) than the 300 (118).
- **Full scan, for reference:** 218 row groups and 10.9 M rows. Its bytes depend on the page size: 66 MB on the
  original files, 370 MB on the proposed ones, because of 8 KB buffered reads per page (see below).

## Index size and rebuild time

| | Size (for 2.1 GB of data) | Built | Rebuild |
|---|---|---|---|
| Footers | 5.2 MB (0.5 MB per file) | with the file | none |
| Page index, today's files | 6.1 MB, 0.35 MB of it for the four sort columns | with the file | none |
| Page index, 1,024-row pages | 73.5 MB, 5.0 MB of it for the four sort columns | with the file | none |
| Bloom filters, `public_ip` + `public_port`, 1% | 24.1 MB | with the file | rewrite the file |
| Sidecar, key to row group (not built) | 35.9 M entries (0.98 per row), about 290 to 430 MB (inferred) | — | — |
| Sidecar, key to file (not built) | 16.2 M entries (0.44 per row) | — | — |

**Rewriting** a 2.1 GB window with other settings took 39 to 79 s on 8 threads, at 466 to 473 MB peak memory.

## Checking the full SHA-256 per query

**Measured:** the project's own SHA-256 code ran at 683 MB/s on one core, warm (2,133.6 MB in 3.12 s). It was 344 MB/s
when part of the data came from disk.

**Inferred** from those rates, for the 2.5 files a lookup keeps (about 530 MB):
- warm, about 0.8 s per lookup;
- cold, 530 MB read from disk, against 0.43 MB for the lookup itself.

So the decision of ADR 0030 stands: the full SHA-256 is not checked per query. ADR 0012 proposes a checksum of the
page-index region instead: 7.3 MB per file, checked when a file's page index is loaded.

## What it shows

**Measured:**
1. **Row-group statistics prune by time only:** 118 of the 218 row groups of the files kept. Each row group is
   sorted inside, and spans its tenant's whole pool.
2. **The page index is selective, and small pages make it much more so:** 0.27 M rows decoded instead of 2.33 M.
3. **`public_port`'s dictionary page was most of what was left.** It is 66 KB of each row group's 181 KB of sort
   columns. Delta-encoded without it:
   - the sort columns take 77 KB per row group;
   - a lookup reads 0.43 MB instead of 8.4 MB;
   - the files grow by only 0.9% in all.
4. **Bloom filters** remove about a quarter of the row groups of an exact or random lookup and none of a port
   block's, and they read more bytes.
5. **A sidecar** would be about as long as the data: NAT mappings are 0.98 distinct keys per row inside a row group.
6. **Without the offset index, small pages are read badly.** The Parquet library's synchronous reader opens an
   8 KB buffered read at every page, so reading whole row groups of 1,024-row pages fetches 10 to 22 times their
   bytes: 200 to 213 MB per lookup, against 9 to 21 MB of column chunks. Small pages must be read through the offset index, as the page index
   method does.

**Inferred, not measured:**
- **Production scale (an estimate):**
  - **Retention:** 90 days at this rate are 946 billion rows, about 19 million row groups and 21 to 55 TB
    (`2026-12-07-lookup-dataset.md`).
  - **Per-lookup cost:** a lookup's work depends on the tenant's rows inside its window, not on retention, because
    catalog pruning keeps only the files of that time (2.1a, `EXPLAIN` checked).
  - **Wide windows:** cost grows linearly with the window, so ± 3,600 s reads about 60 times ± 60 s.
  - **Busier tenants:** a tenant with twice the benchmark's 30,000 lines/s reads about twice the row groups.
- **Disks:** cold reads were measured with only the VM's cache dropped. The Windows host may still cache the
  virtual disk.
  - **SSD:** about 1,400 read requests per lookup is fine.
  - **Spinning disk:** each could be a seek of 5 to 10 ms. That is an upper bound of 7 to 14 s, lowered by
    merging nearby reads. **Cold reads on real disks are left for the pilot.**
- **Metadata at scale:**
  - **Footers:** 0.5 MB per file.
  - **Page index of the four sort columns:** 0.5 MB per file.
  - Neither can be kept for 90 days in memory, so search caches recent files by a byte budget and reads others
    selectively.

## Recommendation (ADR 0012: accepted by the owner on 9 Dec 2026, to be reconfirmed on the pilot)

1. **No sidecar index and no bloom filters.**
2. **The writer:** pages of at most 1,024 rows, and `public_port` delta-encoded without a dictionary.
3. **Search:** catalog, then row-group statistics, then the page index of the four sort columns, read
   selectively and cached, then only the selected pages, with nearby reads merged.
4. **A checksum of the page-index region** in the catalog, checked when it is loaded. Without it, a damaged page
   index could hide a row until the next whole-file scrub. **This needs the owner's decision.**
5. **A search SLA to measure on the pilot (D-06), proposed:**
   - ± 60 s, cold, while ingesting at peak: p95 ≤ 2 s and p99 ≤ 5 s;
   - ± 3,600 s: p95 ≤ 30 s.
6. **Reopen if the pilot misses it.** First merge reads, then sort whole files by public endpoint, then build a
   sidecar.

## Not proven here

- Any latency on the pilot's or production's disks, CPU or concurrency, or with ingestion running alongside.
- Real data shape (D-30, D-34): pool sizes, subscribers per router, tenants, port allocation.
- Windows wider than ± 150 s (this dataset is 5 minutes long), and more than one window per lookup.
- Sorting whole files by public endpoint, and a separate serving database: neither was measured.
