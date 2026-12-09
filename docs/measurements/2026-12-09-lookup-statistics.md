# Lookups with Parquet statistics and the page index (Phase 2 part 2.2a2a, 9 Dec 2026)

Fictional data, measured on the development laptop (8 vCPU, WSL2), with the files in the OS page cache.
**Laptop latencies are not server numbers.** Bytes, pages, row groups and read requests do not depend on the machine.

## What was measured

`isp-lookup-bench lookup` (`make bench-lookup`) on the dataset of part 2.2a1: one 5-minute window at 2 GB/min, 10
files, 734 row groups, 36,510,000 rows (`docs/measurements/2026-12-07-lookup-dataset.md`). The files are exactly as
the production segment writer writes them; nothing was rewritten.

- **Lookups,** each ± 60 s and in the sampled line's tenant:
  - **exact:** 300 sampled lines, by public IP, port and protocol;
  - **block:** the same 300 lines, by the aligned 1,024-port block around the port;
  - **random:** 300 random pool addresses, ports in 32768–65535 and protocols of a sampled line's tenant, at its
    time. 209 found rows; 91 found none.
- **First step for every method,** as catalog pruning (2.1a) does: the tenant's files whose event times overlap the
  lookup.
- **Methods:**
  - **full scan:** every row group of those files (10 lookups per kind, as the reference);
  - **row-group statistics:** the footer's min/max of `public_ip`, `public_port`, `protocol` and `event_time_utc`
    keep a row group, which is read whole;
  - **page index:** the same row groups, then the column index and offset index of those four columns keep only the
    pages that may match, and only those pages are read.
- **Counted:** the four sort columns are read and tested. Bytes and read requests are counted at the file, below the
  Parquet reader. Footers and page indexes are read once per file and kept in memory, as a search service would.
- **Checked:** one full scan of all 36.5 million rows answered every lookup first. Every method's rows equal the full
  scan's for all 900 lookups (0 differences), and all 600 sampled lines were found.

## Results

Row groups and pages are the median / p95; rows, bytes and read requests are means. (The mean of row groups read
is 118 for exact and block lookups and 123 for random ones; the full scan's is 218 with a median of 284. Labels
made explicit in part 2.2a2b; no number changed.)

| Lookup | Method | Row groups read (p50 / p95) | Pages read (p50 / p95) | Rows decoded (mean) | Bytes read (mean) | Read requests (mean) | Latency p50 / p95 / p99 |
|---|---|---|---|---|---|---|---|
| exact | full scan | 284 | 3,408 | 10.9 M | 66.3 MB | 6,970 | 356 / 442 / 442 ms |
| exact | row-group statistics | 130 / 190 | 1,560 / 2,280 | 5.9 M | 35.7 MB | 3,760 | 183 / 287 / 336 ms |
| exact | page index | 130 / 190 | 672 / 1,140 | 2.3 M | 13.1 MB | 1,112 | 69 / 156 / 210 ms |
| block | row-group statistics | 130 / 190 | 1,560 / 2,280 | 5.9 M | 35.7 MB | 3,760 | 175 / 326 / 388 ms |
| block | page index | 130 / 190 | 672 / 1,140 | 2.3 M | 13.1 MB | 1,112 | 72 / 178 / 222 ms |
| random | row-group statistics | 152 / 190 | 1,824 / 2,280 | 6.2 M | 37.4 MB | 3,948 | 203 / 281 / 314 ms |
| random | page index | 152 / 190 | 752 / 1,140 | 2.0 M | 13.2 MB | 1,213 | 65 / 137 / 169 ms |

A lookup kept 2.5 files on average. An exact lookup found 5.4 rows on average, a block lookup 4,323.

**Once per file, not per lookup:**
- **Footers:** 5.2 MB for the 10 files, read and decoded in 56 ms.
- **Page index of the four sort columns:** 351 KB of entries. Reading it took 6.1 MB and 56 ms, because the reader
  fetches one byte range covering the page indexes of all columns.
- **Pages:** 3 data pages per column chunk (2.99 on average) for every sort column. About 175 KB of the four sort
  columns per row group.

## What it shows

- **Row-group statistics prune by time, not by address.** They keep 46% of the row groups of the files kept (130 of
  284), close to the share of the window that ± 60 s covers (121 of 300 s, plus each row group's own time span). Exact,
  block and random lookups keep the same numbers. The reason is the layout: rows are sorted by public IP only inside
  each row group (format v2), and each row group holds lines from all of the tenant's routers, so its min/max of
  `public_ip` and `public_port` spans the tenant's whole pool and port range. (Inferred from the numbers; the share
  that time alone keeps was not measured separately.)
- **The page index cuts the work by about 2.5 to 3 times** (rows decoded 5.9 M → 2.3 M, bytes 35.7 → 13.1 MB, p50
  183 → 69 ms), and is already in every file. It cannot do better here: the writer's pages hold up to 20,000 rows (the
  Parquet library's default), so a column chunk of 50,000 rows has only 3 pages, and only `public_ip` pages are
  selective.
- **A port block costs the same as an exact port** with both methods, because pages are chosen by the IP.
- **A miss costs the same as a hit.** Nothing in the statistics or the page index can say that an address and port
  are absent from a row group.
- **Read requests matter on a disk.** About 1,100 requests per lookup with the page index, 3,800 with row-group
  statistics. On a cold cache each may be a seek; these were not measured on server disks.

## For part 2.2a2b

These numbers are the baseline for the remaining options, on the same data and the same lookups:
- bloom filters on `public_ip` and `public_port` (expected to be weak alone: every row group holds every address of
  its tenant);
- smaller data pages (a writer setting) so that the page index chooses fewer rows;
- the sidecar index of ADR 0012: its size, rebuild time, and the row groups and pages it chooses.
