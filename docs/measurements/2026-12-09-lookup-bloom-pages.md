# Lookups with bloom filters and smaller data pages (Phase 2 part 2.2a2b, 9 Dec 2026)

Fictional data, measured on the development laptop (8 vCPU, WSL2). **Laptop latencies are not server numbers.**
Bytes, pages, row groups and read requests do not depend on the machine. The baseline is part 2.2a2a
(`docs/measurements/2026-12-09-lookup-statistics.md`), run again here with the same 900 lookups.

## What was done

- **The copy:** `isp-lookup-bench rewrite` (`make bench-rewrite`) copied the 2.2a1 dataset (10 files, 734 row groups,
  36,510,000 rows). Rows, row groups and row order are unchanged, and that was checked. The segment writer's
  production settings were kept; two things changed:
  - **bloom filters** on `public_ip` and `public_port`, at a false-positive rate of 1%, sized for the rows of a row
    group and folded by the library to the distinct values found;
  - **data pages of at most 1,024 rows**, instead of the library default of 20,000.
  Every copied file has a new manifest and passes `verify_segment`, the production check of a published segment.
- **The lookups:** the same 300 exact, 300 port-block and 300 random lookups, each ± 60 s, after the catalog's file
  pruning (2.1a). There are two new methods:
  - **bloom:** the row groups that the statistics keep, then only those whose bloom filters may hold the address
    and, for one port, the port. They are read whole. A port block can test the address only.
  - **bloom, then the page index.**
  - The bloom filters are read from the file on every lookup and counted in it. Footers and page indexes are read
    once per file and kept in memory, as in 2.2a2a.
- **The check:** one full scan of all 36.5 million rows answered every lookup first, on each dataset. On both,
  the 900 lookups with every method, and the 50 cold lookups with every method, equal the full scan: 0
  differences. All 600 sampled lines were found.
- **The cold pass:** the first 50 exact lookups ran again with every method (not the full scan). Before each one,
  the dataset's own files were dropped from the page cache with `posix_fadvise(POSIX_FADV_DONTNEED)`.
  - **Safe:** it needs no root, touches only these fictional files, and drops nothing else from any cache.
  - **Checked:** a 200 MB file read at about 4,500 MB/s warm and 533 MB/s right after the call.
  - **Limits:** the Windows host may still cache WSL2's virtual disk, so these are **not server-disk numbers**.
    Footers and page indexes stayed in memory. These 50 lookups kept 2.0 files and 90 row groups on average,
    fewer than the 300 (2.5 and 118).
- **The sidecar index was not built** (owner, 9 Dec 2026: only if the simpler options fail the measured need). The
  full scan counted what it would hold instead: the distinct (public IP, port, protocol) keys per row group and per
  file.

## Measured: index size and rebuild time

| | Original (2.2a1) | Copy: bloom filters + 1,024-row pages |
|---|---|---|
| Files' size | 2,114.9 MB | 2,234.3 MB (+5.6%) |
| Bloom filters (`public_ip`, `public_port`) | none | 24.1 MB (1.1% of the copy) |
| Page index, all columns | 6.1 MB | 73.6 MB |
| Page index entries of the four sort columns | 0.35 MB | 5.0 MB |
| Bytes the reader fetches for those entries | 6.1 MB | 73.4 MB (one range over all columns) |
| Data pages per column chunk | 2.99 | 48.75 |
| Footers | 5.2 MB | 5.3 MB |

- **Rebuild:** writing the copy took 79 s for all 10 files on 8 threads (the slowest file took 73 s; 466 MB peak
  memory). Bloom filters and the page index are written by the writer with the file: they cannot be added to an
  existing file without rewriting it, and they need no other rebuild.
- **The sidecar's entries:** 35,893,912 distinct keys summed over the 734 row groups, that is **0.98 per row**; 16,207,485
  summed over the 10 files, 0.44 per row. An index from (IP, port, protocol) to row group would have almost as
  many entries as the data has rows.
- **Dictionary pages:** a column chunk's dictionary page is read with any of its pages. Per row group they are
  `public_port` 66.0 KB, `public_ip` 135 bytes, `protocol` 31 bytes and `event_time_utc` 54 bytes, out of 181 KB for
  the four sort columns. The writer dictionary-encodes `public_port` by default.

## Measured: lookups (warm page cache)

Row groups and pages are mean / p95; rows, bytes and requests are means.

| Lookup | Data | Method | Row groups | Pages | Rows decoded | Bytes | Requests | Latency p50 / p95 / p99 |
|---|---|---|---|---|---|---|---|---|
| exact | original | row-group statistics | 118 / 190 | 1,410 / 2,280 | 5.87 M | 35.7 MB | 3,760 | 155 / 261 / 298 ms |
| exact | original | page index | 118 / 190 | 642 / 1,140 | 2.33 M | 13.1 MB | 1,112 | 62 / 132 / 180 ms |
| exact | copy | page index | 117 / 190 | 1,071 / 2,256 | 0.27 M | 8.4 MB | 1,541 | 25 / 42 / 49 ms |
| exact | copy | bloom | 87 / 168 | 17,000 / 32,928 | 4.34 M | 161.1 MB | 34,929 | 163 / 289 / 311 ms |
| exact | copy | bloom, then page index | 87 / 168 | 801 / 1,908 | 0.21 M | 10.1 MB | 1,383 | 17 / 37 / 49 ms |
| block | original | page index | 118 / 190 | 642 / 1,140 | 2.33 M | 13.2 MB | 1,112 | 63 / 139 / 193 ms |
| block | copy | page index | 118 / 190 | 1,093 / 2,268 | 0.28 M | 8.4 MB | 1,564 | 25 / 44 / 63 ms |
| block | copy | bloom, then page index | 118 / 190 | 1,093 / 2,268 | 0.28 M | 8.5 MB | 1,681 | 25 / 48 / 62 ms |
| random | original | page index | 123 / 190 | 719 / 1,140 | 2.05 M | 13.2 MB | 1,213 | 63 / 149 / 217 ms |
| random | copy | page index | 123 / 190 | 955 / 1,904 | 0.24 M | 8.7 MB | 1,446 | 26 / 47 / 63 ms |
| random | copy | bloom, then page index | 93 / 164 | 719 / 1,520 | 0.18 M | 10.6 MB | 1,336 | 20 / 37 / 48 ms |

- **Row-group statistics on the copy** read the same row groups and rows as on the original, but fetch 213 MB and
  make 46,990 requests per exact lookup, against 35.7 MB and 3,760.
  - **Cause:** without the offset index, the Parquet library's synchronous reader opens a new buffered read of
    8 KB at every page (`ChunkReader::get_read`, the same for its own `File` reader). Pages of 1,024 rows are
    smaller than that, so it fetches about 10 times the column chunks' 21 MB.
  - **What this means:** whole row groups of small pages must be read with the offset index, or as whole column
    chunks.
- **The full scan** is listed in the reports only (`lookup-report.json` next to each dataset).
- **Random lookups:** 209 of 300 found rows on both datasets.

## Measured: lookups with the dataset dropped from the VM's page cache (50 exact lookups)

| Data | Method | Row groups | Rows decoded | Bytes | Requests | Latency p50 / p95 / p99 |
|---|---|---|---|---|---|---|
| original | row-group statistics | 90 / 164 | 4.48 M | 27.2 MB | 2,864 | 581 / 1,042 / 1,363 ms |
| original | page index | 90 / 164 | 1.83 M | 10.1 MB | 839 | 271 / 681 / 914 ms |
| copy | row-group statistics | 90 / 164 | 4.48 M | 162.3 MB | 35,800 | 582 / 1,281 / 1,403 ms |
| copy | page index | 89 / 164 | 0.20 M | 6.4 MB | 1,156 | 197 / 295 / 737 ms |
| copy | bloom | 64 / 122 | 3.19 M | 118.7 MB | 25,715 | 467 / 1,048 / 1,228 ms |
| copy | bloom, then page index | 64 / 122 | 0.15 M | 7.5 MB | 1,020 | 218 / 510 / 584 ms |

The two runs took 469 s (copy) and 254 s (original), with 380 MB and 233 MB peak memory.

## What it shows

Measured:
- **Smaller pages are the largest gain.** With the page index, 1,024-row pages decode 8.5 times fewer rows than the
  default pages (0.27 M instead of 2.33 M per exact lookup) and read 36% fewer bytes. Warm p95 falls from 132 to
  42 ms; with the VM cache dropped, p95 falls from 681 to 295 ms. Read requests rise by 39% (1,112 → 1,541),
  because the selected pages are smaller and further apart. The cost is 5.6% more file size, mostly the page
  index (6 → 74 MB for 2.1 GB).
- **Bloom filters are weak, as expected.** They remove 26% of the row groups of an exact lookup (118 → 87) and 24% of
  a random one, but none for a port block: every row group holds every address of its tenant. Added to the page
  index, they cut rows decoded by another 25% and warm p50 from 25 to 17 ms, but read more bytes (10.1 MB against
  8.4 MB), because two filters of each row group are read for every lookup. With the VM cache dropped, bloom then
  page index (p95 510 ms) was slower than the page index alone (295 ms).
- **A sidecar index from (IP, port, protocol) to row group would have 0.98 entries per row.** NAT mappings are almost
  all distinct per row group, so such an index is about as long as the data. A per-file index would have 0.44
  entries per row.

Inferred, not measured:
- **What the 8.4 MB of a small-page lookup is.** Of the 8.4 MB, about 7.7 MB is likely `public_port`'s 66 KB
  dictionary page, read once in each of 117 row groups. Writing `public_port` without a dictionary would leave
  about 1 MB per lookup. **Measured in part 2.2a3:** with `public_port` delta-encoded and no dictionary, a lookup
  reads 0.43 MB (`2026-12-09-lookup-index-report.md`).
- **Metadata must be cached or read selectively.** The page index of the four sort columns is 0.5 MB per file with
  1,024-row pages. The reader fetches 7.3 MB per file, one range over all columns' page indexes. A search service
  that reads it per lookup instead of keeping it would read about 18 MB for 2.5 files: more than the data. It
  should read only those four columns' entries, for the row groups kept, or keep the recent files' entries in
  memory. Footers are 0.5 MB per file.
- **The sidecar's size.** At 0.98 entries per row and 8 to 12 bytes per compressed entry, an index from key to row
  group would be about 14 to 20% of the data (about 290 to 430 MB for these 2.1 GB). For 90 days at this rate that
  is roughly 930 billion entries. The information it holds is already in the files' sorted columns, and the page
  index reaches it.
- **Server disks.** A small-page lookup makes about 1,000 to 1,500 read requests. On an SSD they are cheap. On a
  spinning disk, if each were a seek of 5 to 10 ms, a cold lookup would take 5 to 15 s. Many requests are
  consecutive within a column chunk, so this is an upper bound, and merging nearby ranges in the reader would lower
  it. **Cold reads on the pilot's real disks are left for the pilot.**
- **Production scale.** Catalog pruning (2.1a) keeps only the files of the lookup's time, so a lookup's work grows
  with the tenant's lines in ± 60 s, not with retention. This dataset has about 30,000 lines/s per tenant. A tenant
  with twice that rate would read about twice the row groups.

## For part 2.2a3

The decision for ADR 0012 is proposed in 2.2a3, from these numbers and 2.2a2a's. The sidecar index was not built
because the measured options already answer in tens of milliseconds warm and under a second cold on this laptop.
The search SLA (D-06) has no number yet; 2.2a3 proposes one to measure on the pilot.
