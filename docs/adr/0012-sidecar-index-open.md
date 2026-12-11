# ADR 0012: Lookup index: the Parquet page index with small pages, no sidecar file

- **Status:** **Accepted** by the owner on 9 Dec 2026 (D-10), **to be reconfirmed on the pilot**: BNG NAT data and
  real disks may change it.
- **Date:** 2026-11-20; decision proposed and accepted 2026-12-09 (part 2.2a3)
- **Evidence:** `docs/measurements/2026-12-09-lookup-index-report.md`. It summarizes
  `2026-12-07-lookup-dataset.md`, `2026-12-09-lookup-statistics.md` and `2026-12-09-lookup-bloom-pages.md`.
  Fictional data, measured on the development laptop.
- **Related:** ADR 0005 (storage and path layout), ADR 0030 (search architecture: the lookup plugs in behind
  `isp-search`), `docs/schema/segment-v1.md`

## Context

The primary query is `public_ip + public_port + protocol + time range`.
- **The concern:** Parquet min/max statistics alone are weak for this, because a NAT pool of a few addresses with
  all ports appears in every row group (spec 6.3, 7.3). The spec therefore asked for a rebuildable sidecar index to
  narrow the candidate files and row groups.
- **What the 2026-11-20 version fixed:** a per-segment file `index-<writer>-<sequence>.idx` from
  `(public_ip, public_port, protocol)` to row groups, with its structure left open for Phase 2.
- **Its requirements:** rebuildable from the Parquet file alone; versioned; a checksum in the catalog; never the
  evidence store; a missing or corrupt index degrades to a slower scan, never to wrong results.

Part 2.2a measured the options on 36.5 million fictional rows: one 5-minute window at 2 GB/min, written by the real
segment writer. Each copy had the same rows and row groups, and every answer was checked against a full scan.

| Per exact lookup, ± 60 s (mean) | Row groups | Rows decoded | Bytes | Requests | Warm p95 |
|---|---|---|---|---|---|
| Row-group statistics (today's files) | 118 | 5.87 M | 35.7 MB | 3,760 | 261 ms |
| Page index, today's files (20,000-row pages) | 118 | 2.33 M | 13.1 MB | 1,112 | 132 ms |
| Page index, 1,024-row pages | 117 | 0.27 M | 8.4 MB | 1,541 | 42 ms |
| Page index, 1,024-row pages, `public_port` delta-encoded | **117** | **0.27 M** | **0.43 MB** | **1,424** | **27 ms** |
| Bloom filters, then the page index (1,024-row pages) | 87 | 0.21 M | 10.1 MB | 1,383 | 37 ms |

- **Statistics prune by time only.** Rows are sorted by public endpoint inside each row group, not across the file,
  so every row group spans the tenant's whole pool.
- **The page index is selective.** It is already in every file, and it can do better with smaller pages.
- **Bloom filters remove about a quarter of the row groups,** none for a port block, and they read more bytes.
- **A sidecar from key to row group would hold 0.98 entries per row** (measured): NAT mappings are almost all
  distinct. It would be about as long as the four sort columns it indexes. Its size, 14 to 20% of the data, is
  inferred. It was not built (owner, 9 Dec 2026: only if the simpler options fail the measured need).

## Decision (accepted 9 Dec 2026; reconfirmed on the pilot)

1. **No sidecar index file and no bloom filters.** `index-<writer>-<sequence>.idx` is not written.
2. **A lookup uses what every segment already holds:**
   - **files:** catalog pruning by time (2.1a), then the 2.1b checks;
   - **row groups:** the footer's row-group statistics;
   - **pages:** the page index (column index and offset index) of `public_ip`, `public_port`, `protocol` and
     `event_time_utc`;
   - **data:** only the selected pages.
   Every row read is tested against the whole predicate, so a pruning step can cost time but cannot add a row.
3. **The segment writer changes two settings (part 2.2b):**
   - data pages of at most **1,024 rows** (a writer config value with bounds, default 1,024);
   - **`public_port` without a dictionary, delta-encoded.**
   - **Unchanged:** the schema, the column layout and the format version. Readers need nothing new, and files
     written before keep working, more slowly.
4. **`isp-search` reads metadata selectively:**
   - it reads the page index entries of the four sort columns for the row groups kept, by their own byte ranges,
     never the library's one range over all columns (7.3 MB per file, of which 0.5 MB is needed);
   - footers and page indexes go in a cache bounded in bytes;
   - nearby page reads are merged into one request.
5. **The page index is checked like an index (owner, 9 Dec 2026: yes).**
   - **The gap:** a damaged min/max in the page index could prune a page that holds a match: a missing row, not a
     slower answer. Parquet has no checksum over the page index. The 2.1b checks cover the footer, not the page
     index's contents.
   - **Why not the full SHA-256 per query (ADR 0030):** it would hash the 2.5 files a lookup keeps, about 530 MB.
     Hashing is measured at 683 MB/s on one core, warm, so that is about 0.8 s. When cold, it also reads 530 MB
     from disk, against 0.43 MB for the lookup. The time and bytes per lookup are inferred from those
     measurements.
   - **Decided:**
     - **At publication:** the SHA-256 of the file's page-index region is recorded in the manifest and the
       catalog.
     - **Search:** it checks the region when it first loads a file's page index into its cache. The region is
       7.3 MB per file, about 11 ms to hash (inferred from the same rate). A mismatch, or a
       page index that cannot be decoded, means that file is read with row-group statistics only (slower,
       correct), counted and logged.
     - **Scrub:** the existing whole-file SHA-256 check (`verify_sha256`) also runs as a periodic job.
6. **Fallback, never wrong or empty:**
   - **no page index:** a file without one (or failing step 5) is read with row-group statistics, whole column
     chunks;
   - **no region hash (owner, 10 Dec 2026, decision B):** a segment written before part 2.2b has no page-index
     checksum, so its page index cannot be checked. It is read with row-group statistics only, never with its
     unchecked page index: correct, and slower;
   - **failed 2.1b checks:** the file is `segment_unavailable` and the answer says so (ADR 0030).

## What part 2.2b builds instead of a sidecar

The spec's 2.2b items, mapped to this decision:
- **Rebuildable from the Parquet files alone:** the page index is written with each file. There is nothing to
  rebuild apart from the file.
- **A corrupt or missing index is detected and search falls back to statistics:**
  - **how:** step 5 (the region checksum) and step 6;
  - **tests:** a file without a page index, a file whose page-index region is changed (the checksum must catch
    it, and the answer must still equal a full scan), and an undecodable page index.
- **A rebuild command:** not needed for new files.
  - **Older files:** segments written before 2.2b keep their 20,000-row pages and have no region hash. They are
    searched with row-group statistics only (owner, 10 Dec 2026, decision B; step 6): about 5.9 M rows decoded
    per exact lookup, against 2.33 M through their own page index and 0.27 M for a file written by 2.2b
    (measured in 2.2a2a and 2.2a2b on the same data). No real data written before 2.2b exists yet.
  - **Not proposed:** rewriting published segments. It would replace files the catalog has registered, with new
    checksums, so it is the owner's decision.
- **Metrics:** per search, the files, row groups, pages, rows decoded, bytes and read requests; fallbacks by reason;
  page-index checksum failures; cache size and hits.

### Built in part 2.2b1 (10 Dec 2026): the writer and the catalog

- **Writer settings (step 3):** `segments.data_page_rows` in `platform.yaml` (optional, default 1,024, bounds 128 to
  100,000; `--data-page-rows` on `isp-segment`); `public_port` without a dictionary, `DELTA_BINARY_PACKED`. The
  schema, the columns and the format version are unchanged.
- **The region checksum at publication (step 5):** the writer reads the closed file's footer, takes the byte range
  from the first column or offset index to the end of the last, hashes it, and writes `page_index` (`offset`,
  `length`, `sha256`) into the manifest. The catalog stores it (migration 14: all three values or none, inside the
  file, a hex hash). `verify_segment`, and so reconciliation, refuse a file whose region differs from its manifest.
- **Older segments** have no `page_index`: they verify and register as before, with the three columns empty.
- **Tests:** pages of at most the configured rows in every column; `public_port` delta-encoded without a dictionary;
  the region recomputed from the footer's own offsets equals the manifest's and covers every index; a changed
  region hash is refused; a manifest without a region verifies and registers with none; out-of-bounds page sizes
  are refused; the catalog stores the region exactly and refuses a partial, out-of-file or non-hex one.
- **The 2.2a benchmark's dataset** (`make bench-data`) is written by the production writer, so it now has these
  settings too. The dated measurements record the settings they were taken with.
- **Decided for 2.2b2 (owner, 10 Dec 2026, decision B):** an older segment has no region hash, so its page index
  cannot be checked; it is read with row-group statistics only. 2.2b2's test: such a file is read by statistics
  only, and its answer equals a full scan.

## Owner decisions (9 Dec 2026)

1. **Accepted as proposed:** no sidecar, no bloom filters, 1,024-row pages and delta-encoded `public_port`, read
   through the page index. **To be reconfirmed on the pilot:** BNG NAT data and real disks may change it.
2. **Page-index integrity: yes.** The catalog stores a checksum of each file's page-index region, and search
   checks it when it loads that page index (step 5). The periodic whole-file SHA-256 scrub stays as well.
3. **The search SLA is a pilot target, not a promise to clients (D-06):**
   - an exact or port-block lookup at the default ± 60 s, cold cache, while ingesting at the pilot's peak: p95 ≤
     2 s and p99 ≤ 5 s;
   - at the hard maximum of ± 3,600 s: p95 ≤ 30 s (the default query timeout).
   - **Concurrency stays open.** The design assumes 5 concurrent searches.
   - For context, the laptop measured p95 27 ms warm and 312 ms with only the dataset dropped from the VM's
     cache (± 60 s, these settings).

### Built in part 2.2b2a (10 Dec 2026): the checked page-index loader

- **Catalog:** migration 15 adds the region's three columns to `searchable_segments`; pruning returns them
  (`SegmentRef.page_index`).
- **Loading** (`search-core`, `page_index.rs`), in this order; any failure is a fallback to row-group statistics,
  counted by reason:
  1. no region hash in the catalog: `no_region_hash` (decision B);
  2. no column or offset index for a sort column of some row group: `no_page_index`;
  3. the footer's region is not the catalog's: `region_differs`;
  4. the region is above `max_region_bytes` (default 64 MiB): `region_too_large`;
  5. the region is read once and hashed; a different SHA-256: `checksum_differs`;
  6. only the four sort columns' column and offset indexes are decoded, from those bytes (a read outside the
     checked region is refused), and checked for shape (pages in order from row 0, one min/max per page):
     `undecodable`.
  A read error makes the segment unavailable, as in part 2.1b.
- **The cache:** one shared cache, bounded in bytes (default 256 MiB), least recently used out first. It keeps checked
  page indexes and fallbacks, keyed by catalog id and the file's SHA-256. It counts hits, loads, checked loads,
  fallbacks by reason, evictions, results larger than the limit, entries and bytes; part 2.2b3 exposes them as
  metrics.
- **Step 4's "by their own byte ranges":** the region is read whole once per file, because its hash covers all of it
  (step 5; about 7.3 MB and 11 ms per production file, inferred in 2.2a3). Only the sort columns' entries are
  decoded and kept, and later lookups use the cache.
- **Tests:** a new segment gives a checked index of the sort columns only; a segment without a region hash falls back
  even though its file has a page index; a changed byte in the region, a region that hashes right but cannot be
  decoded, a region other than the catalog's, a region above the limit and a file without a column index each fall
  back with their reason; the cache answers again, counts every outcome, stays within its limit and does not keep a
  result larger than it; with PostgreSQL, every pruned segment's region checks out.

### Built in part 2.2b2b (11 Dec 2026): the lookup read path

- **Where:** `search-core`, `lookup.rs`: `lookup_segment(file, state, lookup)` for one opened segment and its page
  index state from the cache. A lookup is one public IP (stored as IPv6 or IPv4 mapped into IPv6), a port or port
  block, one protocol and an inclusive event-time range.
- **Row groups:** kept by the footer's min/max of the four sort columns.
- **Pages, with a checked page index:** for each sort column, the pages whose min/max may match (a page of nulls
  never does), as row ranges, intersected over the four columns. A kept row group with no such rows is not read.
- **With a fallback** (step 6, decision B included): each kept row group is read whole. The footer the segment
  was opened with has no page index, so an unchecked one cannot be used.
- **Merged reads (step 4):** the byte ranges the page reader will ask for are planned first: the pages kept and
  each column's dictionary page, or the whole column chunks on a fallback. Ranges at most 64 KiB apart
  (`MERGE_GAP_BYTES`, to be tuned on the pilot's disks) are merged and read with one request each, one row group
  at a time, before decoding; the Parquet reader is served from those bytes. A read outside the plan goes to the
  file and is counted as unplanned: it costs time, never rows.
- **Every row decoded is tested against the whole lookup,** so a match is never added by pruning. A row without a
  public IP or port never matches.
- **The answer:** each matching row's position (row group, row), in file order, and the cost: row groups kept and
  read, pages read, rows decoded, bytes and read requests, unplanned requests. Part 2.3a reads the output columns
  of those rows; part 2.2b3 exposes the cost as metrics.
- **Errors:** rows that cannot be decoded make the segment unavailable (`bad data`), as a failed 2.1b check does.
- **Tests (each answer compared with a full scan read and tested by the test itself):** 177 lookups on a file of
  6,000 fictional rows (TCP, UDP and ICMP without ports, five IPv4 addresses, 3 row groups of 128-row pages):
  exact to the nanosecond and ± 60 s, port blocks, every address and protocol over the whole window, and lookups
  that must find nothing. Through the checked page index: 113,472 rows decoded and 523 read requests for 3,576
  pages, against 1,050,000 rows decoded with statistics only; bytes read are about the same in a file this small,
  because its column chunks are a few KB apart and merging joins them. The owner's decision-B test: a segment
  without a region hash, whose file does have a page index, is read with statistics only, each kept row group
  whole, and every answer equals the full scan. A page-index region with one changed byte is caught by the
  checksum and the answers still equal the full scan. Lookups outside the data, and empty port or time ranges,
  read nothing. No test made an unplanned read. With PostgreSQL: pruning, opening, the checked page index and a
  lookup find every row of each catalogued segment.
- **Not yet:** IPv6 rows in these tests (part 2.3b covers IPv6 lookups); the output columns (part 2.3a).

### Built in part 2.2b3 (11 Dec 2026): metrics and the scrub

- **Metrics** (`search-core`, `metrics.rs`, `SearchMetrics`), in the Step 1.10a text format, every series written
  even at zero, every label from a fixed list (never a segment, tenant or query):
  - **per search:** `isp_search_searches_total`; segments read by path and reason
    (`isp_search_segment_reads_total{path="page_index"|"statistics",reason}`); unavailable segments by reason
    (`isp_search_segments_unavailable_total{reason}`); row groups kept and read, pages read, rows decoded and
    matched, bytes, read requests and unplanned read requests (`isp_search_*_total`);
  - **the page-index cache:** hits, loads by result (`checked` or the fallback reason), evictions, results too
    large, entries, bytes and the limit;
  - **checksum failures:** `isp_search_page_index_checksum_failures_total` (step 5, at load), and the scrub's
    `isp_search_scrub_failures_total{reason="checksum_differs"}` (whole file);
  - **the scrub:** passes, completed cycles, segments checked and confirmed, bytes hashed, failures by reason, and
    the end time of the last pass.
- **The scrub** (`scrub.rs`, `scrub_pass`): the whole-file SHA-256 of every searchable segment against the
  catalog, in passes:
  - segments in segment-id order from `searchable_segments`, a page at a time; a pass resumes after the last
    segment the previous one checked, and one that reaches the end completes a cycle;
  - a pass stops after `max_segments` or `max_bytes` (it always checks at least one segment), and hashing keeps to
    `bytes_per_second`. Defaults: 32 MiB/s and 64 GiB per pass, placeholders until the pilot's disks are measured
    (part 2.10d);
  - it only reports: each failure with its segment and reason (up to 1,000 listed, the rest counted). It changes
    nothing in the catalog or on disk.
- **Where they run:** `isp-search` (part 2.3) keeps the metrics, serves them on its loopback `/metrics` for
  `isp-monitor`, and runs scrub passes on a timer (part 2.3b, with its systemd unit). The alert rules for
  checksum failures come with that scrape.
- **Open for part 2.3b:** what search does with a segment the scrub found changed. Today it still opens it if its
  size and footer check out. **Settled (owner, 11 Dec 2026; built in part 2.3b3):** it is treated as unavailable
  until an operator acts (ADR 0030, owner decision 5). The scrub marks it as it finds it; search never opens it
  again in that process, and every answer that needs it lists it with `checksum_differs`. The gauge
  `isp_search_segments_changed` drives `isp-monitor`'s critical `SegmentsChanged` alert. A page-index region that
  fails its checksum at load is still read with row-group statistics (step 5); the scrub then finds the same file
  changed, since the region is part of it.
- **Tests:** the metrics count exactly what the lookups did (177 checked page-index reads, one read of the same
  file as a segment from before 2.2b, an unavailable segment), and `isp-monitor`'s own parser reads every series
  once, with no malformed line. With PostgreSQL, the scrub confirms all six segments of two tenants, resumes
  across passes of two segments and of one (a byte limit below one file), keeps to its rate, and reports a byte
  changed inside the data (size and footer unchanged) as `checksum_differs` and a removed file as `missing`, in
  segment-id order, counted in the metrics.

## Owner decision (10 Dec 2026)

**B: segments without a page-index checksum are searched with row-group statistics only,** never with their
unchecked page index. Correct but slower; no real data written before 2.2b exists yet. Step 6 and "Older files"
above say so.

## What would reopen this decision

- **Cold reads on the pilot's disks miss the SLA.** A lookup makes about 1,400 read requests; on a spinning
  disk each may be a seek (inferred). The remedies, in this order:
  1. merge page reads further: a wider gap than part 2.2b2b's 64 KiB;
  2. sort each file by public endpoint, not only each row group (ADR 0005's alternative), so statistics keep about
     one row group per file instead of about 47 (not measured; the writer must then sort a whole window);
  3. a sidecar.
- **Wide windows.** A lookup's cost grows with the tenant's rows in the window (inferred): ± 3,600 s reads about 60
  times what ± 60 s reads.
- **A tenant far above the benchmark's 30,000 lines per second,** or a real data shape far from the assumed one
  (D-30, D-34).

## Alternatives

- **A sidecar index (the 2026-11-20 plan):** not built. Its size is measured (0.98 entries per row), and every
  structure would hold that many keys or approximate them. It adds a second file per segment, its rebuild and its
  consistency with the data, for information the sorted columns and their page index already hold.
- **Bloom filters:** measured. They are weak for exact lookups, useless for port blocks, and cost 1.1% of the data
  plus per-lookup reads.
- **Row-group statistics alone:** measured. They prune by time only.
- **Sorting the whole file by public endpoint:** not measured; kept as the next step if the pilot needs it.
- **A separate serving database (ClickHouse, OpenSearch):** no benchmark justifies it (spec 14).

## Consequences

- **File size:** files are 0.9% bigger (measured: 2,133.6 MB against 2,114.9 MB). The page index grows from 6 to
  74 MB per 2.1 GB, and `public_port` without a dictionary saves most of that back. It is never held
  in memory as a whole; search reads 0.5 MB per file of it.
- **No new file type:** no index rebuild and no index-to-data consistency problem. ADR 0005's path layout drops
  `index-*.idx` when this is accepted.
- **Measured on a laptop, with fictional data.** Pilot measurements (2.10) confirm or reopen it.
