# Segment format v2

- **Status:** v1 proposed with ADR 0005 and implemented in Phase 1 step 1.4 (`crates/segment-writer`). **v2**
  (ADR 0021, step 1.9) changes the row order and adds one manifest field. The columns are the same, so v1 files
  stay readable. The file keeps its v1 name so that existing links still work.
- **Rule:** any change to the columns, encoding or publication protocol needs an ADR, a version bump
  and tests (spec 17.1). `the_column_layout_is_stable` in the crate's tests guards the layout.

## 1. Layout on disk

```
<data-root>/
  .inprogress/                                   never read by search
  tenant=<tenant>/event_type=nat_translation/
    year=YYYY/month=MM/day=DD/hour=HH/window_start=YYYYMMDDTHHmm/
      part-<writer>-<sequence>.parquet           on-time rows
      part-<writer>-<sequence>.manifest.json     commit record
      late-<writer>-<sequence>.parquet           rows that arrived after the window closed
      late-<writer>-<sequence>.manifest.json
  .superseded/<run>/...                          uncommitted work moved aside after a crash, never searched
```

Partition values are in UTC.

**Modes** (part 2.3b3, ADR 0030 owner decision 6): published segment files are `0640` and partition directories
`0750`, so `isp-search` reads them through the shared read group `isp-data-read`, which the data root passes on
(`isp-writer:isp-data-read`, mode 2750, set by Ansible from part 2.10). Manifests are `0600`; `.inprogress`,
`.superseded` and a root the writer creates itself are `0700`. Others get nothing. The writer's unit sets
`UMask=0027` so these modes hold, and never `chmod`s a directory, which would clear the inherited set-group-ID bit.
Segments written before part 2.3b3 keep `0600` and `0700`.

## 2. Publication protocol (spec 6.4)

A segment is published **only when its manifest exists**.

1. Write rows to `.inprogress/<writer>-<pid>-<n>.parquet.tmp`.
2. Close the Parquet file and `fsync` it.
3. Re-open it and validate: readable, row count, time bounds, all rows inside the window.
4. Compute SHA-256.
5. Hard-link the file into its partition. A link never replaces an existing file. `fsync` the
   directory, then remove the temp name.
6. Write the manifest to `.inprogress`, `fsync` it, hard-link it into the partition and `fsync` the
   directory.

| Crash point | What remains | Visible to search? |
|---|---|---|
| While writing, or before step 5 | Temp file in `.inprogress` | No |
| After step 5, before the manifest | Parquet file with no manifest (an orphan) | No |
| After step 6 | Complete, verified segment | Yes |

After step 6 the writer registers the segment in the PostgreSQL catalog (`docs/schema/catalog-v1.md`).
It is **searchable only after that commit**. Evidence is never deleted automatically (ADR 0017).

- **`isp-segment` (the CLI, v1 behaviour):** a crash before registration leaves a verified, unsearchable
  segment that reconciliation registers.
- **`isp-segment-writer` (the service, ADR 0021):** manifests carry `checkpointed: true`. A checkpoint
  registers its segments and advances the Kafka offsets in **one** transaction. A segment whose checkpoint
  never committed is moved to `.superseded/` at the next start, and its rows are replayed. Reconciliation
  never registers it and reports it as `uncommitted_checkpoint`.

## 3. Windows, rotation and late data

- **Window:** 1, 5 or 15 minutes, aligned to `event_time_utc`.
- **Row groups:** each is one sorted batch, limited by rows and approximate memory.
- **Sort order (v2):** `public_ip`, `public_port`, `protocol`, `event_time_utc` inside each row group, with
  empty values last and equal keys in arrival order. The footer records it in `sorting_columns`. v1 sorted by
  `event_time_utc` only.
- **Rotation:** a file is finalized at the target size (default 384 MiB), when its window closes, at a
  service checkpoint (`writer_service.checkpoint_seconds`), or at shutdown. One window can therefore span
  several files.
- **Watermark:** the highest `min(event_time, receive_time)` seen. A router with a fast clock cannot
  close windows for other routers.
- **Late data:** a window closes at `window_end + allowed_lateness`. Later rows for it are written to
  `late-*` files in the same partition. They are never discarded (ADR 0011).
- **Bounds:** buffered rows, row-group size, open windows and total output are all limited.

## 4. Columns

Compression is Zstandard (default level 3). Page-level statistics are enabled, so every file has a page index
(column index and offset index). `raw_message`, `ingest_position` and `public_port` skip dictionary encoding;
`ingest_position` and `public_port` use delta encoding. Data pages hold at most `segments.data_page_rows` rows
(default 1,024, bounds 128 to 100,000), so a lookup decodes few rows through the page index (ADR 0012, part 2.2b1).
These are writer settings only: the schema, the columns and the format version are unchanged, and files written
before keep their 20,000-row pages and `public_port` dictionary; having no page-index checksum, they are searched
with row-group statistics only (owner, 10 Dec 2026, decision B, part 2.2b2).

| Group | Columns | Parquet representation |
|---|---|---|
| Identity | `tenant_id`, `schema_version` | string, uint32 |
| Time | `event_time_utc`, `receive_time_utc` | timestamp (ns, UTC) |
| Time | `source_timestamp`, `source_timezone` | string |
| Source | `device_id`, `device_hostname`, `model`, `source_address`, `collector_id`, `syslog_tag` | string |
| Classification | `vendor`, `event_type`, `event_category` | int32 (proto enum number) |
| Classification | `vendor_event_code`, `parser_id`, `parser_version` | string |
| Network | `ip_family`, `protocol` | int32 |
| Network | `protocol_number`, `icmp_type`, `icmp_code` | uint8 |
| Network | `source_ip`, `destination_ip` | fixed binary (16) |
| Network | `source_port`, `destination_port` | uint16 |
| NAT | `nat_type`, `translation_direction` | int32 |
| NAT | `private_ip`, `public_ip` | fixed binary (16) |
| NAT | `private_port`, `public_port` | uint16 |
| Connection | `connection_state` | int32 |
| Connection | `tcp_flags` | string in log order, e.g. `ACK,PSH` |
| Connection | `input_interface`, `output_interface`, `firewall_chain`, `packet_mark`, `source_mac` | string |
| Subscriber | `subscriber_ref` / `subscriber_ref_source` | string / int32 |
| Traffic | `packet_length`, `repeat_count` | uint32 |
| Traffic | `bytes`, `packets` | uint64 |
| Provenance | `raw_message`, `raw_archive_ref`, `ingest_stream` | string |
| Provenance | `ingest_position` | uint64 |
| Quality | `parse_status` | int32 |
| Quality | `validation_flags` | uint64 bitmask (bit N = flag number N) |
| Quality | `warnings_json`, `extensions_json` | JSON string |
| NAT lifecycle | `nat_event_action` | int32 |
| NAT lifecycle | `session_id`, `vrf` | string |
| NAT lifecycle | `session_start_utc`, `session_end_utc` | timestamp (ns, UTC) |
| NAT lifecycle | `public_port_start`, `public_port_end` | uint16 |

- **IP addresses** use 16 bytes. IPv4 is stored IPv4-mapped **in storage only**. The contract forbids
  mapped IPv6, so mapped bytes always decode back to the IPv4 text form.
- **`event_id` is not stored.** It is always `<ingest_stream>@<ingest_position>` (ADR 0008).
- Empty optional strings are stored as null. Every event reads back exactly as written.

## 5. Manifest

JSON, one per Parquet file: format and schema versions, file name, SHA-256, size, rows, row groups,
tenant, event type, window, `late`, exact event-time bounds, codec and level, writer and sequence,
parser versions, input stream offset ranges, raw log bytes and compressed bytes per column. The
catalog registers these fields. v2 adds `checkpointed`, which is true when only a writer checkpoint may
register the segment. A v1 manifest without it reads as false.

**`page_index` (part 2.2b1, ADR 0012 step 5):** the `offset` and `length` of the file's page-index region (every
column index and offset index, which the writer puts between the last row group and the footer) and the region's
`sha256`. Parquet has no checksum over the page index, and a damaged min/max could skip a page that holds a match;
search checks this hash before it trusts the page index (part 2.2b2). The catalog stores the three values
(migration 14; all three or none). `verify_segment` and reconciliation refuse a file whose region differs. Older
manifests have no `page_index`, verify as before, register with none, and are searched with row-group statistics
only (ADR 0012, step 6).

## 5a. What search checks before reading a file (part 2.1b)

`search-core` (`crates/search-core/src/segment_file.rs`) opens only segments that catalog pruning returned, and
checks each one first. A segment that fails any check is reported as unavailable, with the reason. It is never
skipped silently and never read.

- **Path:** the catalog's relative path, checked before any system call. It must be a plain relative path to a
  `.parquet` file. These are refused: an absolute path, `.`, `..`, a hidden component (`.inprogress`,
  `.superseded`), an empty component and control characters.
- **Opening:** `openat2` from the data root with `RESOLVE_BENEATH | RESOLVE_NO_MAGICLINKS`.
  - The kernel refuses any path, or symlink on it, that leads outside the root. It also refuses an absolute symlink,
    even one pointing inside the root.
  - A relative symlink that stays inside the root is followed, and the checks below still apply.
  - The file is opened non-blocking, so a FIFO is refused at once.
- **The file:** a regular file of the catalog's size.
- **The footer:** both magic bytes `PAR1`, an unencrypted footer, at most `max_footer_bytes` (default 16 MiB),
  read once.
  - **Footer keys:** `isp.tenant_id`, `isp.event_type`, `isp.window_start_seconds`, `isp.window_minutes`,
    `isp.late`, `isp.schema_version` and `isp.segment_format_version` must each appear once and equal the catalog
    row. **These keys are a contract with search:** renaming one needs a format version bump.
  - **Counts:** the number of rows and row groups must equal the catalog's.
  - **Codec:** every column chunk uses the catalog's codec (`zstd`).
  - **Event time:** every row group needs exact `event_time_utc` statistics. Their minimum and maximum over the
    file must equal the catalog's event-time bounds.
  - **Column chunks:** each one must lie between the leading magic bytes and the footer. The offsets are checked
    here because the Parquet library's own `byte_range` panics on a negative offset.
- **Result:** the open file (later reads use it, not the path), the decoded footer, and per row group its rows,
  exact event-time range and compressed bytes.
- **The page index (part 2.2b2a, ADR 0012):** before a lookup uses a segment's page index, the region the catalog
  recorded must be where the footer puts it, its bytes must hash to the catalog's SHA-256, and the sort columns'
  entries must decode and fit the row groups. Otherwise the segment is read with row-group statistics, and the
  reason is counted. A segment without a recorded region (written before part 2.2b) is always read that way.
- **A lookup (part 2.2b2b, ADR 0012):** row groups are kept by the footer's statistics of the four sort columns,
  pages by the checked page index (whole row groups on a fallback); the byte ranges to read are planned, merged
  when at most 64 KiB apart and read before decoding; every row decoded is tested against the whole lookup.
- **Not per query:** the full SHA-256 (`verify_sha256`), as ADR 0030 decides. A change inside the data that keeps
  the size and footer is caught only by it; a test shows this. **Measured in part 2.2a3:** the hash runs at 683
  MB/s on one laptop core (warm). For the 2.5 files a lookup keeps, that is about 0.8 s and 530 MB read per lookup
  (inferred), against 0.43 MB for the lookup itself (`docs/measurements/2026-12-09-lookup-index-report.md`).
- **Footer sizes:** measured on the fictional UI seed (192 segments of about 1,500 rows, one row group each),
  5,149 to 13,084 bytes.
  - **Growth, measured** with the real writer: about 6.3 KB per row group. One row group of 1,000 rows has a
    12,830-byte footer; 50 row groups of 1,000 rows have 322,706 bytes.
  - **Production size, an estimate (not measured):** a 384 MiB file at the default 50,000 rows per row group, at
    63 to 17.5 bytes per row, has about 130 to 460 row groups. That gives a footer of about 0.8 to 2.9 MB. The
    16 MiB default leaves at least five times that.
  - **Opening and checking** took 0.17 ms for one row group and 2.8 ms for 50 (laptop, release build, warm cache).
    Laptop numbers are not server numbers.

## 6. Version history

| Version | Step | Change |
|---|---|---|
| 1 | 1.4 | First layout. Rows sorted by `event_time_utc` |
| 2 | 1.9 | Rows sorted by `public_ip`, `public_port`, `protocol`, `event_time_utc`. Manifest field `checkpointed`. `.superseded/` (ADR 0021) |
| 2 | 2.2b1 | No format change. Writer settings: data pages of at most 1,024 rows, `public_port` delta-encoded without a dictionary. Optional manifest field `page_index` (ADR 0012) |
