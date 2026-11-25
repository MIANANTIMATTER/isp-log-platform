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

Partition values are in UTC. Files and directories are private (`0600` and `0700`).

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

Compression is Zstandard (default level 3). Page-level statistics are enabled. `raw_message` and
`ingest_position` skip dictionary encoding, and `ingest_position` uses delta encoding.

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

## 6. Version history

| Version | Step | Change |
|---|---|---|
| 1 | 1.4 | First layout. Rows sorted by `event_time_utc` |
| 2 | 1.9 | Rows sorted by `public_ip`, `public_port`, `protocol`, `event_time_utc`. Manifest field `checkpointed`. `.superseded/` (ADR 0021) |
