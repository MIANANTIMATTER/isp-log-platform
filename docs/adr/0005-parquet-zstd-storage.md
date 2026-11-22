# ADR 0005: Parquet + Zstandard storage, path layout, and the catalog as the authority

- **Status:** Proposed (codec level, row-group size and sort order to be benchmarked). Implemented
  in Phase 1 step 1.4; the exact format is `docs/schema/segment-v1.md`.
- **Date:** 2026-11-20

## Context

At 2.88 TB/day raw (scenario A, `docs/capacity-plan.md`) the normalized history must be compressed,
columnar and selectively readable: a CGNAT lookup reads a few columns of a few row groups, never
whole files (spec 1.2, 6, 7). Files must be immutable once published and verifiable later.

## Decision

- Normalized events are stored as **Apache Parquet** files compressed with **Zstandard**
  (level configurable, default 3, to be benchmarked; spec 6.3).
- Typed columns mirror `CanonicalEvent`. IP addresses are stored as `FIXED_LEN_BYTE_ARRAY(16)`
  (IPv4 as IPv4-mapped bytes **in storage only**) plus an `ip_family` column, so equality and range
  predicates are byte comparisons. The text form remains the contract form (ADR 0004).
- Within a segment, rows are sorted by `event_time_utc` (baseline); alternatives such as
  `(public_ip, public_port, event_time_utc)` are benchmarked in Phase 2 (D-09/D-10).
- **Path layout** (spec 6.2); paths are for humans and pruning, not identity:

  ```
  data/tenant=<tenant>/event_type=nat_translation/
      year=YYYY/month=MM/day=DD/hour=HH/window_start=YYYYMMDDTHHmm/
          part-<writer>-<sequence>.parquet
          index-<writer>-<sequence>.idx
  raw/tenant=<tenant>/device=<device>/date=YYYY-MM-DD/...
  quarantine/tenant=<tenant>/date=YYYY-MM-DD/...
  ```

- **The PostgreSQL catalog is authoritative** (ADR 0006): a file is searchable only if the catalog
  says so. Each segment record stores codec/level, schema version, row count, time bounds, size,
  writer and parser versions, and a SHA-256 checksum (spec 6.3, 6.4).
- **Publication protocol** (spec 6.4): write to `storage.inprogress_dir` (same filesystem) ->
  finish writer, flush, fsync -> re-open and validate (readable, row count, time bounds) -> SHA-256
  -> atomic hard link into the partition (a link can never replace an existing file) -> fsync
  directory -> write the manifest the same way -> register in the catalog (ADR 0017). A segment is
  searchable only after that commit. Restart reconciliation handles every intermediate state.
- `event_id` is derived from `ingest_stream` + `ingest_position` and is not stored (ADR 0008).
- Storage is addressed through a URI abstraction (`file://` first) so object storage can be added
  later (Phase 4) without changing the catalog model.

## Alternatives

- **ORC.** Comparable, but weaker Rust ecosystem; DataFusion is Parquet-first.
- **Compressed raw text (zstd) + grep.** Rejected: every search decompresses whole files (spec 1.2).
- **ClickHouse / Elasticsearch / OpenSearch.** Not added by default; only with benchmark evidence
  that Parquet + catalog cannot meet the agreed SLA (spec 14, 17.1). (The Phase 0 prompt says
  "never"; the spec allows it with justification. We follow the spec and note the difference.)
- **One file per window regardless of size.** Rejected: 5 minutes at 2 GB/min is ~10 GB raw; files
  rotate by size (ADR 0007).

## Consequences

- Searches depend on catalog availability; catalog backup is mandatory (spec 11.4) but not
  sufficient: segment data is backed up separately.
- Atomic rename requires `inprogress_dir` on the same filesystem as `data_root` (validated in
  `scripts/validate_configs.py`).
- Compression ratio, CPU cost and query latency must be measured before any capacity claim.
- `tiny-keccak` (CC0-1.0, a public-domain dedication) is allowed as a single-crate exception in
  `deny.toml`. It is used only at compile time through arrow -> ahash -> const-random.

## Update 2026-11-22: raw evidence (D-20)

The owner accepted storing Parquet **without** `raw_message`, with the rsyslog archive compressed per minute
file (Zstd level 6) as the evidence store and `raw_archive_ref` on each row. **The segment format does not change
yet.** `raw_message` stays until exact-byte retrieval is proven (Steps 1.8-1.9), the archive has checksums, backup
and retention (D-08), compression is shown not to slow rsyslog, and the ratios hold on a busy hour. Removing the
column will then be a format change with its own ADR update, version bump and tests. Numbers: `docs/measurements/2026-11-21-real-log-sample.md`.
