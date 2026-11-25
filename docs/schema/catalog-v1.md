# Catalog schema v1

- **Status:** Proposed with ADR 0017; implemented in Phase 1 step 1.5.
- **Source of truth:** `migrations/0001_catalog.sql`, `0002_inventory.sql` and `0003_writer_checkpoints.sql`
  (schema version 3, step 1.9), in the PostgreSQL schema `isp_catalog`.
- **Rule:** the catalog holds metadata only. No log line, subscriber name or per-event address is
  ever stored here. A test checks that no such column exists.

## Tables

| Table | Holds | Key points |
|---|---|---|
| `tenants` | Tenant id, status, retention, config version | Must exist before its segments register |
| `parser_versions` | Parser id, version, vendor, activation state | New versions appear as `observed` |
| `devices` | Device identity, parser, NAT pools, subscriber ranges, clock skew, monitoring settings | Loaded from `devices.yaml`; retired, never deleted |
| `inventory_versions` | Each loaded `config_version`, checksum, who loaded it and when | Append-only |
| `device_audit` | Which device changed, which fields, by whom | Append-only |
| `segments` | One row per Parquet file | See below |
| `segment_ip_ranges` | Min and max address per IP column per segment | 16-byte values, for pruning |
| `segment_input_ranges` | Stream and offset range per segment | Used for replay protection |
| `writer_checkpoints` | Next Kafka offset per writer group, topic and partition | Advanced in the same transaction that registers the segments (ADR 0021) |
| `writer_stream_positions` | Highest committed ingest position per input stream | A row at or below it is a replay, so the writer skips it |
| `users` | Identity only | Credentials arrive in Phase 2 |
| `roles` | `viewer`, `investigator`, `device_admin`, `platform_admin`, `auditor` | Seeded |
| `user_roles` | Role per user, per tenant or global | A null tenant means global |
| `search_audit` | Actor, tenant, criteria, result count, outcome | Append-only |
| `schema_migrations` | Applied migrations and checksums | Not readable by application roles |

`exports` and `retention_jobs` (spec 8) are added by the phases that use them.

## `segments`

| Group | Columns |
|---|---|
| Identity | `segment_id` (server-generated), `tenant_id`, `idempotency_key` |
| Classification | `event_type`, `schema_version`, `segment_format_version` |
| Time | `window_start`, `window_minutes`, `is_late`, `event_time_min_ns`, `event_time_max_ns` |
| File | `relative_path`, `size_bytes`, `row_count`, `row_groups`, `raw_log_bytes`, `sha256` |
| Encoding | `codec`, `zstd_level` |
| Provenance | `writer_id`, `writer_sequence`, `parser_versions` |
| State | `status`, `status_reason`, `status_changed_at`, `registered_at` |

- `relative_path` is relative to `storage.data_root`, so a request can never supply a file path.
- `status` is `published` or `quarantined`. A quarantined row always has a reason:
  `missing_file`, `size_mismatch`, `manifest_mismatch` or `checksum_mismatch`.

## What search can see

Search reads the views `searchable_segments` and `searchable_segment_ip_ranges`, which contain only
`published` segments. `catalog_reader` has no access to the base tables. Every query must still
filter by the caller's tenant (ADR 0010).

A segment with no row for an IP column **must not be pruned by that column**.

`catalog_writer` may read, insert and update the two checkpoint tables, and `catalog_auditor` may read them.
`topic` in both tables is `<name>:<topic id>`, so a recreated topic starts again from offset 0.

Role permissions and the reconciliation rules are in ADR 0017. Operations are in
`docs/runbooks/catalog-reconciliation.md`.
