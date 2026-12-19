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
| `users` | Identity only | Credentials are in `isp_auth` (migration 18, below) |
| `roles` | `viewer`, `investigator`, `device_admin`, `platform_admin`, `auditor` | Seeded |
| `user_roles` | Role per user, per tenant or global | A null tenant means global |
| `search_audit` | Actor, tenant, criteria, result count, outcome | Append-only, never written; no role may use it since migration 20, whose `isp_audit.events` (below) is the audit |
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
- **A segment's events span less than its window** (migration 13, part 2.1a):
  `event_time_max_ns - event_time_min_ns < window_minutes × 60 s`.
  - The writer and the reconciler already refuse a segment with a row outside its window. The catalog now refuses
    one as well, even from `catalog_writer`.
  - Search relies on it. Windows are at most 15 minutes, so a segment that overlaps a window `[from, to]` has
    `event_time_min_ns` in `[from - 15 min, to]`, and pruning bounds the index scan on both sides.

## What search can see

Search reads the views `searchable_segments` and `searchable_segment_ip_ranges`, which contain only
`published` segments. `catalog_reader` has no access to the base tables. `isp-search` logs in as a member of
`search_reader` (migration 16), which may only read these two views. Every query must still filter by the caller's
tenant (ADR 0010).

A segment with no row for an IP column **must not be pruned by that column**. Search prunes by `public_ip` this way
(part 2.3b1): a segment whose catalogued range cannot hold the address is left out, and one with no range is kept.

**Pruning** (`crates/search-core`, part 2.1a) lists the segments of the caller's tenants and event types whose event
times overlap a window, both ends inclusive.
- **Snapshot:** the list comes from one read-only `REPEATABLE READ` snapshot, and its time is returned. A segment
  registered after it is in no part of that answer.
- **Too many matches:** more than the caller's limit is an error (`TooManySegments`), never a shorter list.
- **The self-test tenant** (`_selftest`) is refused as a request and is not in the views.
- **The index used** is `segments_search_idx`, bounded on `event_time_min_ns` from both sides; a test proves it with
  EXPLAIN.
  - Measured on 77,760 synthetic catalog rows (3 tenants, 90 days of 5-minute segments), one hour on day 60:
    5 buffer blocks.
  - The same index without the lower bound reads 156 blocks, the tenant's whole history before the window.

**Opening a pruned segment** (part 2.1b): before a file is read, its path is resolved below `storage.data_root`, and
its size and Parquet footer are checked against this row: tenant, event type, window, late flag, versions, rows, row
groups, event-time bounds and codec. See `docs/schema/segment-v1.md`, section 5a. A row that disagrees with its file
makes that segment unavailable. The search reports it and never reads that file.

## What `isp-api` can see

`isp-api` logs in as `isp_api`, a member of the two group roles of migration 17 (ADR 0031, decision 11):
`api_reader` reads the searchable views, `tenants`, `devices`, `inventory_versions`, `device_audit` and the
`isp_monitor` tables, and `api_identity` reads and creates `users`, changes only their `status`, and reads `roles`
and `user_roles`. From migration 18, `api_identity` also has the accounts' rows in `isp_auth` (below), and from
migration 20 it may call `isp_audit.append` and nothing else in `isp_audit`. Neither reads segment rows, quarantine
contents, checkpoints, `search_audit` or the audit, and neither writes anything else. A third group role,
`audit_reader` (migration 20), may only read `isp_audit.events`; from part 2.5b4a `isp_api` is a member of it too,
for the chain head it writes to the system log every hour, and `/ready` checks it. Search results come only from
`isp-search` (ADR 0030).

## Accounts: `isp_auth`

Migration 18 (part 2.4b2, ADR 0031 decisions 1, 3, 4 and 6) adds the schema `isp_auth`, and migration 19 (part
2.4b3a, decisions 7 and 11) its sessions. Only `api_identity` may use it.

| Table | Holds | Key points |
|---|---|---|
| `credentials` | One row per account with a password, or about to set one: an Argon2id PHC string, whether it must be changed, when it was set | The hash is `NULL` until the first password and after a recovery. Its form is checked: Argon2id version 19 only, at most 6 digits of memory, a 22- to 86-character salt and a 43- to 86-character hash. `totp_secret` stays `NULL` until MFA is built |
| `one_time_tokens` | The SHA-256 of each one-time token, its account, its purpose (`bootstrap`, `recover`, `reset`), when it was made, ends and ended | The token itself is shown once and never stored. A token is good for at most 30 minutes, and `ended_at` is set when it is used or replaced |
| `sessions` (migration 19) | The SHA-256 of each session's cookie token, its account and state (`active`, `password_change`, `pending_second_factor`), its CSRF secret, the client address, when it started and was last used, its idle and absolute expiry, when and why it ended | The token itself is only in the cookie. The idle expiry never passes the absolute one, which is at most 24 hours after the start. A new state is a new session with a new id, so state, account and absolute expiry never change. End reasons: `logout`, `replaced`, `limit`, `password_changed`, `recovered`, `disabled` |

- **What `api_identity` may do here:**
  - read and add rows in all three tables;
  - change only a password's columns and `updated_at`, only a token's `ended_at`, and only a session's last use,
    idle expiry and end;
  - delete only sessions (old ones are removed), and assign no role. A test lists every privilege it holds.
- **Sessions take turns:** every transaction that starts or ends several sessions (a login, a password change, a
  recovery) first takes advisory lock 7464321005, so the per-user limit and the platform's cap hold when logins
  come at once (`services/api-go/internal/sessions`).
- **The first `platform_admin`** comes only from the function `isp_auth.bootstrap_admin`. Only `api_identity` may call
  it, and it runs with its owner's rights.
  - **What it makes:** an active account with the role for every tenant, a credentials row without a password, and a
    `bootstrap` token.
  - **When it refuses:** while any active `platform_admin` exists (SQLSTATE `ISA01`).
  - **Two calls at once** take turns on advisory lock 7464321004, so only one makes an admin.
  - It is called by `isp-api bootstrap-admin` (`docs/runbooks/accounts.md`).

## The audit: `isp_audit`

Migration 20 (part 2.5a1, ADR 0031 decision 12) adds the schema `isp_audit` and its one table, `events`.

- **A row** is one audited action from a fixed list: who (the account, or for a failed login the name tried), the
  tenant, the request, the case reason and reference of a search or an export, its criteria, the outcome, the result
  count and the client's address. Criteria hold the query's values, so only an auditor reads them.
- **A hash chain:** each row's `hash` is SHA-256 of the row before's hash and the row's own encoding, so a row changed
  or removed afterwards is found by `isp-api audit verify` (`docs/runbooks/audit.md`), as long as the rows after it
  were left as they were.
- **The only way in** is `isp_audit.append`, which runs with its owner's rights and takes advisory lock 7464321006.
  `prev_hash` is unique, so the chain cannot fork.
- **Never changed:** triggers refuse `UPDATE`, `DELETE` and `TRUNCATE` for everyone, the owner included while they
  are on, and nothing removes rows.
- **No key:** the table's owner, with the triggers off, or a superuser can change a row and recompute every later
  hash, and the chain still verifies. The heads kept elsewhere show it: `isp-api audit verify --heads` (part 2.5b4b).
- **Who may use it:** `api_identity` only calls `append`; `audit_reader` only reads `events`.

## Checkpoints

`catalog_writer` may read, insert and update the two checkpoint tables, and `catalog_auditor` may read them.
`topic` in both tables is `<name>:<topic id>`, so a recreated topic starts again from offset 0.

Role permissions and the reconciliation rules are in ADR 0017. Operations are in
`docs/runbooks/catalog-reconciliation.md`.
