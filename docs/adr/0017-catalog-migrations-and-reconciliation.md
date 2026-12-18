# ADR 0017: Catalog migrations, registration and reconciliation

- **Status:** Proposed (implemented in Phase 1 step 1.5)
- **Date:** 2026-11-22

## Context

ADR 0006 makes PostgreSQL the authority on what is searchable and left the migration tool open.
Step 1.5 must register segments after publication and reconcile disk and catalog at startup,
without ever deleting evidence. A crash can fall between "file published" and "catalog committed",
and on a single server an unmounted volume looks exactly like every file having vanished.

## Decision

**Client.** The synchronous `postgres` crate (0.19.14) with parameterized SQL only. Connections are
limited to loopback with `sslmode: disable`. Any other host is refused until TLS is implemented, so
a password can never cross a network unencrypted.

**Migrations.** A small built-in runner applies the numbered files in `migrations/`, embedded in the
binary. All pending files apply in one transaction under an advisory lock. Each applied file's
SHA-256 is recorded. The runner refuses to continue if an applied file changed or the database is
newer than the binary. Migrations are forward-only.

**Roles.** The migration creates four `NOLOGIN` group roles. Login roles and passwords are created
at deployment and are never in a migration.

| Group role | Can | Cannot |
|---|---|---|
| `catalog_writer` | Register segments, change segment status | Delete or rewrite a segment, read audit |
| `catalog_reader` | Read only searchable views; until migration 20, append to `search_audit` | Read base tables |
| `search_reader` (migration 16, ADR 0030) | Read only the two searchable views; `isp-search`'s role | Read base tables, read or append audit, write anything |
| `api_reader` (migration 17, ADR 0031) | Read the searchable views, the inventory and its history, and `isp_monitor`; for `isp-api` | Read segment rows, quarantine, checkpoints or audit, write anything |
| `api_identity` (migrations 17 to 20, ADR 0031) | Read and create users, change a user's status, read roles and assignments; read and add credentials and one-time tokens, change a password's columns and end a token; call `isp_auth.bootstrap_admin`; read, add and delete sessions, and change only their use, idle expiry and end; call `isp_audit.append`; for `isp-api` | Rename or delete a user, assign roles, delete or rewrite credentials or tokens, change a session's account, state or absolute expiry, read anything else |
| `catalog_admin` | Manage tenants, devices, parsers, users | Delete, read audit |
| `catalog_auditor` | Read identity and the operational tables (inventory, checkpoints, quarantine, `isp_monitor`); until migration 20, `search_audit` | Change anything |
| `audit_reader` (migration 20, ADR 0031) | Read `isp_audit.events`: the auditor's pages, `isp-api audit verify`, the chain head | Write anything, read anything else |

`search_audit` is append-only, enforced by triggers that also apply to its owner. Nothing ever wrote to it, and
migration 20 took its grants away: the audit is `isp_audit.events`, a hash chain that only `isp_audit.append` adds
to (ADR 0031, decision 12; `docs/schema/catalog-v1.md`).

**Registration.** `SegmentWriter` calls a `PublishSink` after the manifest is durable. `CatalogSink`
commits the segment, its IP ranges and its input ranges in one transaction per segment, never per
event. If this fails, the writer stops and the segment stays on disk, unsearchable, until
reconciliation registers it.

**Idempotency (ADR 0008).** Each row has a key derived from tenant, event type, window, late flag,
writer and exact input ranges. Publishing the same input again is a no-op and cannot double-count.

**IP ranges.** Exact per-file ranges come from the Parquet footer. A missing range means "cannot
prune", never "this file has no such address".

**Reconciliation** never deletes a file or a catalog row, and only reports unless `--apply` is given.

| Finding | With `--apply` |
|---|---|
| Temp file, orphan Parquet, manifest without file, invalid segment | Report only |
| Published but uncatalogued, and fully verified | Register |
| Same input as a catalogued segment | Report, do not register |
| Catalogued, but missing or mismatched | Move out of search, keep the row |
| Quarantined, and verifies again | Return to search |

Two guards protect against an unmounted or damaged volume. If the catalog has segments but the data
root holds no manifests, nothing is changed. If more segments than `--max-quarantine` (default 16)
would leave search, nothing is changed. A read error never quarantines a segment.

## Alternatives

- **A migration tool such as refinery or sqlx.** Adds a dependency tree for about 80 lines of logic.
- **Delete orphans at startup.** Rejected: it destroys evidence after a misdiagnosis.
- **Hash every file at each startup.** Too slow at 90 days of data, so it is the explicit
  `--verify-checksums` option.
- **Have the catalog crate called directly by the writer.** Rejected: it would tie the storage
  library to PostgreSQL. The sink keeps the writer testable without a database.

## Consequences

- PostgreSQL availability gates searchability, while data already published stays safe on disk.
- Reconciliation assumes writers are stopped. Run it at startup, before the writers.
- **Known limit, for Step 1.9:** the key catches an identical replay. A replay that splits the same
  offsets into different files would not match it, so the ingest worker must commit offsets only
  after registration and must detect overlapping ranges. **Resolved by ADR 0021:** the segment writer
  commits its offsets in the transaction that registers its segments, skips replayed rows by position,
  and reconciliation never registers a segment from an uncommitted checkpoint.
- TLS to a remote PostgreSQL is not implemented. It is not needed on the single server (ADR 0014).
