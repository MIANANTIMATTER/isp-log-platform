# Runbook: PostgreSQL catalog and reconciliation

**Purpose:** set up the catalog, check that disk and catalog agree, and recover after a crash.

**Who:** a platform administrator. **Safety:** `isp-catalog` never deletes a file or a catalog row.
Reconciliation changes nothing unless you pass `--apply`.

## 1. First-time setup

Run as the PostgreSQL superuser. `\password` prompts for the password, so it never appears in a
file or in shell history.

```sql
CREATE ROLE isp_log_migrator LOGIN CREATEROLE;
\password isp_log_migrator
CREATE DATABASE isp_log_catalog OWNER isp_log_migrator;
```

Put that password in a file readable only by the admin, then apply the schema. The password file
must have no access for "other" users.

```bash
isp-catalog migrate --config /etc/isp-log-platform/platform.yaml \
  --user isp_log_migrator --password-file /etc/isp-log-platform/secrets/migrator-password
```

The migration creates the group roles. Now create the login the platform uses:

```sql
CREATE ROLE isp_log_writer LOGIN;
\password isp_log_writer
GRANT catalog_writer TO isp_log_writer;
```

Store that password at the `catalog.password_file` path in `platform.yaml`, then add the tenant:

```bash
isp-catalog add-tenant --config /etc/isp-log-platform/platform.yaml --tenant <tenant-id> \
  --user isp_log_migrator --password-file /etc/isp-log-platform/secrets/migrator-password
```

## 2. Reconcile at startup

Run this **before starting the writers**.

```bash
isp-catalog reconcile --config /etc/isp-log-platform/platform.yaml
```

| Exit code | Meaning |
|---|---|
| 0 | Disk and catalog agree, or everything found was handled |
| 1 | I/O or database error |
| 2 | Usage or configuration error |
| 3 | Findings need attention |
| 4 | Refused, to protect evidence |
| 5 | Invalid segment or migration |

## 3. What the findings mean

| Finding | Meaning | What to do |
|---|---|---|
| `unregistered` | Published and verified, but the catalog commit never happened | `--apply` registers it |
| `uncommitted_checkpoint` | Published by `isp-segment-writer`, whose checkpoint never committed. Its rows are replayed | Never registered. The writer moves it to `.superseded/` at its next start (ADR 0021) |
| `temp_file` | A write was interrupted. Never searchable | Keep it. Review before any manual cleanup |
| `orphan_parquet` | A crash before the manifest. Never searchable | Keep it. The input is replayed |
| `manifest_without_file` | The data file is gone | Investigate the disk |
| `invalid_segment` | Failed verification, so it was not registered | Investigate. Restore from backup if possible |
| `duplicate_input_range` | The same input is already catalogued | Keep it. It stays out of search |
| `missing_file` | A catalogued file is gone | Check mounts first, then restore it |
| `size_mismatch`, `manifest_mismatch`, `checksum_mismatch` | A file was damaged or altered | Treat as an evidence incident. Restore from backup |
| `still_quarantined` | Still damaged | Restore from backup |
| `recoverable` | A quarantined file verifies again | `--apply` returns it to search |

## 4. Apply

**Check that the data volume is mounted first** (`findmnt <data-root>`), then:

```bash
isp-catalog reconcile --config /etc/isp-log-platform/platform.yaml --apply
```

- If the catalog has segments but the data root has none, it refuses and changes nothing.
- If more than 16 segments would leave search, it refuses. Investigate first. Raise the limit with
  `--max-quarantine <n>` only when you know the loss is real.

## 5. Deep verification

A normal run compares file presence, size and manifest. To re-hash every file, for example after a
disk fault or a restore:

```bash
nice -n 19 ionice -c 3 isp-catalog reconcile --config /etc/isp-log-platform/platform.yaml --verify-checksums
```

This reads all segment data, so run it at a quiet time.

## 6. Development

```bash
make dev-up            # pinned PostgreSQL on 127.0.0.1:55432
make test-integration  # catalog tests against it
make dev-down          # stop it and keep its data
```

## Rollback

Nothing is deployed to production in this step. Migrations are forward-only: to undo one in
production, restore the catalog from a backup. Writers run without the catalog, and any segments
they publish can be registered later with `--apply`.
