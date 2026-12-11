# Runbook: `isp-search`

**Purpose:** run and watch `isp-search`, the read-only search service (ADR 0030), and act on its two alerts.

- **What it does:** it answers `isp-api` only, on a Unix socket, and reads the catalog and the Parquet segments.
  It never writes to either.
- **What runs in the background:** the scrub. It checks every searchable segment's whole-file SHA-256 against
  the catalog, in paced passes.
- **Monitoring:** `isp-monitor` reads `/metrics`, `/health` and `/ready` on `search.metrics_listen`
  (`127.0.0.1:9640`).
- **Not deployed yet:** part 2.10 packages it and adds the steps below to Ansible. Until then they are written
  down here for reference.

## 1. Settings

The `search` section of `platform.yaml` (`configs/platform.example.yaml` explains each value). The ones an operator
touches:

| Setting | Default | Meaning |
|---|---|---|
| `socket_path` | `/run/isp-search/search.sock` | The socket, mode 0660, group `isp-search-clients` |
| `allowed_uids` | `[985]` (placeholder) | `isp-api`'s uid; checked from the kernel; never 0 |
| `metrics_listen` | `127.0.0.1:9640` | `/metrics`, `/health`, `/ready` for `isp-monitor`; loopback only |
| `scrub.pause_seconds` | 600 | From one scrub pass's end to the next one's start |
| `scrub.mib_per_second` | 32 | The scrub's hashing rate. Placeholder until the disks are measured (2.10d) |
| `scrub.max_pass_gib` | 64 | Bytes per pass; the next pass resumes where this one stopped |

## 2. Install (part 2.10 does this with Ansible)

```bash
useradd --system --no-create-home --shell /sbin/nologin isp-search
groupadd --system isp-search-clients     # only isp-api's account joins it: the socket's group
groupadd --system isp-data-read          # nobody joins it; isp-search gets it from its unit
# Before the writers' first start, so every new partition directory and segment file inherits the group
# (ADR 0030, owner decision 6). The writer's unit has UMask=0027.
chgrp isp-data-read /data/parquet && chmod 2750 /data/parquet
install -m 0600 -o isp-search /dev/stdin /etc/isp-log-platform/secrets/search-password   # never in git
# As the migration role: a login that may read the two searchable views and nothing else (migration 16).
#   CREATE ROLE isp_search LOGIN PASSWORD '...'; GRANT search_reader TO isp_search;
install -m 0755 isp-search /opt/isp-log-platform/bin/
install -m 0644 deploy/systemd/isp-search.service /etc/systemd/system/
systemctl daemon-reload && systemctl enable --now isp-search
```

**A host whose writers already ran before the group was set:** their partition directories are `0700` and their
segment files `0600`, in the writer's own group. Search cannot read them, and the scrub reports them as `io`
failures. Fix the tree once, as root:

```bash
systemctl stop 'isp-segment-writer@*'      # so no directory is created halfway through; Kafka keeps their input
chgrp -R isp-data-read /data/parquet
find /data/parquet -mindepth 1 \( -name .inprogress -o -name .superseded \) -prune -o -type d -exec chmod 2750 {} +
find /data/parquet -mindepth 1 \( -name .inprogress -o -name .superseded \) -prune -o \
  -type f -name '*.parquet' -exec chmod 0640 {} +
chmod 2750 /data/parquet
# then start the same writer instances again
```

- **What changes:** only the partition directories and published segment files.
- **What stays private:** manifests stay `0600`; `.inprogress` and `.superseded` stay `0700`.

## 3. Check it

```bash
systemctl status isp-search
curl -s http://127.0.0.1:9640/ready                       # "ready", or why not
curl -s http://127.0.0.1:9640/metrics | grep -E '^isp_search_(ready|segments_changed|scrub_(passes|cycles)_total|scrub_failures_total)'
journalctl -u isp-search -o cat | grep '"event":"scrub_pass"' | tail -n 3
```

- **`/ready`** is 200 while the catalog's searchable view can be read and the data root is a directory.
- **Every request on the socket** gets one JSON line in the journal (request id, caller uid, path, status, rows,
  time). The lookup's values are never logged.
- **The scrub** logs one line per pass, and one line per segment it could not confirm (`scrub_failure`, with the
  reason).
- **Restarting is safe at any time.** It keeps nothing on disk: only caches, and the list of changed segments that
  section 5 explains.
- **Stopping:** `systemctl stop` sends SIGTERM. It stops taking connections at once, and the scrub stops within one
  hashed chunk.

## 4. Alert `SearchDown` (warning)

`isp-search` has not answered `/ready` with 200 for 120 s. Ingestion is not affected.

Lookups meanwhile get a 503 error or an answer marked incomplete, never a plain "no results".

1. `curl -s http://127.0.0.1:9640/ready` says why: the catalog cannot be reached, or the data root is not a
   readable directory.
2. Catalog: check PostgreSQL and the `isp_search` login (its password file, the `search_reader` grant).
3. Data root: `findmnt /data/parquet`; `ls -ld /data/parquet` must show group `isp-data-read` and mode
   `drwxr-s---`.
4. `journalctl -u isp-search -n 50` for start errors (a socket path in use, an invalid `search` section).

## 5. Alert `SegmentsChanged` (critical)

The scrub found one or more segments whose whole file no longer matches the catalog's SHA-256, while their size
and footer still do. This is ADR 0030, owner decision 5.

**What search does meanwhile:**
- `isp-search` no longer opens those segments.
- Every answer that would need one says `segment_unavailable` and lists it with `checksum_differs`.
- The other segments still answer.
- This lasts until `isp-search` restarts.

**Treat it as an evidence incident:** the file may have been damaged or altered. Delete nothing.

1. **Which segments:**
   `journalctl -u isp-search -o cat | grep '"event":"segment_changed"'` gives each segment's id and path.
   `isp_search_segments_changed` on `/metrics` gives how many.
2. **Why:**
   - disk errors: `dmesg`, `smartctl`;
   - a restore or a copy into `/data/parquet`;
   - anyone who wrote there (only `isp-writer` should).

   Keep the changed file as it is for the investigation.
3. **Take the segments out of search in the catalog**, so no process reads them, a restarted one included. With
   the data volume mounted (`findmnt /data/parquet`), run a report first, then apply it
   (`docs/runbooks/catalog-reconciliation.md`, sections 4 and 5):
   ```bash
   nice -n 19 ionice -c 3 isp-catalog reconcile --config /etc/isp-log-platform/platform.yaml --verify-checksums
   nice -n 19 ionice -c 3 isp-catalog reconcile --config /etc/isp-log-platform/platform.yaml --verify-checksums --apply
   ```
   - These re-hash every segment, so they are slow on a large archive.
   - The report must show the same segments as `checksum_mismatch`.
   - `--apply` moves them out of search and never deletes a file or a row.
   - If more than 16 segments would leave search, it refuses. Raise the limit with `--max-quarantine <n>` only
     when you know the damage is real.
4. **Restore the file from backup** if one exists.
   - The next `reconcile --apply` returns it to search once it verifies again (finding `recoverable`).
   - Without a backup, the rows stay out of search, and the incident record says which windows are affected.
5. **Restart search:** `systemctl restart isp-search`.
   - This clears what the process remembered, and the alert resolves.
   - A segment still changed and still in the catalog's searchable view is found again by the next scrub pass,
     and the alert fires again.

## 6. Metrics

Section 4 of `docs/runbooks/metrics.md` lists every `isp_search_*` series.
