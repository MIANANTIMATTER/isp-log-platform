# Runbook: ingest worker and segment writer

**Purpose:** turn `raw.syslog` into searchable segments without losing, duplicating or silently dropping
anything. Design and test numbers are in [ADR 0021](../adr/0021-ingest-worker-and-segment-writer-service.md).

**Who:** a platform administrator with root on the log server.

> **Nothing here has been applied to production.** Rehearse it on the pilot VM first (Step 1.12). The
> systemd units have not run under systemd yet. Laptop throughput numbers are not server numbers.

## 1. How it works

```text
raw.syslog --> isp-ingest-worker --> normalized.events --> isp-segment-writer@N --> Parquet + catalog
                     |          (one Kafka transaction)          (one PostgreSQL transaction)
                     +--------> quarantine.events (original bytes + reason)
```

- **The worker** re-resolves identity from the inventory, then runs admission and the parser. It drops a
  record only when its exact ingest id was already accepted. Output and offsets commit together.
- **Each writer shard** owns fixed partitions (`p mod writer_shards`). Every `checkpoint_seconds` it
  publishes its open files, then registers them and its offsets in one catalog transaction. A file is
  searchable only after that commit.
- **Nothing is deleted.** Work that a crash left uncommitted is moved to `<data_root>/.superseded/` and
  replayed from Kafka.

## 2. Install

```bash
useradd --system --no-create-home --shell /sbin/nologin isp-worker
useradd --system --no-create-home --shell /sbin/nologin isp-writer
install -d -m 0700 -o isp-writer -g isp-writer /data/parquet
install -m 0755 isp-ingest-worker isp-segment-writer /opt/isp-log-platform/bin/

# platform.yaml needs the worker and writer_service sections (configs/platform.example.yaml).
# Catalog migration 3 adds the writer's checkpoint tables. Migration 10 adds each segment's receive-time
# bounds for range reconciliation (ADR 0024); older segments keep NULL and are read in full. Run it as the
# migration role.
/opt/isp-log-platform/bin/isp-catalog migrate --config /etc/isp-log-platform/platform.yaml \
  --user <migration-role> --password-file <its-password-file>

install -m 0644 deploy/systemd/isp-ingest-worker.service deploy/systemd/isp-segment-writer@.service \
  /etc/systemd/system/
systemctl daemon-reload
systemctl enable --now isp-ingest-worker
for shard in 0 1 2 3; do systemctl enable --now isp-segment-writer@$shard; done   # segments.writer_shards
```

**The durable quarantine store** (ADR 0023) keeps `quarantine.events` beyond Kafka's 168 hours:

```bash
install -d -m 0700 -o isp-writer -g isp-writer /data/quarantine        # storage.quarantine_root
# Catalog migration 8 adds its tables. platform.yaml needs the quarantine_store section.
install -m 0644 deploy/systemd/isp-quarantine-store.service /etc/systemd/system/
systemctl daemon-reload && systemctl enable --now isp-quarantine-store
```

The writer logs in as the `catalog.user` role, a member of `catalog_writer` (ADR 0017). The tenants must
already be in the catalog (`isp-catalog load-inventory`), or registration refuses the segment.

## 3. Stop and restart

`systemctl stop` sends SIGTERM. The worker commits its current batch. The writer runs a final checkpoint.
Both are safe to kill at any point: a killed worker leaves an aborted transaction, and a killed writer
leaves uncommitted files that the next start moves aside.

## 4. Check that it is healthy

```bash
curl -s http://127.0.0.1:9599/metrics | grep -E '^isp_worker_(records|events|quarantined|repeated_ids|session_failures)'
curl -s http://127.0.0.1:9610/metrics | grep -E '^isp_writer_(rows_committed|checkpoints|session_failures|disk_pause)'
```

Shard N exposes metrics on port `9610 + N`. Each service also answers `/health` and `/ready`:

```bash
curl -s http://127.0.0.1:9599/ready   # worker: "ready", or why not
curl -s http://127.0.0.1:9610/ready   # writer shard 0
```

Every metric, and what readiness means for each service, is in [the metrics reference](metrics.md).

## 5. Reconcile

```bash
/opt/isp-log-platform/bin/isp-segment-writer reconcile \
  --config /etc/isp-log-platform/platform.yaml --inventory /etc/isp-log-platform/devices.yaml \
  --input <log-archive>/YYYY/MM/DD/HH --rsyslog-stats /var/log/isp-forward/rsyslog-stats.log \
  --require-reconciled
```

| Field | Meaning | Must be |
|---|---|---|
| `repeated_id_copies` | Raw records that repeat an ingest id, dropped by the worker | Any |
| `without_output` | Records not yet processed | 0 once drained |
| `with_multiple_outputs` | Records written twice | **0** |
| `parsed_not_in_segment` | Parsed records not yet searchable | 0 once drained |
| `parsed_in_multiple_rows` | Parsed records stored twice | **0** |
| `archive_unexplained` | `archive_lines - parsed - quarantined - counted_discards - still_queued` | **0** |
| `quarantine_by_reason` | Quarantined records per reason | Review |
| `quarantine_stored` | Quarantined records of these topics in the durable store | Any |
| `quarantine_only_in_store` | Stored records whose Kafka copy has expired. They count as quarantined, so the archive still adds up | Any |
| `quarantine_not_stored` | Records in `quarantine.events` the store has not written yet | 0 once the store has caught up |
| `replayed` | Distinct replays of stored quarantine records. Each replaces its original's quarantine record in `archive_unexplained` | Any |

It compares the **whole** topics and holds at most 20 million raw records, so it suits test runs and short
windows. It is read-only. For a time range, also after Kafka retention has removed it, use range
reconciliation from the archive, the segments and the quarantine store (ADR 0024; the command arrives in Step
1.10e2).

### Quarantine, for admins only (ADR 0023)

```bash
C=/etc/isp-log-platform/platform.yaml
isp-catalog quarantine-list --config $C --user <admin role> --password-file <its file>   # counts only
isp-catalog quarantine-export --config $C --user <admin role> --password-file <its file> \
  --reason NO_PARSER --device <id> --limit 100 --out /root/quarantine-sample.jsonl
```

- **The listing** shows records and files, the oldest and newest receive time, and counts by reason, by
  device, and by reason and device. It never shows content.
- **The export** writes at most 1,000 records to a new file of mode 0600, as JSON lines. The exact original
  bytes are in base64. Each quarantine file is verified against its checksum first. These are real log lines:
  keep the file on the server, and never put it in a repository, a ticket or a report.
- **Access:** both commands need an admin role (`catalog_admin`). The search role, `catalog_reader`, cannot read
  quarantine at all.

### Replay quarantined lines after a fix (ADR 0023)

After a parser is added or the inventory is corrected, replay the stored originals of the reason it fixes:

```bash
/opt/isp-log-platform/bin/isp-segment-writer quarantine-replay --config /etc/isp-log-platform/platform.yaml \
  --reason UNKNOWN_DEVICE [--device <id>] --limit 10000 --actor <your name>
```

- **Replayable reasons:**
  - `NO_PARSER`, `UNKNOWN_DEVICE` and `DEVICE_DISABLED`;
  - `DEVICE_IDENTITY_MISMATCH` and `UNSUPPORTED_FORMAT`;
  - `AMBIGUOUS_TIMESTAMP`, `NAT_POOL_MISMATCH` and `CLOCK_SKEW`.

  Damaged input would only be quarantined again, so it is refused.
- **Exactly once.** Each line goes through the worker again and ends exactly once: a Parquet row if it now
  parses, or a new quarantine record with its current reason. Originals stay in the store, marked replayed.
- **Resumable.** A run that stops part-way leaves unsent claims, and the next run sends them first.
- **Skipped:** originals with only their first bytes stored, until D-08, and originals without an ingest id.
  Both are counted.
- **Bounded:** at most 100,000 per run, in batches of 1,000. The run prints counts only.

## 6. Prove exact-byte retrieval (D-20)

```bash
/opt/isp-log-platform/bin/isp-segment-writer verify-raw --config /etc/isp-log-platform/platform.yaml \
  --archive-root <log-archive> --sample 20000 --require-pass
```

For each sampled row it follows `raw_archive_ref` to the archive minute file, or the minute before or after,
and compares the exact bytes with `raw_message`. It reads the archive only and prints counts. **Do not remove
`raw_message` from the rows** until all four D-20 conditions pass.

## 7. When something goes wrong

| Situation | What happens | What to do |
|---|---|---|
| Worker crash | The transaction aborts. A restart resumes at the committed offsets | Nothing. Check `isp_worker_session_failures_total` |
| Worker log says a Kafka call "has not returned ... after its deadline; exiting" | The watchdog ended the worker because the Kafka client blocked (D-39). systemd starts it again, and it resumes at the committed offsets | Nothing, unless it repeats. Then check Kafka |
| Writer crash | Uncommitted files move to `.superseded/<run>/` at the next start | Nothing. Review `.superseded/` and remove it only by an owner decision |
| Kafka down | Both services retry. Nothing is committed | Fix Kafka |
| PostgreSQL down | The writer stops committing and retries. Nothing becomes searchable | Fix PostgreSQL |
| Free space below `min_free_space_percent` | The writer stops reading. Kafka keeps the input | Free space before Kafka retention (24 h) runs out |
| The writer logs an offset out of range | Kafka has already deleted input the writer has not stored. **It never skips silently** | Escalate. Backfill from the archive (Step 1.10) |
| `with_multiple_outputs` or `parsed_in_multiple_rows` above 0 | A copy got through | Keep the evidence and raise it as an incident |
| Quarantine store crash | The next start moves its unregistered files to `/data/quarantine/.superseded/<run>/` and reads their records again | Nothing. Review `.superseded/` and remove it only by an owner decision |
| Quarantine store down | `quarantine.events` keeps the records for 168 hours. The `QuarantineStoreDown` alert fires after 5 minutes | Start it before the 168 hours run out. If its offset has expired, it stops and reports. It never skips |

## 8. Roll back

```bash
systemctl disable --now isp-ingest-worker 'isp-segment-writer@*'
```

The forward keeps writing to `raw.syslog`, and Kafka keeps 24 hours. Published segments, the catalog and
`.superseded/` stay as they are. Migration 3 only adds tables. Segment format v2 files need v2-aware
binaries to verify them, so keep those binaries.

## 9. What to watch

| Signal | Action |
|---|---|
| `isp_worker_session_failures_total` or `isp_writer_session_failures_total` rising | Check the service log, Kafka and PostgreSQL |
| `isp_worker_repeated_ids_total` rising steadily | The forward is retrying often. Check `isp-forward` |
| `isp_worker_forgotten_ids_total` above 0 | The id memory is full. A late retry could pass unnoticed, but reconciliation still finds it |
| `isp_writer_disk_pause_seconds_total` rising | Disk is low. Act before Kafka retention runs out |
| `isp_writer_replay_overlap_rows_total` rising | Input is being replayed. Expected only after a reset or replay |
| `isp_writer_invalid_records_total` above 0 | A record in `normalized.events` was not a valid event. It is in quarantine. Investigate |
| Consumer lag near 24 hours | Data loss is close (Step 1.10 alert) |
| `isp_quarantine_store_repeats_total` rising | The same records were read again: a second worker group, or a lost commit answer. They are stored once |
| `isp_quarantine_store_undecodable_total` above 0 | A record in `quarantine.events` was not a quarantine record. Its bytes are stored under the reason `UNSPECIFIED`. Investigate |
| `isp_quarantine_store_disk_pause_seconds_total` rising | `/data/quarantine` is low. The store waits, and Kafka keeps the records for 168 hours |
