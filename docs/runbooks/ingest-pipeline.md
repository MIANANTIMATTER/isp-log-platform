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
# With isp-search (part 2.10): the root instead becomes isp-writer:isp-data-read, mode 2750, before the writers'
# first start, so isp-search reads the published segments (docs/runbooks/search.md, section 2).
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
reconciliation.

### Reconcile a time range (ADR 0024)

```bash
/opt/isp-log-platform/bin/isp-segment-writer reconcile-range \
  --config /etc/isp-log-platform/platform.yaml \
  --from 2026-11-19T00:00 --to 2026-11-19T01:00 \
  --archive-root <log-archive> --rsyslog-stats /var/log/isp-forward/rsyslog-stats.log \
  --require-reconciled
```

- `--from` and `--to` are minutes in `worker.archive_timezone`; `--to` is exclusive. At most 31 days.
- It reads the archive minute files, the published segments, the quarantine store and its replay claims, and
  from Kafka only what is still queued. A range older than Kafka retention still reconciles.
- It holds one minute and its two neighbours at a time: at most 20 million lines and 20 million outputs per
  minute (4 GB/min is about 14.6 million), and 20 million queued records in all. Past a limit it stops with an
  error instead of guessing.
- Read-only. Counts only, never log content. Exit code 4 with `--require-reconciled` when it does not
  reconcile.

| Field | Meaning | Must be |
|---|---|---|
| `archive_lines` | Lines in the range's minute files | Any |
| `parsed`, `quarantined`, `still_queued` | Lines matched to a segment row, a stored quarantine record, or a record still in Kafka | Any |
| `missing_lines` | Lines with no output | Covered by discards |
| `extra_outputs` | Outputs of the range with no line: a line stored twice, or a row whose line is not in the archive | **0** |
| `counted_discards` | rsyslog's forward discards over the range. Empty when the statistics file does not cover the range: never assumed 0 | Review |
| `discards_at_edges` | Discards in the 10-second statistics intervals across the range's edges, which may belong just outside it | Review |
| `forward_queue_lines`, `forward_queue_counted` | rsyslog's forward queue at its latest sample, counted only for a range that reaches that minute | 0 once drained |
| `archive_unexplained` | `missing_lines - counted_discards - forward queue` | **0** |
| `long_lines`, `outputs_without_reference` | Lines above the Kafka message limit and truncated records; matched by count, not by hash | Any |
| `replayed_originals` | Stored records replaced by their replay; the replay's output counts instead | Any |
| `unsent_replay_claims` | Replays not yet confirmed. Run `quarantine-replay` again first | **0** |
| `segments_without_bounds` | Segments registered before migration 10, read in full for every minute | 0 for new data |

- **Exact results need a caught-up pipeline.** While it lags, `still_queued` may include forward retries that
  the worker will drop, which show as `extra_outputs`. Reconcile a range again once lag is 0.
- A line is matched in its own minute or the next or previous one, because rsyslog chooses the file when it
  writes. The minutes just outside the range are read only for that.
- A range across a change of the archive timezone's offset (daylight saving) is refused; split it there.
- `counted_discards` is empty when the statistics file has no sample at or before the range's start, for
  example after an rsyslog restart or a log rotation inside the range. With `missing_lines` 0 the range still
  reconciles. Otherwise check rsyslog's own logs for that time; the command never assumes 0 discards.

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
and compares the exact bytes with `raw_message`. It reads the archive only and prints counts. `--event-type nat_session`
samples only that event type's rows (the BNG check on the pilot, `docs/runbooks/deploy.md`). **Do not remove
`raw_message` from the rows** until all four D-20 conditions pass.

## 7. When something goes wrong

| Situation | What happens | What to do |
|---|---|---|
| Worker crash | The transaction aborts. A restart resumes at the committed offsets | Nothing. Check `isp_worker_session_failures_total` |
| Worker log says a Kafka call "has not returned ... after its deadline; exiting" | The watchdog ended the worker because the Kafka client blocked (D-39). systemd starts it again, and it resumes at the committed offsets | Nothing, unless it repeats. Then check Kafka |
| Writer crash | Uncommitted files move to `.superseded/<run>/` at the next start | Nothing. Review `.superseded/` and remove it only by an owner decision |
| Kafka down | Both services retry. Nothing is committed | Fix Kafka |
| **`OffsetsUnstable`**: the worker log repeats `seed: committed_offsets: ... OperationTimedOut` every ~32 s, and `isp_worker_committed_offsets_failing_seconds` keeps rising | After a hard Kafka crash, a transaction's offset commit was left unstable in Kafka. The worker reads only stable offsets, so it waits, and **restarting the worker does not help** (shown 2 Dec 2026, ADR 0021). Nothing is lost: the records wait in `raw.syslog` within its retention | See **Stuck committed offsets** below. **Do not abort the Kafka transaction except as a last resort** |
| PostgreSQL down | The writer stops committing and retries. Nothing becomes searchable | Fix PostgreSQL |
| Free space below `min_free_space_percent` | The writer stops reading. Kafka keeps the input | Free space before Kafka retention (24 h) runs out |
| The writer logs an offset out of range | Kafka has already deleted input the writer has not stored. **It never skips silently** | Escalate. Backfill from the archive (Step 1.10) |
| `with_multiple_outputs` or `parsed_in_multiple_rows` above 0 | A copy got through | Keep the evidence and raise it as an incident |
| Quarantine store crash | The next start moves its unregistered files to `/data/quarantine/.superseded/<run>/` and reads their records again | Nothing. Review `.superseded/` and remove it only by an owner decision |
| Quarantine store down | `quarantine.events` keeps the records for 168 hours. The `QuarantineStoreDown` alert fires after 5 minutes | Start it before the 168 hours run out. If its offset has expired, it stops and reports. It never skips |
| Quarantine store's session failures keep rising, and its lag grows | The catalog refuses a record, so the store retries that batch and never skips it (ADR 0023, note from 1.11a1). Migration 11 fixed the known case, reasons with digits such as `INVALID_UTF8` | Read the store's log for the database error, and fix it before the 168-hour retention runs out |
| A router sends garbage, binary bytes or a clock jump | Each line is kept and quarantined with its reason, such as `UNSUPPORTED_FORMAT`, `INVALID_UTF8` or `CLOCK_SKEW` in enforce mode. Nothing is dropped (tested by the `hostile-input` scenario) | Review `isp-catalog quarantine-list` by device. Replay after a fix |
| A line above rsyslog's `maxMessageSize` (8 KiB) | rsyslog splits it into several messages. Each piece is archived, forwarded and quarantined (`MESSAGE_TOO_LARGE`, `TRUNCATED_MESSAGE`, `MISSING_SYSLOG_HEADER`). The whole line survives only as those pieces in the archive | Nothing is lost. Raise `maxMessageSize` only by an owner decision |
| NAT addresses outside a router's pool (a storm) | Enforce mode quarantines each as `NAT_POOL_MISMATCH`; monitor mode flags them. The `NatPoolMismatch` alert names the device | Check the router's NAT pools in the inventory (D-30) |

### Stuck committed offsets (`OffsetsUnstable`)

Found on 2 Dec 2026 by killing Kafka mid-transaction in tests (ADR 0021). Its cause is not settled; it is
investigated on the pilot (acceptance table, open items).

1. **Leave the worker alone.** A restart does not clear it. Note the time the alert fired.
2. **Escalate** with the worker log and `kafka-transactions.sh --bootstrap-server 127.0.0.1:9092 list`.
   Watch `raw.syslog`'s retention: the records wait there, and are lost only if retention runs out first.
3. **Last resort only, with the owner's approval:** abort the stuck transaction with Kafka's own command.
   ```bash
   B=--bootstrap-server; S=127.0.0.1:9092; T=/opt/kafka/bin/kafka-transactions.sh
   $T $B $S find-hanging --broker-id 1 --max-transaction-timeout 1      # topic, partition, start offset
   $T $B $S abort --topic <topic> --partition <p> --start-offset <offset>   # for each row
   ```
   **The consequence:** the transaction had most likely committed its output already, so aborting its offsets
   makes the worker process those records again. **Some records then appear twice in `normalized.events`.**
   In the one test (242 records), the segment writer kept each record once in the segments and catalog:
   **no record was lost or doubled in search.** Afterwards run `isp-segment-writer reconcile` and expect
   `with_multiple_outputs` above 0 (the copies in the topic) but `parsed_in_multiple_rows` at 0; anything else
   is an incident.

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
| `isp_worker_committed_offsets_failing_seconds` above 0 for minutes | The worker cannot read its committed offsets; `OffsetsUnstable` fires after 10 minutes (section 7) |
| `isp_worker_repeated_ids_total` rising steadily | The forward is retrying often. Check `isp-forward` |
| `isp_worker_forgotten_ids_total` above 0 | The id memory is full. A late retry could pass unnoticed, but reconciliation still finds it |
| `isp_writer_disk_pause_seconds_total` rising | Disk is low. Act before Kafka retention runs out |
| `isp_writer_replay_overlap_rows_total` rising | Input is being replayed. Expected only after a reset or replay |
| `isp_writer_invalid_records_total` above 0 | A record in `normalized.events` was not a valid event. It is in quarantine. Investigate |
| Consumer lag near 24 hours | Data loss is close (Step 1.10 alert) |
| `isp_quarantine_store_repeats_total` rising | The same records were read again: a second worker group, or a lost commit answer. They are stored once |
| `isp_quarantine_store_undecodable_total` above 0 | A record in `quarantine.events` was not a quarantine record. Its bytes are stored under the reason `UNSPECIFIED`. Investigate |
| `isp_quarantine_store_disk_pause_seconds_total` rising | `/data/quarantine` is low. The store waits, and Kafka keeps the records for 168 hours |
