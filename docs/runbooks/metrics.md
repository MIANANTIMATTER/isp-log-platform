# Metrics, health and readiness

**Purpose:** what each service exposes, so that `isp-monitor`'s alert rules (Step 1.10b) and operators read the
same numbers. Every endpoint listens on loopback only, and only our own `isp-monitor` reads it. There is no
Prometheus, Alertmanager, Grafana or exporter (owner decision, 2026-11-25).

| Service | Address | Set by |
|---|---|---|
| `isp-forward` | `127.0.0.1:9598` | `forward.metrics_listen` |
| `isp-ingest-worker` | `127.0.0.1:9599` | `worker.metrics_listen` |
| `isp-segment-writer@N` | `127.0.0.1:9610 + N` | `writer_service.metrics_listen` |
| `isp-monitor` | `127.0.0.1:9620` | `monitor.listen` |
| `isp-search` | `127.0.0.1:9640` | `search.metrics_listen` (section 4) |
| `isp-api` | `127.0.0.1:9650` | `api.metrics_listen` (section 5) |

`isp-forward` also answers `GET /health` on its ingest port `127.0.0.1:5514`, for rsyslog's `checkpath`.

## 1. Endpoints

| Path | Answer |
|---|---|
| `/metrics` | Plain text: one `name{labels} value` line per series. Lines starting with `#` are comments |
| `/health` | Liveness. `200 ok` while the process serves and its main loop ran in the last 10 minutes, `503` otherwise |
| `/ready` | Readiness. `200 ready` while the service can do its work right now, `503` with the reason otherwise |
| Any other path | `404`. Methods other than `GET` and `HEAD` get `405` |

```bash
curl -s -o /dev/null -w '%{http_code}\n' http://127.0.0.1:9599/ready
curl -s http://127.0.0.1:9610/ready        # e.g. "paused: free disk space is below the limit"
```

| Service | `/ready` is 200 when |
|---|---|
| `isp-forward` | Kafka answers a metadata request for `raw.syslog` within 2 s, and the producer has no fatal error |
| `isp-ingest-worker` | Its Kafka session is up with partitions assigned, and its loop made progress in the last 60 s |
| `isp-segment-writer` | Its catalog and Kafka sessions are up, it is not paused for low disk, and its loop made progress in the last 60 s |
| `isp-search` | Its data root is a directory and it can read the catalog's searchable view, checked every 2 s |
| `isp-api` | Its API listener serves and its last catalog check passed, logged in as `api.user` (every 2 s). Otherwise 503 `starting`, `shutting down` from SIGTERM on, or `catalog unavailable: <reason>` (section 5) |

The 10-minute liveness limit is above the longest Kafka retry, so a slow broker makes a service not ready,
not dead.

## 2. What is counted where

Counters (`_total`) only rise, and reset to 0 when a process restarts. `isp-monitor` compares two readings,
and treats a drop as a restart. Gauges are current values.

| Meaning | `isp-forward` | `isp-ingest-worker` | `isp-segment-writer` |
|---|---|---|---|
| Received | `isp_forward_lines_received_total` | `isp_worker_records_received_total` | `isp_writer_rows_received_total` |
| Accepted or committed | `isp_forward_kafka_acknowledged_total` | `isp_worker_records_total`, `isp_worker_batches_total` | `isp_writer_rows_committed_total`, `isp_writer_checkpoints_total` |
| Parsed | — | `isp_worker_events_total` | — |
| Quarantined | `isp_forward_invalid_frames_total` (frames kept for quarantine) | `isp_worker_quarantined_total`, `isp_worker_quarantine_reason_total{reason}` | `isp_writer_invalid_records_total` |
| Per vendor (ADR 0033) | — | `isp_worker_vendor_records_total{vendor,outcome}` (`event` or `quarantined`; `UNSPECIFIED`: no device matched), `isp_worker_vendor_quarantine_reason_total{vendor,reason}` | — |
| Dropped repeats | `isp_forward_retries_suppressed_total` | `isp_worker_repeated_ids_total` | `isp_writer_replay_overlap_rows_total` |
| Segments | — | — | `isp_writer_segments_published_total`, `isp_writer_segments_committed_total` |
| Bytes in | `isp_forward_bytes_received_total` | `isp_worker_bytes_received_total` | `isp_writer_bytes_consumed_total` |
| Bytes out | `isp_forward_bytes_produced_total` | `isp_worker_bytes_produced_total` | `isp_writer_bytes_committed_total` (Parquet) |
| Consumer lag (gauge, records) | — | `isp_worker_consumer_lag_records` | `isp_writer_consumer_lag_records` |
| Disk free (gauges) | — | — | `isp_writer_disk_free_bytes`, `isp_writer_disk_free_percent` |
| Ready (gauge, 0 or 1) | use `/ready` | `isp_worker_ready` | `isp_writer_ready` |
| Failures | `isp_forward_batches_failed_total`, `isp_forward_kafka_failed_total` | `isp_worker_session_failures_total`, `isp_worker_committed_offsets_failing_seconds` | `isp_writer_session_failures_total`, `isp_writer_disk_pause_seconds_total` |
| Version (gauge) | `isp_forward_build_info{version}` | `isp_worker_build_info{version}` | `isp_writer_build_info{version}` |
| Time spent (microseconds) | — | `isp_worker_parse_micros_total`, `isp_worker_commit_micros_total` (whole transaction, on the commit thread), `isp_worker_send_micros_total` (its sends), `isp_worker_wait_micros_total` (main thread waiting for the open transaction, Step 1.10d) | `isp_writer_checkpoint_micros_total` |

**Per device.**
- `isp-ingest-worker` exposes `isp_device_lines_total{device_id,router,source_ip,stage}`, where `stage` is
  `received`, `parsed` or `quarantined`. It also exposes `isp_device_last_seen_timestamp_seconds` and the
  `admission_*` counters.
- Identity is the worker's own, resolved again from the inventory. A line counts only after the transaction
  that contains it commits, so an aborted batch is never counted twice.
- `isp-forward` exposes `isp_forward_source_lines_total{source_address,device_id}` and
  `isp_forward_source_last_seen_seconds`, by sender address as received.

**Bounded labels.** Device labels come only from the inventory. Every other sender shares one `unknown`
series. `isp-forward` tracks at most 4,096 sender addresses and counts the rest in
`isp_forward_untracked_source_lines_total`.

**Consumer lag** comes from librdkafka's statistics every 5 seconds. It is how far reading is behind the
newest record. `normalized.events` is written in Kafka transactions, and each partition ends in a
commit marker that no reader receives. A fully caught-up writer therefore shows up to 1 per partition it
owns. `raw.syslog` has no markers, so a caught-up worker shows 0. The writer's committed position is in the catalog (ADR 0021), so a writer can read ahead of
its last checkpoint.

## 3. `isp-monitor` (ADR 0022)

`isp-monitor` polls every service above every `monitor.poll_seconds` (15 s), and reads the space on each path in
`monitor.disk_paths` itself. It only reads. `isp-monitor once --config platform.yaml` polls one time and prints
the result as JSON. Its own metrics:

| Metric | Meaning |
|---|---|
| `isp_monitor_target_up{target}` | 1 if the service's `/metrics` answered and was read |
| `isp_monitor_target_ready{target}` | 1 if the service's `/ready` answered 200 |
| `isp_monitor_target_series{target}` | Series in the service's last answer |
| `isp_monitor_scrapes_total{target,result}` | Polls that worked (`ok`) or failed (`failed`) |
| `isp_monitor_malformed_lines_total{target}` | Lines that broke the format, skipped |
| `isp_monitor_series`, `isp_monitor_series_refused_total` | Series held, and new series refused at `monitor.max_series` |
| `isp_monitor_counter_restarts_total` | Counters that went down, meaning their process restarted. Never read as silence |
| `isp_monitor_disk_used_percent{mount}`, `isp_monitor_disk_free_bytes{mount}`, `isp_monitor_inodes_used_percent{mount}` | Space on each configured path |
| `isp_monitor_disk_errors_total{mount}` | Paths that could not be read, for example a missing mount |
| `isp_monitor_polls_total`, `isp_monitor_last_poll_milliseconds`, `isp_monitor_ready` | The monitor's own progress |

`/ready` is 200 once a poll finished within the last three intervals.

### Alert rules (Step 1.10b2a)

```bash
isp-monitor run --config /etc/isp-log-platform/platform.yaml \
  --rules /etc/isp-log-platform/alert-rules.yaml --inventory /etc/isp-log-platform/devices.yaml
```

- **The rules file** starts as a copy of `configs/alert-rules.example.yaml`. It is checked against
  `configs/schema/alert-rules.schema.json` at start. An invalid file, or one that names an unknown check, stops
  the start with a clear error.
- **Each rule names one of eleven built-in checks.** There is no expression language.
- **Device settings:** the device rules read each device's threshold, severity, groups and mute from the
  monitor's own copy of the inventory (spec section 2.1).

| Check | Reads | Matches when |
|---|---|---|
| `device_silent` | Worker `isp_device_last_seen_timestamp_seconds` | An enabled, unmuted device's newest line is older than its `silence_alert_minutes` |
| `device_all_quarantined` | Worker `isp_device_lines_total` | A device received lines but parsed none for its whole `silence_alert_minutes` |
| `service_not_ready` | Each service's `/ready` | A service in `where.service` is not ready, or does not answer |
| `disk_used_percent` | `statvfs` on `monitor.disk_paths` | A path in `where.mount` is more than `above` percent used |
| `consumer_lag` | Worker and writer lag gauges and reading counters | Lag, less 1 per partition read, is above `above` records, or above `above_minutes` minutes at the reader's own rate over the window |
| `quarantine_spike` | Worker `isp_worker_quarantined_total` and `isp_worker_events_total` | More than `above` percent of the window's records were quarantined, once the window holds `min_records` |
| `nat_pool_mismatch` | Worker `admission_quarantined_total` and `admission_would_quarantine_total` with reason `nat_pool_mismatch` | A device had more than `above` such records in the window, quarantined or flagged in monitor mode |
| `offsets_unstable` | Worker `isp_worker_committed_offsets_failing_seconds` | The worker has failed to read its committed offsets for more than `above_minutes` (a stuck transactional offset commit; see the ingest runbook, section 7) |
| `vendor_unparsed` | Worker `isp_worker_vendor_records_total{vendor,outcome}` | More than `above` percent of one vendor's records in the window were quarantined, once that vendor's window holds `min_records`; records of unknown devices (`UNSPECIFIED`) are left to `unknown_sender`. `QuarantineSpike` suppresses it in the shipped rules (ADR 0033) |
| `unknown_sender` | Forward lines from senders with `device_id="unknown"` and untracked senders; worker lines with `device_id="unknown"` | More than `above` lines in the window matched no inventory device |
| `segments_changed` | `isp-search` `isp_search_segments_changed` | The scrub found more than `above` (default 0) segments whose whole file differs from the catalog. Search no longer reads them (ADR 0030 decision 5; `docs/runbooks/search.md`, section 5) |

| Metric | Meaning |
|---|---|
| `isp_monitor_rule_matches{rule,alert}` | Subjects (devices, services, paths or senders) that match the rule after the latest poll |
| `isp_monitor_rule_data_missing{rule}` | 1 if a service the rule reads did not answer, so the rule could not decide |
| `isp_inventory_info{sha256,selftest}` | Also on `isp-forward` and the worker: the inventory each loaded (the operator file's SHA-256) and whether the deployment self-test is loaded (ADR 0028). All three must agree. It never carries names, addresses or tenants |

- **Matches become alerts** in the lifecycle below.
- **Counters are read as increases.** A restart gives no increase for that interval, so it is never read as
  silence or as a flood. A counter series that first appears after a service's first answer counts from 0.
- **`device_silent` remembers each device's newest last-seen time.** After a restart, the worker reports 0
  until the next line, and that hides nothing. A device not seen since the monitor started is skipped. That
  case is `DeviceNeverSeen`, a later check.
- **A lagging worker makes devices look silent.** The worker's last-seen times trail its reading, so the
  shipped `worker_lag` rule inhibits the device alerts.
- **`once` sees one poll**, so the checks that count events over a window find nothing there. It shows
  matches, not alerts.

### Alert lifecycle (Steps 1.10b2b1 and 1.10b2b2)

Each rule and subject is one alert.

| State or event | When |
|---|---|
| `pending` | The rule matches the subject, for less than the rule's `for_seconds` so far |
| `fired` | It matched for `for_seconds`. A pending alert that stops matching is dropped, and nothing is announced |
| `repeated` | It is still firing `repeat_hours` (4) after it was last announced |
| `resolved` | After firing, it stopped matching for `resolve_after_seconds` (60). A match in between keeps it firing |
| `acknowledged` | An operator is on it. It stops repeating. Its resolution is still announced |
| `silenced` | An operator silenced it until a time. Nothing about it is announced before then |

- **Missing data moves nothing.** While a rule's data is missing, its alerts keep their state. Missing data
  is neither a match nor a recovery.
- **Each transition is logged**, for example `isp-monitor: FIRED [CRITICAL] PipelineDown isp-segment-writer@0:
  ...`. History is Step 1.10b3, and email is Step 1.10b4.
- **Announced or not.** A transition is announced (a message is due) unless the alert is silenced or
  inhibited. A firing alert that was never announced is announced once neither holds it back. A resolution is
  announced only if the firing was.
- **Inhibition:** while an alert fires, the alert names its rule lists in `inhibits` are not announced. The
  shipped `pipeline_down` rule inhibits the device alerts, so a pipeline outage gives one `PipelineDown`, not a
  flood. A rule never inhibits its own alerts.
- **Grouping:** the announced transitions of one poll become one message per alert name, kind and receiver
  groups, listing every subject. Ten devices that go silent in the same poll give one message. Devices that go
  silent in different polls give separate messages.
- **Acknowledge and silence** are operator commands. See below.

### Operator commands (Step 1.10b4b1)

```bash
C=/etc/isp-log-platform/platform.yaml
isp-monitor alerts --config $C                                   # the open alerts, as JSON
isp-monitor acknowledge --config $C --rule device_silent --subject dev-r36 --comment "site visit at 10:00"
isp-monitor silence --config $C --rule disk_warning --subject /data/parquet --hours 4 --comment "migration"
curl -s http://127.0.0.1:9620/api/alerts                         # the same list, read-only
```

- **Changes go only through `monitor.control_socket`.** The socket's file mode is 0660, so its owner and group
  decide who may acknowledge and silence. Give the NOC operators that group.
- **Who did it comes from the kernel.** The monitor reads the caller's user id from the socket, not from the
  request, and records it with the comment in `isp_monitor.alert_events`, for example
  `noc1 (uid 1001)`.
- **Limits:**
  - Only a firing alert can be acknowledged. An acknowledged alert stops repeating, and its resolution is still
    sent.
  - Any open alert can be silenced, for more than 0 and at most 168 hours.
  - A refused command exits 1 with the reason.
- **Reading is open on loopback:** `GET /api/alerts`, and `isp-monitor alerts`, which goes through the socket.
- **Alerts survive a restart** once history is set up (below). Without `monitor.history`, a restart starts
  every alert again from pending.
- **Reloading the rules** (Step 1.10b4b2): `isp-monitor reload --config <platform.yaml>`, or SIGHUP, which is
  systemd's reload. Both read the rules file and the monitor's inventory copy again.
  - **Checked first:** a bad file is refused and the running rules stay. The command exits 1 with the reason.
  - **Open alerts carry over** for rules that stay, so nothing is announced twice. Alerts of removed rules are
    dropped without a message.
  - **Counting continues:** an unchanged rule keeps its counting windows.
  - **Device thresholds** from the inventory apply at once, with no restart of ingestion.
  - **Audited:** every reload, applied or refused, goes to the log and to `isp_monitor.rules_reloads`, with who,
    the file's SHA-256 and the counts.
  - **Metrics:** `isp_monitor_rules_reloads_total{result}`, and `isp_monitor_rules_info{sha256}` for the running
    file.

| Metric | Meaning |
|---|---|
| `isp_monitor_alerts{rule,state}` | Open alerts per rule, `pending` or `firing` |
| `isp_monitor_alerts_held{rule,reason}` | Open alerts that are `acknowledged`, `silenced` or `inhibited` |
| `isp_monitor_alert_events_total{kind}` | Transitions so far: `fired`, `repeated`, `resolved`, `acknowledged`, `silenced` |
| `isp_monitor_messages_total` | Grouped messages that were due. Email sends them from Step 1.10b4 |

### Running it under systemd (Step 1.10b4c)

`deploy/systemd/isp-monitor.service` has the users and files to create in its header. It runs as
`isp-monitor`, with group `isp-monitor-ops`.

- **Watchdog:** `Type=notify` with `WatchdogSec=120`. The monitor says `READY=1` after its first poll and
  `WATCHDOG=1` while its loop runs. A loop that hangs is killed and started again. Every slow step in a poll is
  bounded (scrapes, PostgreSQL, and a 15 s email budget), so a healthy poll stays far below 120 s.
- **"isp-monitor started" email:** every start sends one to `monitor.email.start_notify`, with the host, the
  version, the rules and the open alerts taken back. A crash or a watchdog restart is therefore noticed. A
  reload sends nothing. The same groups get the alert email of a recovered admin, which `isp-api bootstrap-admin
  --recover` sends itself through the same relay (`docs/runbooks/accounts.md`, section 3).
- **Reload:** `systemctl reload isp-monitor` sends SIGHUP, which is a controlled reload.
- **Operators:** add NOC operators to the group `isp-monitor-ops`. The control socket
  `/run/isp-monitor/control.sock` is mode 0660 with that group. The password file belongs to `isp-monitor`,
  mode 0600, so operators cannot read it.

`deploy/status.sh` is an independent, read-only health check on the server:

```bash
deploy/status.sh --writer-shards 4    # exit 0 healthy, 1 not
```

It checks `systemctl is-active` and `/health` and `/ready` for every service. It also checks that the monitor
is alive: its `isp_monitor_polls_total` must move within two poll intervals, which a hung loop cannot fake.
The remote form, `--target production` over SSH, is Step 1.12.

The whole server being down is still D-38: one server cannot report its own outage.

### Alert email (Step 1.10b4a)

`monitor.email` in `platform.yaml` turns email on. The recipients are `monitoring.notify_groups`.

- **A server prerequisite (owner, 3 Dec 2026):** a mail relay must answer on `monitor.email.smtp`, usually
  `127.0.0.1:25`, before the platform is deployed. Without one, `isp-monitor` reports itself not ready after
  repeated send failures, so deploy's preflight blocks with "no mail relay answers on ...". Install and start the
  server's mail relay (for example Postfix, relaying to the ISP's mail server) first.
- **Relay:** `isp-monitor` sends plain SMTP to a relay on loopback, `monitor.email.smtp`. That is usually the
  server's own mail relay, which sends on to the ISP's mail server. TLS to a remote server waits for the owner's
  SMTP details (D-26).
- **One email per grouped message**, to every address of its groups, for example
  `[CRITICAL] DeviceSilent — dev-r36: EXAMPLE-SITEC-R36 (192.0.2.36): no logs for 7 min, threshold 5 min`, or
  `[RESOLVED] DeviceSilent — 10 subjects`.
- **The body** lists every subject, with the time in UTC and in `monitor.email.timezone`. Messages hold router
  names, device ids and addresses only.
- **Limits:** at most 1,000 emails wait, and the oldest are dropped and counted. At most 20 are sent per poll.
  After a failed send, the next try waits 30 s.
- **Failure is visible:** after 3 failed sends in a row, `isp-monitor`'s `/ready` answers 503 with the reason.

| Metric | Meaning |
|---|---|
| `isp_monitor_email_sent_total`, `isp_monitor_email_failures_total` | Emails sent, and failed attempts |
| `isp_monitor_email_failures_in_a_row` | Failed attempts since the last success. 3 or more makes `/ready` 503 |
| `isp_monitor_email_waiting`, `isp_monitor_email_dropped_total` | Emails waiting, and dropped because the queue was full |

### Alert history (Step 1.10b3a)

Catalog migration 4 adds the schema `isp_monitor` and the group role `monitor_writer`. `isp-monitor` logs in
with its own role:

```bash
# As the migration role, after `isp-catalog migrate` (schema version 4):
psql -d isp_log_catalog -c "CREATE ROLE isp_log_monitor LOGIN PASSWORD '<from the secret file>';
                            GRANT monitor_writer TO isp_log_monitor;"
install -m 0600 -o isp-monitor /dev/stdin /etc/isp-log-platform/secrets/monitor-password   # never in git
```

Then set `monitor.history` in `platform.yaml`. The host, port and database come from `catalog:`, which must be
loopback, because TLS is not built yet.

| Table | Holds | Kept |
|---|---|---|
| `isp_monitor.alert_events` | Every transition: when, what, rule, alert, subject, severity, summary, whether it was announced, inhibited by what, and who and why for acknowledge and silence | No automatic removal until the owner approves a retention period. Append-only: even the owner cannot update or delete a row |
| `isp_monitor.open_alerts` | The alerts open now | Replaced after each poll that changed them |
| `isp_monitor.series` | One row per series: service, metric name and labels | Kept |
| `isp_monitor.samples` | Each poll's fresh readings: series, time, value (migration 5) | `sample_keep_hours` (48). Older rows are removed after each poll, at most 20,000 at a time |
| `isp_monitor.rules_reloads` | Every rules reload: when, who, applied or refused, SHA-256, counts, error (migration 7) | No automatic removal. Append-only |
| `isp_monitor.minute_summaries` | Minimum, maximum, last value and number of samples per series and minute (migration 6) | `summary_keep_days` (30), removed in the same bounded batches |

- **`monitor_writer`** may only insert events and manage open alerts. It cannot read the catalog.
  `catalog_auditor` may read both tables.
- **While PostgreSQL is down**, events wait in a queue of at most 10,000, and the oldest are dropped and
  counted. Monitoring goes on, and a connection is retried every 10 seconds. This matters, because
  `PipelineDown` for the writers fires exactly when the database is down.
- **At start**, the monitor takes back the open alerts before its first poll. It does not announce them again,
  and it keeps their acknowledgement and silence.
- **Samples:** each poll writes its fresh readings in one COPY, for at most `max_sample_series` (5,000)
  series in a stable order. The rest, values that are not finite numbers, and everything while the database
  is unreachable are skipped and counted. They are not queued. A sample holds a number and labels only, never
  a log line.
- **Summaries:** the monitor sums each minute in memory, for at most `max_summary_series` (2,000) series,
  and writes the minute when it closes. While the database is unreachable, closed minutes wait in a queue of
  at most 60, and the oldest are dropped and counted. A monitor that restarts within a minute merges its part
  with the row already written.
- **Counter windows start empty after a restart.** An event alert such as `UnknownSenderSeen` that was taken
  back as firing therefore resolves `resolve_after_seconds` later, unless new events match.

| Metric | Meaning |
|---|---|
| `isp_monitor_history_connected` | 1 while connected |
| `isp_monitor_history_backlog` | Events waiting to be written |
| `isp_monitor_history_events_written_total`, `isp_monitor_history_events_dropped_total` | Events written, and dropped because the queue was full |
| `isp_monitor_history_failures_total` | Failed connections or writes |
| `isp_monitor_history_restored_alerts` | Open alerts taken back at start |
| `isp_monitor_history_samples_written_total`, `isp_monitor_history_samples_skipped_total`, `isp_monitor_history_samples_deleted_total` | Samples written, skipped, and removed after `sample_keep_hours` |
| `isp_monitor_history_series_known` | Series with an id in `isp_monitor.series` |
| `isp_monitor_history_summaries_written_total`, `isp_monitor_history_summaries_deleted_total` | Summary rows written, and removed after `summary_keep_days` |
| `isp_monitor_history_summary_minutes_waiting`, `isp_monitor_history_summary_minutes_dropped_total` | Closed minutes waiting for the database, and dropped because the queue was full |

## 4. `isp-search` (ADR 0030)

- **Where:** `/metrics`, `/health` and `/ready` are on `search.metrics_listen` (`127.0.0.1:9640`), a loopback port
  of their own. The search socket itself answers only `isp-api`.
- **`/health`** is 200 while the process serves this port.
- **`/ready`** is as in section 1, checked every 2 s.
- **Polling:** `isp-monitor` polls it as the target `isp-search` whenever `platform.yaml` has a `search` section.
  The shipped rules `search_down` (`service_not_ready` for 120 s, warning) and `segments_changed` (critical) read
  it. `docs/runbooks/search.md` says what to do for each.
- **Every series is there from the start,** at 0, and its labels take values from fixed lists only.

| Metric | Meaning |
|---|---|
| `isp_search_requests_total{status}` | Answers on the socket by HTTP status, refusals included. A status outside the fixed list counts as `other` |
| `isp_search_busy_total{reason}` | Requests answered "busy": `queue_wait` (no slot within `search.queue_wait_ms`) or `connections` (`search.max_connections` reached) |
| `isp_search_slots`, `isp_search_slots_in_use` | Search slots (`search.max_concurrent_searches`), and those taken now |
| `isp_search_connections_limit`, `isp_search_connections_open` | Connections allowed (`search.max_connections`), and open now |
| `isp_search_ready` | 1 while `/ready` is 200 |
| `isp_search_build_info{version}` | The running version |
| `isp_search_searches_total` | Searches run |
| `isp_search_answers_total{result}` | Answers, `complete` or `incomplete`. An incomplete answer is never shown as complete |
| `isp_search_incomplete_answers_total{reason}` | Incomplete answers, by each reason they give: `timeout`, `row_cap`, `read_limit`, `segment_unavailable` |
| `isp_search_answer_seconds` | Histogram of answer times, buckets from 0.05 s to 120 s |
| `isp_search_too_many_segments_total` | Searches refused because more segments match than `search.max_segments` |
| `isp_search_segments_changed` | Gauge: segments the scrub found changed, not read again until a restart |
| `isp_search_segment_reads_total{path,reason}` | Segments read through the checked page index, or by row-group statistics with the reason |
| `isp_search_segments_unavailable_total{reason}` | Segments a search could not read, by reason (`missing`, `io`, `checksum_differs` and the others in `segment_file.rs`) |
| `isp_search_row_groups_kept_total`, `isp_search_row_groups_read_total`, `isp_search_pages_read_total`, `isp_search_rows_decoded_total`, `isp_search_rows_matched_total` | What the read path did |
| `isp_search_read_bytes_total`, `isp_search_read_requests_total` | Bytes and read requests to segment files, after nearby reads are merged |
| `isp_search_unplanned_read_requests_total` | Reads outside the planned ones. Expected 0 |
| `isp_search_page_index_cache_hits_total`, `isp_search_page_index_loads_total{result}`, `isp_search_page_index_cache_evictions_total`, `isp_search_page_index_cache_too_large_total` | The checked page-index cache. Loads are `checked` or the fallback reason |
| `isp_search_page_index_cache_entries`, `isp_search_page_index_cache_bytes`, `isp_search_page_index_cache_limit_bytes` | Its size now, and its limit (`search.page_index_cache_mib`) |
| `isp_search_page_index_checksum_failures_total` | Page-index regions whose SHA-256 differed from the catalog's |
| `isp_search_scrub_passes_total`, `isp_search_scrub_cycles_total` | Scrub passes, and passes that reached the last segment |
| `isp_search_scrub_segments_checked_total`, `isp_search_scrub_segments_confirmed_total`, `isp_search_scrub_bytes_hashed_total` | Segments checked, segments whose whole-file SHA-256 matched, and bytes hashed |
| `isp_search_scrub_failures_total{reason}` | Segments the scrub could not confirm, by reason. `checksum_differs` is changed contents |
| `isp_search_scrub_last_pass_end_seconds` | Unix time the last scrub pass ended. 0 before the first |

## 5. `isp-api` (ADR 0002, ADR 0031)

- **Where:** `/metrics`, `/health` and `/ready` are on `api.metrics_listen` (`127.0.0.1:9650`), a loopback port of
  their own that nginx never proxies. The API itself is on `api.listen` (`127.0.0.1:9660`), for nginx only, and
  answers these paths 404 like any other unknown path.
- **Bounds of this port:** 8 connections at once (one more is closed and counted), an 8 KiB request head, 2 s to
  read it and 5 s to answer.
- **Polling (part 2.4a2a):** `isp-monitor` polls it as the target `isp-api` whenever `platform.yaml` has an `api`
  section, on `api.metrics_listen` and never on `api.listen`. The shipped rule `api_down` (`service_not_ready` for
  120 s, warning, inhibits nothing) reads it. Where `isp-api` does not run, the section is left out: the deploy
  test until the RPM carries `isp-api` (part 2.10), and the pipeline suite, which also leaves out the rule.
- **When `ApiDown` fires:** `curl -s http://127.0.0.1:9650/ready` gives the reason, or nothing if the process is
  not running; `journalctl -u isp-api` has its log. Ingestion and search go on meanwhile.
- **The catalog check (part 2.4a2b):** every 2 s, at most 2 s each, `isp-api` logs in as `api.user` with
  `api.password_file` and reads no row from the searchable view, the open alerts, `users` and the logins' tables
  of `isp_auth` (credentials, one-time tokens and sessions) and the audit's rows (part 2.5b4a), and asks whether
  it may call `isp_audit.append`, which every login and logout writes through (part 2.5b1). That needs all three of
  its roles, `api_reader`, `api_identity` and `audit_reader` (migrations 17 to 20). The
  password file is read again for every new connection, so after fixing a cause the next check recovers without a
  restart. A log line `catalog unavailable` with `reason` and `sqlstate` (and
  `detail` for the password file) is written when the state changes, and `catalog available` when it recovers.

| Reason (`result` label) | `/ready` says `catalog unavailable:` | What to check |
|---|---|---|
| `unreachable` | PostgreSQL does not answer | `systemctl status postgresql`; `catalog.host` and `catalog.port`; also PostgreSQL out of connections, starting or stopping |
| `login_refused` | the login was refused | The password in `api.password_file` against the login's, whether the login exists, `pg_hba.conf`; PostgreSQL's own log says which |
| `missing_privileges` | the login lacks a privilege of api_reader, api_identity or audit_reader | `\du` on the login: it needs all three roles (`GRANT audit_reader TO isp_api;` from part 2.5b4a). If it has them, a grant of migrations 17 to 20 was changed (`docs/schema/catalog-v1.md`, "What `isp-api` can see") |
| `schema_not_ready` | the database, a schema, a table or a function is missing (migration 20 is needed) | `catalog.database`, and `isp-catalog migrate` run as the migration role |
| `timeout` | no answer within the check's 2 s | Load and locks on PostgreSQL (`pg_stat_activity`) |
| `password_file` | the password file cannot be read | The log line's `detail` names the rule: a regular file, no access for other users, 1 to 1024 bytes |
| `failed` | the check failed | The log line's `sqlstate` |
- **Labels** take values from fixed lists only: `route` is a path from the route table or `unmatched`, `method`
  one of GET, HEAD, POST, PUT, PATCH, DELETE, OPTIONS or `other`, and `status` one of a fixed list or `other`.
  A request's own path, query, headers and body never become a label or a log field.

| Metric | Meaning |
|---|---|
| `isp_api_build_info{version,go,revision}` | The running version, Go release and source revision |
| `isp_api_ready` | 1 while `/ready` is 200 |
| `isp_api_requests_total{route,method,status}` | API answers. A series appears with its first request |
| `isp_api_request_seconds` | Histogram of answer times, buckets from 0.005 s to 30 s |
| `isp_api_requests_in_flight` | Requests being answered now |
| `isp_api_connections_limit`, `isp_api_connections_open` | Connections allowed on `api.listen` (`api.max_connections`), and open now |
| `isp_api_connections_refused_total` | Connections answered 503 `busy` because `api.max_connections` were open |
| `isp_api_request_bodies_too_large_total` | Requests answered 413 because the body was over `api.max_request_bytes` |
| `isp_api_request_ids_replaced_total` | Requests whose `X-Request-Id` was not 1 to 64 characters of `A-Z a-z 0-9 . _ : -`, so a new id was given |
| `isp_api_panics_total` | Handlers that panicked, answered 500 `internal`. Expected 0; the log names where, never the value |
| `isp_api_monitoring_connections_refused_total` | Connections to this port closed because 8 were open |
| `isp_api_catalog_up` | 1 while the last catalog check passed |
| `isp_api_catalog_checks_total{result}` | Catalog checks by result: `ok` or a reason above |
| `isp_api_catalog_last_check_timestamp_seconds` | When the last check ended, in Unix time. It stops moving only if checks stop |
| `isp_api_catalog_connections_limit`, `isp_api_catalog_connections_open`, `isp_api_catalog_connections_in_use` | The catalog pool: `api.db_max_connections`, connections open now, and in use now |
| `isp_api_catalog_acquire_waits_total` | Uses of the pool that found no idle connection and waited for one to open or be given back. Rising while in use equals the limit means the pool is too small |
| `isp_api_password_hashes_limit`, `isp_api_password_hashes_in_flight` | Argon2id hashes allowed at once (`api.password_hashes_at_once`, 64 MiB each) and running now (part 2.4b1). Every login attempt takes one (part 2.4b3b1) |
| `isp_api_password_hash_waits_total` | Hashes that waited because every slot was taken. Rising steadily means more logins at once than the limit, or a password-guessing run |
| `isp_api_password_hashes_total`, `isp_api_password_hash_seconds_total` | Hashes computed and the time they took; the second over the first is the time per hash, which ADR 0031 targets at 0.2 to 0.5 s (measured on the pilot, 2.10d). One at the start: the hash an unknown account's login is checked against |
| `isp_api_logins_total{result}` | Login attempts (part 2.4b3b1): `ok`; `failed` (any wrong username, password or token, or an account not active, all with one answer); `throttled` (refused by the throttle, part 2.4b4b, nothing checked); `full` (refused at `api.sessions_max`); `error` (the account database could not be used). The journal's `login failed` lines give each failure's reason and account id, never what was typed. A rising `failed` or `throttled` is a guessing run |
| `isp_api_logouts_total` | Logouts that ended a session |
| `isp_api_password_changes_total{result}` | Password changes (part 2.4b3b2): `ok`; `wrong_password` (the current password was wrong); `rejected` (the new one broke a rule); `throttled` (the account's username had too many failed passwords, part 2.4b4b); `error` (the account database could not be used) |
| `isp_api_login_locks_total` | Usernames locked for 15 minutes by their 10th failed password in 15 minutes (part 2.4b4b). Each has a `login locked` line. Rising: someone is guessing; see `docs/runbooks/accounts.md`, section 6 |
| `isp_api_login_throttle_keys{kind}` | Keys the throttle holds: usernames (`username`, kept as HMACs) and client addresses (`address`) with a failed password in the last 15 minutes or a lock. One left with nothing, by time or by a success, goes at the next sweep, within a minute |
| `isp_api_login_throttle_evictions_total` | Keys forgotten because 100,000 of a kind were held. Expected 0: every failure costs a hash. Rising means a guessing run faster than the table was sized for |
| `isp_api_csrf_failures_total{reason}` | Requests that could change something refused 403 `csrf_failed` (part 2.4b4a): `fetch_site` (no `Sec-Fetch-Site: same-origin`: another site, or a browser too old to send it), `origin` (`Origin` is not `https://` and the browser's address), `token` (a session's request without its CSRF token). Expected 0. `origin` rising for every user means nginx does not pass `Host` on with its port; see `docs/runbooks/accounts.md`, section 6 |
| `isp_api_forbidden_total{permission}` | Requests refused 403 `forbidden` because the account's role assignments do not grant the endpoint's permission (part 2.4c2), one series for each of the role table's 16 permissions (ADR 0031). Each has a `request forbidden` line naming the account. Expected 0 from the platform's pages (from part 2.8), which show only what a role may use; rising means a role was taken from someone with a page open, or requests not from the pages; see `docs/runbooks/accounts.md`, section 7 |
| `isp_api_role_assignments_ignored_total{reason}` | Role assignments that granted nothing when a request read them (part 2.4c2), counted at every such request: `no_tenant` (a role other than `platform_admin` or `auditor` assigned without a tenant), `unknown_role` (a role the role table does not have), `malformed`. Expected 0; any is a wrong assignment to fix; see `docs/runbooks/accounts.md`, section 7 |
| `isp_api_refusals_pending` | Throttled logins and password changes and CSRF failures gathered for the audit and not yet written (part 2.5b2). They are written once a minute, so it falls back to 0 each minute; rising while `isp_api_refusal_rows_total{result="failed"}` rises means the audit cannot be written (see `docs/runbooks/audit.md`, section 7) |
| `isp_api_refusal_rows_total{result}` | The gathered refusals' audit rows: `written`, and `failed` (a write the database refused; its refusals are kept and tried again the next minute, with an `audit: refusals not recorded yet` line) |
| `isp_api_refusals_folded_total` | Refusals from more than 60 networks in a minute, written in one row per kind without their addresses. Rising: refusals from many addresses at once, a distributed run |
| `isp_api_refusals_lost_total` | Gathered refusals that could not be written when `isp-api` stopped, as its `audit: refusals lost at stop` line says. Expected 0 |
| `isp_api_audit_heads_total{result}` | The audit chain's head written to the system log (`written`), at the start and every hour, or not (`failed`: the audit could not be read, or the system log did not take the line; tried again a minute later, with a journal warning `audit head not written`). `failed` rising: see `docs/runbooks/audit.md`, section 4 (part 2.5b4a) |
| `isp_api_sessions_limit{per}` | `user` is `api.sessions_per_user`, `platform` is `api.sessions_max` |
| `isp_api_sessions_started_total` | Sessions started by logins and by password changes |
| `isp_api_sessions_refused_total{reason="full"}` | Sessions refused at `api.sessions_max`. More than now and then: raise it, or look for one account logging in again and again |
| `isp_api_sessions_ended_total{reason}` | Sessions this process ended: `logout`, `replaced` (the browser logged in again), `limit` (an account's oldest beyond `api.sessions_per_user`), `password_changed`, `disabled` (seen at the account's next use). Expiry is not counted here; `recovered` is ended by `isp-api bootstrap-admin --recover` |
| `isp_api_session_checks_total{result}` | Requests that sent a session cookie: `ok`, `none` (no such session, or a malformed cookie), `ended`, `expired` |
| `isp_api_sessions_removed_total` | Rows of sessions that ended or expired more than 24 hours ago, removed every 10 minutes, at most 500 a transaction. A session that expired without being ended is removed with its `session_expired` audit row (part 2.5b3). A failed round, the audit's row refused too, is a journal warning `old sessions could not be removed` with its reason; its sessions stay for the next round |
