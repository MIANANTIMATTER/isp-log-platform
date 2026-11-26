# ADR 0022: `isp-monitor` replaces Prometheus, Alertmanager and Grafana

- **Status:** Proposed (Phase 1 Step 1.10b; not applied to production)
- **Date:** 2026-11-25
- **Decided by:** the owner, 2026-11-25 (no Prometheus, Alertmanager, Grafana or exporters)
- **Changes:** monitoring and alerting in `docs/spec/MONITORING_ALERTING_SPEC.md` v0.2 (replaces v0.1), the
  deployment plans, and the phase plan's Step 1.10 and 1.12 monitoring work

## Context

The platform runs on one Rocky Linux 9 server next to the existing rsyslog (ADR 0014). Version 0.1 of the
monitoring spec planned Prometheus, Alertmanager, Grafana and several exporters. That means four more
products to install, pin, secure, upgrade and back up on the evidence server, each with its own query
language, storage and web port. The checks we need are a fixed, known list: device silence, pipeline down,
disk, consumer lag, quarantine rate, NAT-pool mismatches and unknown senders. Alerts must reach email now and
our own web UI in Phase 2 (D-25).

Step 1.10a already gave every service `/metrics`, `/health` and `/ready` (`docs/runbooks/metrics.md`).

## Decision

1. **One small Rust service, `isp-monitor`, does all monitoring and alerting.** No Prometheus, Alertmanager,
   Grafana or exporter is installed (owner decision, 2026-11-25). It is one systemd unit, listening on
   `127.0.0.1` only, and is reached by people through the Go API and nginx (Phase 2).
2. **The collector polls every 15 s.** It reads `/metrics` and `/ready` from `isp-forward`, the worker and every
   writer shard. It reads host facts itself, with no exporter: disk space through `statvfs` first, and SMART,
   RAID, chrony, certificates and backup results later in Step 1.12. Every request is bounded in time and
   size.
3. **The text format is the one from Step 1.10a.** It is one `name{labels} value` line per series, and `#`
   lines are comments. The parser is strict and bounded: line length, labels per series and series per scrape
   are all capped. A malformed line is counted and skipped, and never stops the collector.
4. **Counters are read as differences.** A `_total` value only rises. A drop means the process restarted: the
   reading becomes the new baseline and is never read as silence or as a burst.
5. **Cardinality is bounded.** Device labels come only from the inventory. The collector refuses series beyond
   a configured limit and counts what it refused.
6. **History lives in PostgreSQL, in its own schema `isp_monitor`, with a least-privilege role.**
   - **Raw samples:** every 15 s, kept for 48 hours.
   - **One-minute summaries:** kept for 30 days.
   - **`alert_events`:** every alert transition, kept with no automatic removal until a retention period is
     approved.
   - **Not stored:** history never holds log lines or subscriber data. Expired samples and summaries are
     removed in bounded batches, as spec section 3.1 requires.
7. **Rules live in `configs/alert-rules.yaml`, validated by a JSON Schema.** A rule names one built-in
   `check`, a `where` filter, a `condition`, a severity and receiver groups. There is no expression language.
   An unknown check or an invalid file is refused with a clear error, and the running rules stay. Reloads are
   controlled and audited, like the inventory.
8. **The built-in checks for Step 1.10b:**
   - `DeviceSilent`, with each device's threshold and mute from the inventory and the default from
     `platform.yaml`;
   - `DeviceAllQuarantined`;
   - `PipelineDown`, from service readiness;
   - disk use;
   - consumer lag, tolerating up to 1 per partition, because commit markers are never read;
   - quarantine spike;
   - `NatPoolMismatch`;
   - `UnknownSenderSeen`.

   The other checks in spec section 3 arrive with Step 1.12.
9. **Lifecycle:**
   - `pending` waits out `for_seconds`, then `firing`, then `resolved`.
   - A firing alert can be `acknowledged`, or `silenced` until a given time.
   - **Inhibition:** `PipelineDown` suppresses per-device alerts.
   - **Grouping:** many devices in one message.
   - **Repeat:** every 4 hours while still firing.
   - Each transition is stored in `alert_events`.
10. **Notifier: email over SMTP.**
    - **Recipients:** groups in `platform.yaml`.
    - **Password:** a root-owned secret file, never in git.
    - **Encryption:** TLS or STARTTLS is required unless the server is on loopback.
    - **Tests:** a local mail catcher with a pinned image. SMTP details are owner item D-26.
    - **Failed sends:** retried, counted and reported on `/ready`.
    - **Content:** messages hold router names and IPs, never subscriber data.
11. **Operators use a CLI and a loopback JSON API until the Phase 2 UI exists.**
    - **Reading:** list alerts over the API.
    - **Changes:** acknowledge and silence go through a Unix socket. Its file permissions decide who may use
      them, and each change records the caller's user id.
12. **Self-monitoring:**
    - **Hang or crash:** systemd's watchdog restarts the service, and a "monitor restarted" email follows.
    - **Independent check:** `deploy/status.sh` checks `/health`.
    - **Whole server down:** a single server cannot report its own total failure. That stays owner decision
      D-38.
13. **`isp-monitor` only reads.** It never changes another service, the archive or the inventory. Its own
    `/metrics`, `/health` and `/ready` follow Step 1.10a.

## Options considered

| Option | Result |
|---|---|
| Prometheus, Alertmanager, Grafana and exporters | Rejected by the owner: four more products on the evidence server |
| Prometheus and Alertmanager only, alerts in our UI | Rejected: still two products with their own query language and storage |
| **`isp-monitor` with a fixed set of built-in checks** | **Chosen.** We own and test the alert logic ourselves |

## Consequences

- We write and test every alert rule ourselves. Each built-in check needs a unit test with fake data (spec
  section 7).
- There is no free-form query language. Dashboards are the fixed operations pages in the Phase 2 UI.
- History adds tables to the catalog database. They are bounded, and kept apart in their own schema and role.
- Step 1.10b is larger than 40 minutes, so it is split into parts (see below).

## Plan

| Part | Scope |
|---|---|
| 1.10b1 | This ADR, the spec copy, the collector: config, bounded text parser, polling of every service and disk, counter restarts, series limit, and `isp-monitor`'s own endpoints |
| 1.10b2a | Rules file and JSON Schema, and the eight built-in checks, unit-tested on fake data |
| 1.10b2b1 | The lifecycle: pending, firing, resolved and repeat, with missing data keeping state, unit-tested on fake data |
| 1.10b2b2 | Acknowledge, silence, inhibition and grouping, unit-tested on fake data |
| 1.10b3a | Alert history: migration 4, `alert_events`, open alerts restored after a restart, a bounded queue while PostgreSQL is down |
| 1.10b3b1 | Samples (migration 5), with bounded retention in batches, measured |
| 1.10b3b2 | One-minute summaries kept 30 days, with bounded retention |
| 1.10b4a | Email over SMTP to a relay on loopback, retried and reported on `/ready`; end to end with a mail catcher: a silent device gives one email, then a resolved email |
| 1.10b4b1 | CLI and loopback JSON API, acknowledge and silence over a Unix socket that records the caller |
| 1.10b4b2 | The controlled rules reload |
| 1.10b4c | systemd unit with watchdog, "monitor restarted" email, `status.sh` check |

## Notes from Step 1.10b2a

- **The shipped rules file is `configs/alert-rules.example.yaml`.** `configs/*.yaml` is git-ignored, because
  real configs hold real names and addresses. The server copy is `/etc/isp-log-platform/alert-rules.yaml`.
- **Alert names:** a rule raises its id in CamelCase (`pipeline_down` raises `PipelineDown`), unless it sets
  `alert:`. Each `inhibits` entry must name an alert that some rule raises, so a typo cannot silently turn
  inhibition off.
- **Device settings:** the monitor loads its own copy of the inventory (`--inventory`), as spec section 2.1
  says. That copy gives each device's threshold, severity, groups and mute. A device finding goes to the
  rule's groups and to the device's own groups.
- **Lag tolerance is automatic.** A reader's lag counts only beyond 1 per partition it reads, from
  `kafka.partitions` and `segments.writer_shards`. `above_minutes` uses the reader's own rate over the window,
  so a reader that stops while records wait is above any limit.
- **Not measured yet:** the age of the oldest unread record, which is what Kafka retention cuts. That is a
  later check.
- **Missing data:** a rule whose service did not answer reports its data as missing. It does not report that
  nothing or everything matches.

## Notes from Step 1.10b2b1

- **One alert per rule and subject.** A pending alert that stops matching is dropped, and nothing is
  announced. A firing alert resolves only after `resolve_after_seconds` without a match.
- **Missing data keeps state.** A rule whose service did not answer neither fires nor resolves its alerts.
- **Alerts live in memory until Step 1.10b3.** A monitor restart starts every alert again from pending.
- **Rules are read once, at start.** The controlled reload in decision 7 is not built yet. Until then a
  change needs a restart, and a restart with an invalid file fails. It is planned with the CLI in 1.10b4.

## Notes from Step 1.10b2b2

- **Announced or not is decided after every rule has moved**, so an inhibitor that fires in the same poll
  already holds back the alerts it names.
- **Inhibition is by alert name**, from any firing alert of another rule. When it lifts, a still-firing alert
  that was never announced is announced then. One that cleared meanwhile resolves without a message.
- **Silence** holds back every announcement until its end. **Acknowledge** stops repeats only. Both record
  who, when and why. Operators get the commands in 1.10b4.
- **Grouping is per poll:** one message per alert name, kind and receiver groups. A wait that would gather
  subjects across polls is not built. Add it only if the pilot shows a need.

## Notes from Step 1.10b3a

- **Migration 4** creates the schema `isp_monitor` and the group role `monitor_writer`, which may only insert
  events and manage open alerts. `catalog_auditor` reads both tables.
- **`alert_events` is append-only**, by trigger, even for the owner. It keeps the actor and note of every
  acknowledge and silence.
- **`open_alerts`** lets a restarted monitor take its alerts back before its first poll, so nothing is
  announced twice.
- **The database is never in the way.** Calls are bounded: 2 s to connect and 5 s per statement. While the
  database is unreachable, events wait in a queue of at most 10,000. The oldest are dropped and counted, and
  the connection is retried every 10 s.
- **Login:** the monitor logs in with its own role, on the loopback catalog connection.

## Notes from Step 1.10b3b1

- **Migration 5** adds `isp_monitor.series` and `isp_monitor.samples`. `monitor_writer` may add series but
  never change or remove one. It may add samples and remove expired ones.
- **Retention is a bounded batch delete, not dropping partitions.** Dropping partitions would need the
  monitor's role to own tables. Each poll removes at most 20,000 expired rows. That is more than one poll
  adds at the default cap, so the table cannot grow past `sample_keep_hours`.
- **Volume is capped by `max_sample_series`** (5,000 a poll) and measured in the pipeline end to end:
  `docs/measurements/2026-11-26-monitor-samples.md`.
- **Samples are not queued** while the database is down, unlike alert events. They are skipped and counted.

## Notes from Step 1.10b3b2

- **Migration 6** adds `isp_monitor.minute_summaries`: minimum, maximum, last value and number of samples per
  series and minute.
- **Grant:** `monitor_writer` may also update this table, so that a monitor restarting within a minute can
  merge with the row already written. Summaries are not audit records. `alert_events` stays append-only.
- **Volume is capped by `max_summary_series`** (2,000 a minute). Closed minutes wait for the database in a
  queue of at most 60. Rows older than `summary_keep_days` (30) are removed in batches of at most 20,000.
- **Measured:** `docs/measurements/2026-11-26-monitor-samples.md`.

## Notes from Step 1.10b4a

- **Plain SMTP to a relay on loopback only**, as decision 10 allows. The log server's own mail relay sends on
  to the ISP's mail server. TLS to a remote server needs a TLS library. It waits for the owner's SMTP details
  (D-26), and the dependency will be shown to the owner before it is added.
- **No new dependency:** the SMTP client is small and our own. Each step has a timeout.
- **The tests use a mail catcher of a few lines in the test harness, not a Mailpit image.** No image is
  pulled.
- **One email per grouped message**, to every address of its groups, each address once. The subject is
  `[CRITICAL]`, `[WARNING]` or `[RESOLVED]`, then the alert, then the one subject's summary or the number of
  subjects. The body lists every subject, with the time in UTC and in `monitor.email.timezone`. Header text
  cannot hold a line break, and addresses may hold only plain characters.
- **Bounded:** at most 1,000 emails wait, and the oldest are dropped and counted. At most 20 are sent per poll.
  A failed send waits 30 s. After 3 failures in a row, `/ready` says email is failing.

## Notes from Step 1.10b4b1

- **Reading:** `GET /api/alerts` on `monitor.listen`. The shared HTTP code in `kafka-io` gained optional
  read-only JSON routes. The other services serve none.
- **Changes** go only through the Unix socket `monitor.control_socket`, mode 0660. The caller is the user id
  from `SO_PEERCRED`, with its name from `/etc/passwd`. A caller cannot claim another name.
- **The main loop owns the alerts.** The socket thread hands each change over a channel and waits at most
  10 s, so no lock is held across a poll.
- **A stale socket is replaced at start.** Any other file at the path is refused and left alone.

## Notes from Step 1.10b4b2

- **The controlled reload of decision 7** is `isp-monitor reload` over the control socket, which records the
  caller's user id, and SIGHUP, which systemd's reload sends. SIGHUP no longer ends the process.
- **Checked completely before anything changes:** the rules file and the monitor's inventory copy. A refused
  reload keeps the running rules.
- **State carries over:**
  - Open alerts of remaining rules carry over, as after a restart.
  - An unchanged rule keeps its counting windows.
  - A changed rule counts afresh.
  - Alerts of removed rules are dropped without a message, and the log and the audit row count them.
- **Migration 7** adds `isp_monitor.rules_reloads`, which is append-only. `monitor_writer` may only insert.

## Notes from Step 1.10b4c

- **systemd watchdog:** `Type=notify` and `WatchdogSec=120`, with our own small notify client (no new
  dependency). `READY=1` comes after the first poll, `WATCHDOG=1` while the loop runs, and `STOPPING=1` on the
  way out.
- **Bounded polls:** email sending got a 15 s budget per poll, so no single step can keep a poll from reaching
  the next ping.
- **"isp-monitor started" email** to `monitor.email.start_notify` at every start. It covers decision 12's
  "monitor restarted" email without having to tell a crash from a planned restart.
- **The control socket's group** is the unit's primary group, `isp-monitor-ops`. Secrets belong to the
  `isp-monitor` user with mode 0600, so operators who can use the socket cannot read them.
- **`deploy/status.sh`** is the independent check of decision 12. It runs locally and read-only, and needs only
  bash. The remote form is Step 1.12.
- **Step 1.10b is complete with this part.** The whole-server-down case stays D-38.

## Rollback

Stop `isp-monitor`. Every other service runs unchanged, because the monitor only reads them. Its schema and
tables can stay. No alerts are sent while it is stopped.
