# Monitoring, Live Logs & Alerting Spec (v0.2)

> Put this file in the repo at `docs/spec/MONITORING_ALERTING_SPEC.md` (replaces v0.1). **Owner requirements** (21 Nov 2026):
> 1. **Live log monitoring**: see logs arriving in real time.
> 2. **Server / disk monitoring**.
> 3. **Alert notification when a specific router/IP stops sending logs** for N minutes (**default 5, configurable per device**).
>
> **Owner decision (25 Nov 2026): no Prometheus, Alertmanager, Grafana or exporters.** Monitoring is built into our own platform and our own web UI. This version replaces the v0.1 design. A new ADR (0022) records the decision before any code is written.

---

## 1. Overview

```
 isp-forward    isp-ingest-worker    isp-segment-writer@N        rsyslog        host
 :9598/metrics  :9599/metrics        :9610+N/metrics             impstats file  /proc, statvfs, smartctl,
      │               │                    │                         │          mdadm, systemctl, chronyc
      └───────────────┴────────────┬───────┴─────────────────────────┴──────────────┘
                                   ▼
                    ┌───────────────────────────── isp-monitor (Rust, loopback) ─────────────────────────────┐
                    │ collector (every 15 s) ─► history in PostgreSQL (downsampled, bounded retention)       │
                    │ rule engine (configs/alert-rules.yaml) ─► alert state: pending, firing, resolved,      │
                    │     acknowledged, silenced; grouping, inhibition, repeat                                │
                    │ notifier: Email (SMTP)  ·  JSON API + CLI (loopback)                                    │
                    └───────────────┬──────────────────────────────────────────┬─────────────────────────────┘
                                    ▼                                          ▼
                              Email to NOC                       Go API ─► nginx (HTTPS, management network)
                                                                       ─► WEB UI (Phase 2): Alerts, Device Status,
                                                                          Server, Pipeline, Live Logs
```

- Every service already exposes `/metrics`, `/health` and `/ready` (Step 1.10a, `docs/runbooks/metrics.md`). `/metrics` is plain text, one `name{labels} value` line per series, read only by `isp-monitor`.
- **Reading counters:** a `_total` value only rises. A reader compares two readings and treats a drop as a restart. Gauges are current values.
- `isp-monitor` runs on the same Rocky server, listens on `127.0.0.1` only, and is reached through the Go API and nginx.
- It never reads subscriber data. Labels come from the inventory (bounded), and everything else shares one `unknown` series.

### 1.1 What `isp-monitor` is, and is not

| It is | It is not |
|---|---|
| One small Rust service, one systemd unit, one config file for rules | A general-purpose monitoring product or query language |
| Built for the fixed list of checks in this document | A place to store raw logs or events (those are Parquet) |
| Watched by systemd (`WatchdogSec`) and an independent check in `deploy/status.sh` | Able to alert when the whole server is down (see section 3.2) |

**Honest limits.** We write and test the alert logic ourselves, so every rule needs a unit test with fake data (section 7). If the monitor crashes, systemd restarts it and a "monitor restarted" alert is sent after it returns. A single server cannot report its own total failure. Section 3.2 gives the options.

---

## 2. Device silence alert ("no logs from IP X for 5 minutes")

### 2.1 What is measured
For every **enabled** device in the inventory, the platform exports:

| Metric | Meaning |
|---|---|
| `isp_device_last_seen_timestamp_seconds{device_id, router, source_ip}` | Time the last line from this device was received (worker) |
| `isp_device_lines_total{device_id, router, source_ip, stage}` | Line counter at stage `received` / `parsed` / `quarantined` (worker, counted after the Kafka transaction commits) |
| `isp_forward_source_lines_total{source_address, device_id}` and `isp_forward_source_last_seen_seconds` | Per sender address as received by `isp-forward` |
| Silence threshold and mute | Read by `isp-monitor` from the inventory (`monitoring:` fields) |

It is measured at **two points**:
- **Ingress (`isp-forward`, per source IP):** "is the router sending at all?" This works even if parsing is broken.
- **Parsed (ingest-worker, per device):** "are we getting **usable** logs?" This catches the case where a router sends, but everything is quarantined.

> Note: the log line has two names. The relay host (e.g. `SITE_ALPHA-CCR-0001`) is the box that sent the packet, so its IP is the `source_ip`. The router tag (e.g. `EXAMPLE-SITEA-R36`) is the router. Several router tags can arrive from one relay IP, so alerts work **per source IP** and **per router name**.

### 2.2 Configuration (per device, in `devices.yaml`)
```yaml
- device_id: dev-r36
  enabled: true
  monitoring:
    silence_alert_minutes: 5        # default 5; any value 1..1440
    severity: critical              # critical | warning
    notify: [noc]                   # receiver group(s) defined in platform config
    expected_min_eps: null          # optional: alert if rate drops below this
    muted_until: null               # e.g. "2026-11-22T06:00:00+05:00" for maintenance
```
- Global default: `monitoring.default_silence_alert_minutes: 5` in `platform.yaml`.
- Changing a threshold or mute = a config change, then a controlled reload. It is **versioned and audited**. In Phase 2 it is also editable from the web UI (device-admin role, audited).

### 2.3 Alert rules
| Alert | Condition | Severity |
|---|---|---|
| `DeviceSilent` | `now - last_seen > threshold` for an enabled, unmuted device | per device |
| `DeviceAllQuarantined` | device receiving, but parsed = 0 for the threshold | critical |
| `DeviceRateDrop` (optional) | rate < `expected_min_eps`, or < 20% of the same hour last week | warning |
| `UnknownSenderSeen` | traffic from an IP not in the inventory | warning |
| `DeviceNeverSeen` | enabled device with no line since it was added (> 1 h) | warning |
| `NatPoolMismatch` | any record quarantined as `NAT_POOL_MISMATCH` | warning |

**Smart behaviour (all in `isp-monitor`):**
- **Resolved message** when logs come back ("✅ ROUTER-R36 sending again after 12 min").
- **Grouping:** if 10 routers go silent together, send **one** message listing all 10, not 10 messages.
- **Inhibition:** if the pipeline itself is down (forward, Kafka, worker or writer), per-device alerts are suppressed and **one** `PipelineDown` alert is sent instead. This avoids alert floods.
- **Repeat** a still-firing alert every N hours (default 4) until resolved or muted.
- **Counter restarts** (a value that drops) are never read as silence or as a flood.
- Alert text includes: router name, source IP, last-seen time (local + UTC), minutes silent, and a link to the device page.

Example message:
```
🔴 DeviceSilent — EXAMPLE-SITEA-R36 (192.0.2.36)
No logs for 7 min (threshold 5). Last seen 00:17:04 PKT.
Tenant: tenant-example · Severity: critical
```

### 2.4 Works before the new platform goes live
In **shadow mode** (and even earlier, as an optional quick win), silence detection can run on the **existing rsyslog archive** without touching it: `isp-monitor` reads the newest minute files **read-only**, counts lines per relay host and router tag from the header only, and keeps `last_seen`. It does no other parsing and never writes to the archive disk. The agent measures its CPU cost before enabling it at 2 GB/min, and the owner approves it first.

---

## 3. Server, disk & service monitoring

`isp-monitor` collects these itself. No exporters are installed.

| Area | How it is read | Alerts (defaults, configurable) |
|---|---|---|
| Disk space | `statvfs` on every mount: `/`, archive, `/var/lib/kafka`, `/var/lib/pgsql`, `/data/*` | warning 70%, high 80%, critical 90%; **"disk full in < 24 h" prediction** (linear fit over the last hours) |
| Inodes | `statvfs` | > 80% |
| Disk health | `smartctl -j` per disk; RAID from `/proc/mdstat` or the vendor tool | RAID degraded, disk failing, rebuild running |
| Disk I/O | `/proc/diskstats` | saturation > 90% for 10 min |
| CPU / RAM / swap / load | `/proc` | CPU > 90% for 15 min; RAM > 90%; swap in use |
| Network | `/proc/net/dev`, `/proc/net/snmp` (UDP receive errors: syslog loss!) | `UdpRcvbufErrors` increasing; interface errors |
| Services | systemd unit state (read-only) of rsyslog, isp-forward, kafka, postgresql, ingest-worker, writers, api, nginx, isp-monitor | any unit failed or restarting repeatedly |
| rsyslog | `impstats` file: main and forward queue size, discards | forward queue > 50%; any discards |
| Kafka | consumer lag from the worker and writer `/metrics` | lag above N minutes of data, and **always before Kafka retention (24 h)** |
| Pipeline | received vs parsed vs written, quarantine rate, segments published | reconciliation mismatch; quarantine > X%; no segment published in 15 min |
| PostgreSQL | a test query through the catalog connection | down; connections > 80% |
| Time | `chronyc tracking` | offset > 1 s |
| Certificates | expiry of the nginx certificate | < 21 days |
| Backups | result file written by the backup job | none in 26 h / no restore test in 35 days |
| Monitoring itself | systemd watchdog, `/health` of `isp-monitor`, heartbeat (3.2) | see 3.2 |

**Consumer lag note.** A caught-up writer reads a lag of up to 1 per partition it owns, because a Kafka transaction's commit marker is never delivered to a reader. Lag rules must tolerate that small constant (Step 1.10a measurement).

### 3.1 Storage and retention (bounded)
- Raw samples every 15 s are kept for **48 hours**, one-minute summaries for **30 days**, and alert events (fired, resolved, acknowledged, silenced) for the approved retention. All of it lives in `isp-monitor`'s own PostgreSQL tables. The numbers are starting points and are measured in Step 1.10b.
- History never holds log lines or subscriber data, only counters, gauges and device ids.
- Cardinality is bounded: device labels come from the inventory, the rest is `unknown`, and the collector refuses more than a configured number of series.

### 3.2 Who watches the monitor?
| Failure | Detection |
|---|---|
| `isp-monitor` crashes or hangs | systemd restarts it (`WatchdogSec`). It sends a "monitor restarted" email. `deploy/status.sh` also checks `/health` independently |
| The notifier cannot send (bad SMTP) | Shown as a red banner in the UI and by `isp-monitor` on its own `/ready`. Failed sends are retried and counted |
| **The whole server is down** | **A single server cannot report this.** Options for the owner (D-38): (a) a daily heartbeat email, so that a missing email is noticed by people; (b) a free external ping on the server's public address; (c) a second small machine that pings the server |

---

## 4. Live log monitoring (web UI, Phase 2)

### 4.1 Device Status page
A table of every router: **status light** (🟢 sending / 🟡 slow / 🔴 silent / ⚪ muted), last seen, lines/sec now, lines last 5 min, quarantine %, NAT-pool mismatches, threshold, mute button (device-admin role). Data comes from `isp-monitor`'s history.

### 4.2 Live Logs page ("live tail")
- Streams newly parsed records to the browser in real time (Server-Sent Events/WebSocket), from `normalized.events`. Optionally also streams quarantined lines (admin only).
- **Filters:** router, source IP, pppoe user, NAT IP, private IP, protocol, destination, text contains.
- **Pause / resume**, a **parsed-fields view** or a **raw-line view**, colour per protocol.
- **Safety limits:** max rate to the browser (e.g. 200 lines/s, sampled above that, with a "sampled" badge), max session time (e.g. 30 min), max concurrent live viewers. Live tail **never** slows ingestion; it is a separate, droppable consumer.
- **Security:** login + role (`investigator` or higher), tenant-restricted, and **every live session is audited** (who, filters, start/end). Live subscriber data is sensitive.

### 4.3 Operations pages (replace the Grafana dashboards)
Built into the web UI from `isp-monitor`'s history, for the `platform_admin` and `auditor` roles:
1. **Platform overview:** lines per second in and out, lag, quarantine rate, segments, search latency.
2. **Devices:** per-router rate, silent devices, last seen.
3. **Server:** CPU, RAM, disks (with fill prediction), I/O, network, RAID and SMART.
4. **rsyslog and Kafka:** queues, discards, lag.
5. **Alerts history.**

Charts are simple time series with a fixed set of ranges (1 h, 24 h, 7 d, 30 d). Nothing is queryable by free-form expression.

---

## 5. Alert rules, lifecycle and channels

### 5.1 Rules file
Rules live in `configs/alert-rules.yaml`, validated by a JSON Schema at load. A reload is controlled and audited, like the inventory. Example:
```yaml
version: 1
defaults: {repeat_hours: 4, resolve_after_seconds: 60}
rules:
  - id: disk_critical
    description: A data filesystem is above 90% used
    check: disk_used_percent         # one of the built-in checks (section 3)
    where: {mount: "/data/*"}
    condition: {above: 90, for_seconds: 300}
    severity: critical
    notify: [noc]
  - id: pipeline_down
    check: service_not_ready
    where: {service: [isp-forward, isp-ingest-worker, isp-segment-writer]}
    condition: {for_seconds: 60}
    severity: critical
    notify: [noc]
    inhibits: [DeviceSilent, DeviceAllQuarantined]
```
Only built-in `check` names are allowed. There is no expression language.

### 5.2 Lifecycle
`pending` (condition true, waiting out `for_seconds`) → `firing` → `resolved`. A firing alert can be **acknowledged** (someone is on it) or **silenced** until a time. State and every transition are stored in the PostgreSQL table `alert_events` (metadata only) and are the source of the Alerts page.

### 5.3 Owner decision (D-25, 21 Nov 2026): **Web UI + Email**

**Email (SMTP)**, sent by `isp-monitor`
- Sent for every alert **and** its "resolved" message. Grouped, and repeated every 4 h while still firing.
- **Recipient groups** in `platform.yaml`, e.g. `noc: [noc@isp.example]`, `management: [...]`. Each device/alert type is routed to group(s) (`monitoring.notify`).
- Subject format: `[CRITICAL] DeviceSilent — EXAMPLE-SITEA-R36 (192.0.2.36) — 7 min`. Body: router, IP, last seen (PKT + UTC), threshold, link to the device page in the UI.
- SMTP settings needed from the owner (D-26): mail server host/port, TLS/STARTTLS, sender address, username. **The password is a secret** (root-owned file, never in git). The ISP's own mail server is preferred. A Gmail/Office365 account with an app password also works.
- Email failure is itself monitored, and shown in the UI, so a broken mail server is noticed.
- In development and tests, mail goes to a local mail catcher (no real email is sent).

**Web UI alerts** (Phase 2, Go API + UI)
- **Bell icon with a counter** on every page (🔴 critical / 🟡 warning), plus a **red banner** while any critical alert is active.
- **Alerts page:**
  - *Active* tab: alert, device, IP, since, duration, severity. Live-updating.
  - *History* tab: every alert fired/resolved, with search and filter by device, type and date.
- **Acknowledge** (NOC/device-admin role): marks "I'm on it", with a comment. **Mute device for X hours** (maintenance) from the alert itself. Both are **audited** (who, when, why).
- **Device Status page** shows each router's current alert state.
- Until Phase 2 delivers the UI, **email is the only channel**, and `isp-monitor` offers a **CLI and a loopback JSON API** to list, acknowledge and silence alerts.

**Other channels** (Telegram, SMS gateway, a generic webhook) are not built. They can be added later as small notifier modules if the owner asks. WhatsApp needs a paid third-party provider and sends data out, so it is not recommended.

Receiver groups live in `platform.yaml`. SMTP passwords are **secrets**, kept in root-owned files, **never** in git. Messages contain router names and IPs only, never subscriber data.

---

## 6. Where this fits in the phases

| Phase / step | Monitoring work |
|---|---|
| **1.6** ✅ | Inventory `monitoring:` fields + JSON Schema + defaults |
| **1.8** ✅ | `isp-forward` per-source-IP counters and last-seen; rsyslog `impstats` |
| **1.10a** ✅ | `/metrics`, `/health`, `/ready` on forward, worker and writer; per-device counters; lag and disk gauges |
| **1.10b** | **ADR 0022 first.** `isp-monitor`: collector, bounded history, rules file and rule engine, alert lifecycle, **email**, CLI and JSON API. DeviceSilent, DeviceAllQuarantined, PipelineDown, disk, lag, quarantine-spike, NAT-pool and unknown-sender rules, each with a unit test on fake data. Tested against a local mail catcher |
| **1.10c to 1.10e** | Durable quarantine store, throughput work, range reconciliation. `isp-monitor` gains the checks these add |
| **1.12** | systemd unit with watchdog, SMART/RAID, chrony, backup-result and certificate checks on the pilot VM; heartbeat; `status.sh` check |
| **2.x** | Web UI **Alerts page + bell/banner**, **Device Status**, **Server**, **Pipeline**, **Live Logs**; threshold editing (audited) |
| **3.x** | Tuning, runbooks for every alert ("what to do when DeviceSilent fires"), backup alerts, rate-drop alerts |
| **Early win (optional)** | Run `isp-monitor` with only the read-only archive silence counter (2.4) **before** the platform. Owner approval needed; never writes to the archive |

## 7. Acceptance tests
- Stop sending from one test device: `DeviceSilent` fires after the configured minutes (±1 collection) and **resolves** when sending resumes.
- A counter restart (value drops) never creates a false silence or a false rate alert.
- Change the threshold to 2 min, reload: the new value applies without a restart of ingestion.
- Mute a device: no alert. After mute expiry: alerts again.
- Stop `isp-forward` (or Kafka): **one** `PipelineDown`, no per-device flood.
- Fill a test disk to 91%: critical disk alert. The prediction alert fires before that.
- Stop each service: service-down alert.
- Kill `isp-monitor`: systemd restarts it, history resumes, a "monitor restarted" email is sent.
- Live tail: filters work, rate limit enforced, session audited, ingestion rate unaffected.
- Email: firing and resolved emails arrive with the correct subject and body; grouping works; a failing SMTP server is reported and retried.
- The rules file is rejected with a clear error when it is invalid or names an unknown check.
- UI: alert appears on the bell/banner and Alerts page within one refresh; acknowledge and mute are audited; history shows fired → acknowledged → resolved.
- History tables stay within their retention limits after a long run, and the series count stays within its limit when many forged sender addresses arrive.
