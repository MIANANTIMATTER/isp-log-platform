<!-- Repository copy. Real router/host names, IP addresses and the log-server path were replaced
     on 2026-11-21 using the same deterministic mapping as tests/fixtures. Public IPs -> RFC 5737.
     Line endings normalized to LF. -->

# Monitoring, Live Logs & Alerting Spec (v0.1)

> Put this file in the repo at `docs/spec/MONITORING_ALERTING_SPEC.md`. **Owner requirement** (21 Nov 2026):
> 1. **Live log monitoring**: see logs arriving in real time.
> 2. **Server / disk monitoring**.
> 3. **Alert notification when a specific router/IP stops sending logs** for N minutes (**default 5, configurable per device**).

---

## 1. Overview

```
 rsyslog ──► Vector ──► Kafka ──► ingest-worker ──► writer
   │ impstats   │ per-source     │ lag     │ per-device      │ segments,
   │ (queues)   │ counters       │         │ last-seen       │ errors
   ▼            ▼                ▼         ▼                 ▼
 ┌──────────────────────────── PROMETHEUS (scrapes every 15 s) ──────────────────────────┐
 │  + node_exporter (CPU/RAM/disk/net)  + smartctl/RAID exporter  + postgres_exporter   │
 │  + systemd unit states  + chrony time sync  + backup job results                     │
 └───────────────┬──────────────────────────────────────┬────────────────────────────────┘
                 ▼                                      ▼
          ALERT RULES ──► ALERTMANAGER ──► Telegram / Email / WhatsApp gateway / webhook
                                          (grouped, deduplicated, "resolved" messages)
                 ▼
             GRAFANA dashboards (ops)          WEB UI: Device Status + Live Logs (investigators)
```

All monitoring components run on the same Rocky server. They listen on 127.0.0.1 and are reached through nginx (HTTPS, management network only).

---

## 2. Device silence alert ("no logs from IP X for 5 minutes")

### 2.1 What is measured
For every **enabled** device in the inventory, the platform exports:

| Metric | Meaning |
|---|---|
| `isp_device_last_seen_timestamp_seconds{device_id, router, source_ip}` | Time the last line from this device was received |
| `isp_device_lines_total{device_id, router, source_ip, stage}` | Line counter at stage `received` / `parsed` / `quarantined` |
| `isp_device_silence_threshold_seconds{device_id}` | This device's configured threshold (from inventory) |
| `isp_device_alerting_enabled{device_id}` | 0 while muted / under maintenance |

It is measured at **two points**:
- **Ingress (Vector, per source IP):** "is the router sending at all?" This works even if parsing is broken.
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
| `DeviceSilent` | `time() - last_seen > threshold` for an enabled, unmuted device | per device |
| `DeviceAllQuarantined` | device receiving, but parsed = 0 for the threshold | critical |
| `DeviceRateDrop` (optional) | rate < `expected_min_eps`, or < 20% of the same hour last week | warning |
| `UnknownSenderSeen` | traffic from an IP not in the inventory | warning |
| `DeviceNeverSeen` | enabled device with no line since it was added (> 1 h) | warning |

**Smart behaviour:**
- **Resolved message** when logs come back ("✅ EXAMPLE-SITEA-R36 sending again after 12 min").
- **Grouping:** if 10 routers go silent together, send **one** message listing all 10, not 10 messages.
- **Inhibition:** if the pipeline itself is down (Vector/Kafka/rsyslog forward), per-device alerts are suppressed and **one** `PipelineDown` alert is sent instead. This avoids alert floods.
- **Repeat** a still-firing alert every N hours (default 4) until resolved or muted.
- Alert text includes: router name, source IP, last-seen time (local + UTC), minutes silent, and a link to the device page.

Example message:
```
🔴 DeviceSilent — EXAMPLE-SITEA-R36 (192.0.2.36)
No logs for 7 min (threshold 5). Last seen 00:17:04 PKT.
Tenant: tenant-example · Severity: critical
```

### 2.4 Works before the new platform goes live
In **shadow mode** (and even earlier, as a quick win), silence detection can run directly on the **existing rsyslog** stream, using a lightweight Vector pipeline that only counts lines per router and source and exports `last_seen`. It is read-only, does no parsing beyond the header, and never touches the archive. The agent benchmarks the CPU cost before enabling it at 2 GB/min.

---

## 3. Server, disk & service monitoring

| Area | What | Alerts (defaults, configurable) |
|---|---|---|
| Disk space | every mount: `/`, archive, `/var/lib/kafka`, `/var/lib/pgsql`, `/data/*` | warning 70%, high 80%, critical 90%; **"disk full in < 24 h" prediction** (`predict_linear`) |
| Inodes | every mount | > 80% |
| Disk health | SMART (smartctl_exporter), RAID status (mdadm or vendor controller tool) | RAID degraded, disk failing, rebuild running |
| Disk I/O | utilisation, latency | saturation > 90% for 10 min |
| CPU / RAM / swap / load | node_exporter | CPU > 90% for 15 min; RAM > 90%; swap in use |
| Network | interface errors/drops, UDP receive errors (syslog loss!) | `UdpRcvbufErrors` increasing |
| Services | systemd state of rsyslog, vector, kafka, postgresql, ingest-worker, writer, api, nginx, prometheus | any unit failed or restarting repeatedly |
| rsyslog | impstats: main/forward queue size, discarded messages | forward queue > 50%; any discards |
| Kafka | consumer lag, under-min-ISR, disk | lag > N min of data |
| Pipeline | received vs parsed vs written, quarantine rate, segments published | reconciliation mismatch; quarantine > X%; no segment published in 15 min |
| PostgreSQL | up, connections, replication (later), size | down; connections > 80% |
| Time | chrony offset | > 1 s |
| Certificates | TLS expiry | < 21 days |
| Backups | last successful backup / restore test | none in 26 h / none in 35 days |
| Monitoring itself | Prometheus/Alertmanager up, **dead-man's switch** | a heartbeat alert that must arrive every hour. If it stops, monitoring is broken |

---

## 4. Live log monitoring (web UI, Phase 2)

### 4.1 Device Status page
A table of every router: **status light** (🟢 sending / 🟡 slow / 🔴 silent / ⚪ muted), last seen, lines/sec now, lines last 5 min, quarantine %, NAT-pool mismatches, threshold, mute button (device-admin role).

### 4.2 Live Logs page ("live tail")
- Streams newly parsed records to the browser in real time (Server-Sent Events/WebSocket), from `normalized.events`. Optionally also streams quarantined lines (admin only).
- **Filters:** router, source IP, pppoe user, NAT IP, private IP, protocol, destination, text contains.
- **Pause / resume**, a **parsed-fields view** or a **raw-line view**, colour per protocol.
- **Safety limits:** max rate to the browser (e.g. 200 lines/s, sampled above that, with a "sampled" badge), max session time (e.g. 30 min), max concurrent live viewers. Live tail **never** slows ingestion; it is a separate, droppable consumer.
- **Security:** login + role (`investigator` or higher), tenant-restricted, and **every live session is audited** (who, filters, start/end). Live subscriber data is sensitive.

### 4.3 Grafana dashboards (operations)
1. **Platform overview**: EPS in/out, lag, quarantine rate, segments, search latency.
2. **Devices**: per-router rate heatmap, silent devices, last seen.
3. **Server**: CPU, RAM, disks (with fill prediction), I/O, network, RAID/SMART.
4. **rsyslog & Kafka**: queues, discards, lag.
5. **Alerts history.**

---

## 5. Notification channels

### ✅ Owner decision (D-25, 21 Nov 2026): **Web UI + Email**

**5.1 Email (SMTP)**, via Alertmanager's built-in email receiver
- Sent for every alert **and** its "resolved" message. Grouped, and repeated every 4 h while still firing.
- **Recipient groups** in `platform.yaml`, e.g. `noc: [noc@isp.example]`, `management: [...]`. Each device/alert type is routed to group(s) (`monitoring.notify`).
- Subject format: `[CRITICAL] DeviceSilent — EXAMPLE-SITEA-R36 (192.0.2.36) — 7 min`. Body: router, IP, last seen (PKT + UTC), threshold, link to the device page in the UI.
- SMTP settings needed from the owner (D-26): mail server host/port, TLS/STARTTLS, sender address, username. **The password is a secret** (Ansible Vault / root-owned file, never in git). The ISP's own mail server is preferred. A Gmail/Office365 account with an app password also works.
- Email failure is itself monitored (`AlertmanagerNotificationsFailed`). It shows in the UI so a broken mail server is noticed.

**5.2 Web UI alerts**, part of the Go API + UI (Phase 2)
- **Bell icon with a counter** on every page (🔴 critical / 🟡 warning), plus a **red banner** while any critical alert is active.
- **Alerts page:**
  - *Active* tab: alert, device, IP, since, duration, severity. Live-updating.
  - *History* tab: every alert fired/resolved, with search and filter by device, type and date.
- **Acknowledge** (NOC/device-admin role): marks "I'm on it", with a comment. **Mute device for X hours** (maintenance) from the alert itself. Both are **audited** (who, when, why).
- **Device Status page** shows each router's current alert state.
- Data source: the API reads active alerts from Alertmanager's API and stores alert events (fired, resolved, acknowledged, muted) in PostgreSQL table `alert_events` for history (metadata only, no subscriber data). Retention as approved.
- Until Phase 2 delivers the UI, **email is the only channel** (from Step 1.10).

Other channels Alertmanager supports, if needed later:

| Channel | Notes |
|---|---|
| **Telegram** | Built into Alertmanager. Free, instant, group chats for the NOC. Recommended primary |
| **Email (SMTP)** | Built in. Good secondary / for management |
| **WhatsApp** | No built-in support. Needs a WhatsApp Business API provider via webhook (paid, third party, sends data out) |
| **SMS** | Via a local SMS gateway webhook |
| Slack / Teams / generic webhook | Built in / webhook |

Receiver groups (e.g. `noc`, `management`) live in `platform.yaml`. Bot tokens and SMTP passwords are **secrets**: kept in Ansible Vault / root-owned files, **never** in git. Messages contain router names and IPs only, never subscriber data.

---

## 6. Where this fits in the phases

| Phase / step | Monitoring work |
|---|---|
| **1.6** | Inventory `monitoring:` fields + JSON Schema + defaults |
| **1.8** | Vector per-source-IP counters and last-seen; rsyslog `impstats` |
| **1.10** | All pipeline metrics; **Prometheus + Alertmanager** config; **DeviceSilent / PipelineDown / disk / service alert rules with tests** (`promtool test rules`); **email notifications** working (tested against a local mail catcher, e.g. Mailpit, in dev) |
| **1.12** | node_exporter, smartctl/RAID exporter, postgres_exporter, systemd units on the pilot VM; dead-man's switch |
| **2.x** | Web UI **Alerts page + bell/banner** (active, history, acknowledge, mute; audited), **Device Status** + **Live Logs**; threshold editing (audited); Grafana dashboards |
| **3.x** | Tuning, runbooks for every alert ("what to do when DeviceSilent fires"), backup alerts, rate-drop alerts |
| **Early win (optional)** | Install node_exporter + Prometheus + Alertmanager + a read-only per-router silence counter on the server **before** the platform. Owner approval needed; never touches the archive |

## 7. Acceptance tests
- Stop sending from one test device: `DeviceSilent` fires after the configured minutes (±1 scrape) and **resolves** when sending resumes.
- Change the threshold to 2 min, reload: the new value applies without a restart of ingestion.
- Mute a device: no alert. After mute expiry: alerts again.
- Stop Vector: **one** `PipelineDown`, no per-device flood.
- Fill a test disk to 91%: critical disk alert. The prediction alert fires before that.
- Kill each service: service-down alert.
- Live tail: filters work, rate limit enforced, session audited, ingestion rate unaffected.
- Dead-man's switch: stopping Alertmanager is noticed.
- Email: firing and resolved emails arrive with the correct subject/body; grouping works.
- UI: alert appears on the bell/banner and Alerts page within one refresh; acknowledge and mute are audited; history shows fired → acknowledged → resolved.
