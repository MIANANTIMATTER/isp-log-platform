# Single-Server Deployment Plan: Rocky Linux 9 (v0.2, updated 25 Nov 2026)

> Put this file in the repo at `docs/deployment/single-server-plan.md`.
> **Updated 25 Nov 2026:** monitoring is built into our own platform and UI (**no Prometheus, Alertmanager, Grafana or exporters**). The collector is our own `isp-forward` (Vector was evaluated and not used). Hardware: about 50 TB NVMe on 4–5 empty disks and 128 GB RAM.
> **Owner decision:** production runs on **one physical server**. Record this in an ADR ("single-host production, accepted risks"). The multi-server plan (`production-plan.md`) stays as the future scale-out path.

## 1. What runs on the one server

```
Routers (MikroTik / BNG / Cisco / Huawei) ──syslog──► :514
                                                       │
┌──────────────────────── ONE ROCKY LINUX 9 SERVER ────┼──────────────────────────┐
│  rsyslog (existing, :514) ──► archive <log-archive>/YYYY/MM/DD/HH/MM.log        │
│        │ forward copy (own bounded disk queue, never blocks the archive)        │
│        ▼                                                                        │
│  isp-forward (127.0.0.1:5514, Rust) ──► Kafka (single node, KRaft) raw.syslog    │
│                                                   │                             │
│                                  isp-ingest-worker (admission + parser)         │
│                                     │ normalized.events / quarantine.events     │
│                                  isp-segment-writer (Parquet + Zstd)            │
│                                     │                         │                 │
│                    Parquet files (/data/parquet)    PostgreSQL (catalog)        │
│                                     │                         │                 │
│                          Go API + web UI  ◄── nginx (HTTPS, mgmt network only)  │
│                                                                                 │
│  isp-monitor (metrics, alert rules, Email; shown in our own UI)                 │
└─────────────────────────────────────────────────────────────────────────────────┘
                                     │
                       Backups ──► OFF this server (NAS / other site)
```

All services are separate systemd units. They are still installed with **Ansible** (targeting this one host), so the whole server can be rebuilt from git after a disaster.

## 2. Accepted risks (be honest about these)

| Risk | Effect | Mitigation |
|---|---|---|
| Server down (hardware, power, OS) | No log collection **and** no search until fixed. logs sent by routers during the outage are **lost** (they are not queued anywhere else) | UPS, redundant PSU, spare parts, hardware monitoring (IPMI/iDRAC/iLO) alerts |
| Disk failure | Data loss | **RAID** on every volume + hot spare |
| Kafka has 1 copy only | No broker redundancy | RAID + `fsync`-safe settings; short Kafka retention |
| Whole server lost (fire, theft, RAID failure) | Everything on it is gone | **Off-server backups** of PostgreSQL, configs and Parquet data. Tested restores |
| One service eats all CPU/RAM/disk | Other services starve | systemd `MemoryMax`/`CPUQuota` per service; separate disks; disk alerts at 70/80/90% |
| Upgrades | Downtime during upgrade | Short planned windows; test on the pilot VM first |

There is **no high availability** on one server. If the ISP requires uptime guarantees (RPO/RTO), it needs a second server later.

## 3. Disk layout (most important decision)

Separate volumes, so one filling up doesn't kill the others:

| Mount | Purpose | Recommended disk | Notes |
|---|---|---|---|
| `/` | Rocky OS | 2× SSD RAID1 | ~200 GB |
| `/var/lib/kafka` | Kafka buffer | NVMe (RAID level undecided, D-18) | Holds a few hours to 1–2 days of raw logs (at 2 GB/min ≈ 2.9 TB/day raw) |
| `/var/lib/pgsql` | PostgreSQL catalog | SSD RAID1 | Small (tens of GB) |
| `/data/parquet` | Compressed searchable data | Large NVMe set (about 50 TB on 4–5 empty disks, separate from the archive disk; RAID undecided, D-18) | Size = measured compressed GB/day × retention days × 1.3 headroom. 90-day retention is the planning value |
| `/data/quarantine` | Durable quarantine store (Step 1.10c) | Same set as Parquet | Never auto-deleted |
| `<log-archive>` | **Existing rsyslog archive** (the evidence store; owned by the current setup) | Existing disk. Platform data must **not** be on the same filesystem | Backup, checksums and retention are open decision **D-08**. Until D-08 is settled the Parquet files also keep `raw_message` (D-20 transition rule) |

All data volumes use **XFS**, encrypted with **LUKS**.

**Sizing comes from measurement.** At 2 GB/min raw and 90 days, the compressed data is roughly 10–90 TB depending on the real compression ratio. Measure before buying disks.

## 4. Same server as the current rsyslog log server (CONFIRMED by owner)

rsyslog already listens on port 514 on this same server, so our collector cannot also listen on 514.

**Plan:** leave **rsyslog on 514** as the front door. It keeps writing the existing `<log-archive>/...` files and **also forwards a copy** to `isp-forward` on `127.0.0.1:5514`. Routers don't need any change.

**Protect the existing logging. It is the current evidence store:**
- Back up `/etc/rsyslog.conf` and `/etc/rsyslog.d/` before any change. Validate with `rsyslogd -N1` before restarting.
- The forward action gets its **own bounded, disk-assisted queue**. If `isp-forward` or Kafka is down or slow, rsyslog must **keep writing the existing files**. The forward must never block or slow the file writing. Queue size and fill level are alerted. The forward queue is 50 GB (D-24).
- New-platform data goes on **different disks** from `<log-archive>`. If that is not possible, use hard disk quotas and alerts so the new platform can never fill the old log disk.
- Cap the new services' CPU/RAM with systemd, so the existing rsyslog (2 GB/min of writes) is never starved.
- Rollback = remove the forward snippet and restart rsyslog. The old system is exactly as before.

**The forward config is final in the repo, not here:** `deploy/rsyslog/90-forward-isp-platform.conf` (Step 1.8). It forwards each line with a unique **ingest id** (rsyslog UUID), through a memory gate and its own bounded disk queue, to `isp-forward`. Delivery is at-least-once; repeated ids are dropped by exact id, never by content. It is **not applied to production** until the pilot passes and the owner approves (`deploy.sh --connect-logs`).

**Known limit:** an rsyslog restart can lose up to 8,192 in-flight forward lines unless `pre-restart-check.sh` passes. The archive is never affected, and the reconciliation audit detects the gap. Anything that restarts rsyslog (logrotate, updates, config changes) must run the check first (D-36 asks the owner to list what restarts rsyslog).

Later, once the new platform is trusted, the old files can be turned off, with rsyslog kept as a forwarder only. Repeat-message suppression is left as is for now (D-13); the platform records `message repeated N times` as `repeat_count`.

## 5. Rocky Linux 9 base settings

- SELinux **Enforcing**, with proper labels/ports. Never disable it.
- `firewalld`: allow 514 only from router IPs; allow 443 (UI) only from the admin network/VPN; block everything else. Kafka, PostgreSQL and internal ports listen on **127.0.0.1 only**.
- `chronyd` time sync.
- SSH key-only login, no root login, named admin accounts.
- One system user per service; hardened systemd units.
- Raise file-descriptor limits; UDP socket buffer sysctls.
- Persistent journald with a size cap.

## 6. Resource split (starting point; tune after measuring)

| Service | Share of server |
|---|---|
| Rust ingest worker + segment writer | Most CPU (parsing, Kafka transactions, Zstd compression). Scale with threads, shards and Kafka partitions; throughput is measured on the pilot (laptop numbers are not server numbers) |
| Kafka | Disk I/O heavy; moderate RAM (page cache) |
| PostgreSQL | Small: 4–8 GB RAM |
| Go API + DataFusion search | Bursty CPU/RAM during searches. Cap with `MemoryMax` so a big search can't starve ingestion |
| `isp-forward`, `isp-monitor` | Small |

**Ingestion has priority over search.** If the server is overloaded, searches slow down. Log collection must never stop.

## 7. Path to go-live on one server

1. **Pilot first:** run the platform in a **VM** (or on a spare PC) with replayed log files. Never test on the production box first.
2. Install on the real server with Ansible.
3. **Shadow mode:** rsyslog keeps writing the old files **and** forwards a copy to the new platform. Compare counts and search answers daily for 2–4 weeks.
4. 7-day full-load soak and a **backup restore test** onto another machine.
5. Once trusted, the new platform becomes the main search tool. The old files can be reduced or turned off later, with ISP approval.

## 8. Information needed from the owner

1. Server CPU, network and RAID level (D-18). Known: about 50 TB NVMe on 4–5 empty disks, 128 GB RAM
2. ~~Same server as current rsyslog?~~ **Yes, confirmed.**
3. Where can **off-server backups** go (NAS, another server, external storage)? (D-23) And how is the archive `<log-archive>` backed up and for how long is it kept? (D-08)
4. Measured real MB/min and EPS (commands given earlier), then confirmed on the pilot.
5. Network team answers: sender IPs, real NAT pools, private NAT IP (D-30, D-33, D-34).
6. SMTP details for alert email (D-26).
