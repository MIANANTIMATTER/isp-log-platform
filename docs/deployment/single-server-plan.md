<!-- Repository copy. Real subscriber names, router/host names, interface names, MAC and IP
     addresses and the log-server path were replaced on 2026-11-21 using the same deterministic
     mapping as tests/fixtures. Public IPs -> RFC 5737; subscriber 100.x pools outside 100.64/10
     -> RFC 2544 198.18.0.0/15. Line endings normalized to LF. -->

# Single-Server Deployment Plan: Rocky Linux 9 (v0.1)

> Put this file in the repo at `docs/deployment/single-server-plan.md`.
> **Owner decision:** production runs on **one physical server**. Record this in an ADR ("single-host production, accepted risks"). The multi-server plan (`production-plan.md`) stays as the future scale-out path.

## 1. What runs on the one server

```
Routers (MikroTik / BNG / Cisco / Huawei) ──syslog──► :514
                                                       │
┌──────────────────────── ONE ROCKY LINUX 9 SERVER ────┼──────────────────────────┐
│  rsyslog (existing, :514)  ──forward copy──►  Vector (127.0.0.1:5514)           │
│                                                   │                             │
│                                       Kafka (single node, KRaft)                │
│                                                   │                             │
│                                  Rust parser + segment writer                   │
│                                     │                         │                 │
│                    Parquet files (/data/parquet)    PostgreSQL (catalog)        │
│                                     │                         │                 │
│                          Go API + web UI  ◄── nginx (HTTPS, mgmt network only)  │
│                                                                                 │
│  Prometheus + Grafana + node_exporter (monitoring)                              │
└─────────────────────────────────────────────────────────────────────────────────┘
                                     │
                       Backups ──► OFF this server (NAS / other site)
```

All services are separate systemd units. They are still installed with **Ansible** (targeting this one host), so the whole server can be rebuilt from git after a disaster.

## 2. Accepted risks (be honest about these)

| Risk | Effect | Mitigation |
|---|---|---|
| Server down (hardware, power, OS) | No log collection **and** no search until fixed. UDP logs sent during the outage are **lost** | UPS, redundant PSU, spare parts, hardware monitoring (IPMI/iDRAC/iLO) alerts |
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
| `/var/lib/kafka` | Kafka buffer | NVMe/SSD RAID1 or RAID10 | Holds a few hours to 1–2 days of raw logs (at 2 GB/min ≈ 2.9 TB/day raw) |
| `/var/lib/pgsql` | PostgreSQL catalog | SSD RAID1 | Small (tens of GB) |
| `/data/parquet` | Compressed searchable data | Large HDD **RAID6** or SSD RAID10 | Size = measured compressed GB/day × retention days × 1.3 headroom |
| `/data/raw` | Raw evidence archive (if kept) | Large HDD RAID6 | Same policy question as D-08 |

All data volumes use **XFS**, encrypted with **LUKS**.

**Sizing comes from measurement.** At 2 GB/min raw and 90 days, the compressed data is roughly 10–90 TB depending on the real compression ratio. Measure before buying disks.

## 4. Same server as the current rsyslog log server (CONFIRMED by owner)

If rsyslog already listens on port 514 on this same server, Vector **cannot** also listen on 514.

**Plan:** leave **rsyslog on 514** as the front door. It keeps writing the existing `<log-archive>/...` files and **also forwards a copy** to Vector on `127.0.0.1:5514`. Routers don't need any change.

**Protect the existing logging. It is the current evidence store:**
- Back up `/etc/rsyslog.conf` and `/etc/rsyslog.d/` before any change. Validate with `rsyslogd -N1` before restarting.
- The forward action gets its **own bounded, disk-assisted queue**. If Vector or Kafka is down or slow, rsyslog must **keep writing the existing files**. The forward must never block or slow the file writing. Queue size and fill level are alerted.
- New-platform data goes on **different disks** from `<log-archive>`. If that is not possible, use hard disk quotas and alerts so the new platform can never fill the old log disk.
- Cap the new services' CPU/RAM with systemd, so the existing rsyslog (2 GB/min of writes) is never starved.
- Rollback = remove the forward snippet and restart rsyslog. The old system is exactly as before.

Preview of the forward snippet. **Do not apply until Phase 1 pilot passes.** The agent finalizes it.
```
# /etc/rsyslog.d/90-forward-isp-platform.conf
action(type="omfwd" target="127.0.0.1" port="5514" protocol="tcp"
       queue.type="LinkedList" queue.filename="fwd_isp_platform"
       queue.maxDiskSpace="50g" queue.saveOnShutdown="on"
       queue.size="200000" queue.timeoutEnqueue="0"
       action.resumeRetryCount="-1")
```

Later, once the new platform is trusted, the old files can be turned off, with rsyslog kept as a forwarder only. Also turn off repeat-message suppression: `$RepeatedMsgReduction off`.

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
| Rust parser + writer | Most CPU (parsing + Zstd compression) |
| Kafka | Disk I/O heavy; moderate RAM (page cache) |
| PostgreSQL | Small: 4–8 GB RAM |
| Go API + DataFusion search | Bursty CPU/RAM during searches. Cap with `MemoryMax` so a big search can't starve ingestion |
| Vector, monitoring | Small |

**Ingestion has priority over search.** If the server is overloaded, searches slow down. Log collection must never stop.

## 7. Path to go-live on one server

1. **Pilot first:** run the platform in a **VM** (or on a spare PC) with replayed log files. Never test on the production box first.
2. Install on the real server with Ansible.
3. **Shadow mode:** rsyslog keeps writing the old files **and** forwards a copy to the new platform. Compare counts and search answers daily for 2–4 weeks.
4. 7-day full-load soak and a **backup restore test** onto another machine.
5. Once trusted, the new platform becomes the main search tool. The old files can be reduced or turned off later, with ISP approval.

## 8. Information needed from the owner

1. Server CPU, RAM, and **disks** (count, size, SSD/HDD, RAID controller?)
2. ~~Same server as current rsyslog?~~ **Yes, confirmed.**
3. Where can **off-server backups** go (NAS, another server, external storage)?
4. Measured real MB/min and EPS (commands given earlier).
