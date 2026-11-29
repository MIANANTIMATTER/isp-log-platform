# Production Deployment Plan: Rocky Linux, Future Multi-Server Scale-Out (v0.2, updated 25 Nov 2026)

> **Status:** this is the **future scale-out path**. Today production is **one server** (`single-server-plan.md`, `DEPLOYMENT_AUTOMATION_SPEC.md`). Use this plan only if the ISP later needs high availability.
> Monitoring is built into our own platform and UI (`isp-monitor`). **No Prometheus, Alertmanager or Grafana** (owner decision, 25 Nov 2026). The collector is our own `isp-forward`, not Vector.
> Put this file in the repo at `docs/deployment/production-plan.md`. It is a planning document. Server counts and sizes are **provisional** until real MB/min, EPS and compression are measured (spec §13).

## 1. Path to production

```
Dev laptop (WSL)  →  CI builds  →  Pilot (1 Rocky server)  →  Staging (small copy of prod)  →  Production (multi-server)
   code + tests      RPM packages    Phase 1–2 testing          upgrade/rollback rehearsal      Phase 3 go-live
```

Rules:
- Production servers **never compile code**. CI builds versioned, checksummed **RPM packages**. Production installs those exact packages.
- Everything is installed by **Ansible**. Nobody hand-edits a production server. To rebuild a server, re-run the playbook.
- Every change goes to **staging first**, then production.
- The **current log server keeps running** until the new platform has proven itself in parallel (§6).

## 2. Production topology (provisional, from spec §3.1)

```
                 Routers (MikroTik / BNG / Cisco / Huawei)
                                │ syslog → one Virtual IP
                    ┌───────────┴───────────┐
               collector-1             collector-2        isp-forward + keepalived (VIP fails over)
                    └───────────┬───────────┘
              ┌─────────────────┼─────────────────┐
           kafka-1           kafka-2           kafka-3     Kafka KRaft, replication 3, min ISR 2
              └─────────────────┼─────────────────┘
                    ┌───────────┴───────────┐
               writer-1                 writer-2          Rust parser + segment writer + Parquet storage
                    └───────────┬───────────┘
                 api-1 (Go API + web UI)   pg-1 (+ pg-2 replica)     search + catalog
                 mon-1 (isp-monitor: metrics, alert rules, Email)
                 backup target (separate server/site)
```

Roughly 10–12 servers or VMs. Hardware sizes are decided **after** measuring real load. One server per role is still a failure point. HA is added where the RPO/RTO agreed with the ISP requires it.

## 3. Rocky Linux 9 base (every server)

| Area | Setting |
|---|---|
| OS | Rocky Linux 9.x minimal, fully patched, same minor version on all nodes |
| Packages | `dnf`; pin versions; local mirror/repo optional |
| **SELinux** | **Keep it Enforcing.** Write proper policy: label data dirs, `semanage port` for syslog ports. Never disable it to "make it work". |
| Firewall | `firewalld` zones per network: device-ingress, data-plane, management, users |
| Time | `chronyd` against the ISP's NTP. Timestamps are evidence, so clocks must be right |
| Users | One non-root system user per service; SSH by key only, named admin accounts, no root login |
| Disks | OS on its own disk; data on separate **XFS** volumes; **LUKS** encryption for data and backups |
| Limits | Raise file-descriptor limits; tune `sysctl` (socket buffers for UDP syslog, vm settings for Kafka) |
| Logs | journald persistent with size caps; service logs as JSON |
| Updates | Monthly patch window; staging first |

## 4. Services and how each is installed

| Service | Install method on Rocky 9 | Runs as |
|---|---|---|
| `isp-forward` (collector) | **Our RPM** from CI | systemd, hardened unit |
| keepalived | dnf (AppStream) | systemd |
| Kafka (KRaft, no ZooKeeper) | Official Apache tarball + Java 17/21 from dnf; Ansible role | systemd `kafka.service` |
| PostgreSQL | Official PGDG repo (pinned major version) | systemd; streaming replica on pg-2 |
| Rust parser/writer | **Our RPM** from CI | systemd, hardened unit |
| Go API + UI | **Our RPM** from CI | systemd behind nginx (TLS) |
| nginx | dnf | reverse proxy, TLS 1.2+/1.3 |
| `isp-monitor` | **Our RPM** from CI | systemd on mon-1 (also reads host disk and SMART health itself) |

Our systemd units use hardening options: `NoNewPrivileges`, `ProtectSystem=strict`, `ReadWritePaths=` for data dirs only, `PrivateTmp`, `MemoryMax`, `Restart=on-failure`.

## 5. Repository pieces the agent will build (in Phase 1–3, not now)

```
deploy/
  ansible/
    inventories/{pilot,staging,production}/hosts.yml + group_vars/
    roles/{base,firewall,selinux,chrony,forward,kafka,postgresql,ingest_writer,monitor,api,nginx,backup}
    site.yml                 # full install
    upgrade.yml              # rolling upgrade, one node at a time
    rollback.yml
  systemd/                   # unit templates
  selinux/                   # custom policy modules
  firewall/                  # firewalld zone definitions
packaging/rpm/               # .spec files for our Rust + Go binaries
docs/runbooks/               # onboarding, disk full, broker down, restore, cert expiry, node replacement
```

Secrets (DB passwords, TLS keys) live in **Ansible Vault** or a secrets manager. They are never in git as plain text.

## 6. Going live safely (cutover)

1. **Build staging.** Run the full Ansible install. Pass acceptance tests AT-01…AT-15 (spec §16).
2. **Build production.** Same playbooks, production inventory.
3. **Run in parallel (shadow mode).** Keep routers sending to the current log server. Configure the current rsyslog to **forward a copy** of every log to the new collector VIP. The old system stays the source of truth.
4. **Reconcile for 2–4 weeks.** Daily: lines received by old vs. new, parsed vs. quarantined, gaps per router. Run real investigations on both systems and compare the answers.
5. **7-day soak test** with all vendors at full load (AT-11). Run a restore drill (AT-13). Check the alerts work.
6. **Switch routers** to send directly to the new VIP, a few routers at a time. Keep the old system receiving a copy for a fallback period.
7. **Retire the old system** only after the ISP signs off and its retention period is covered by the new system.

## 7. Go-live checklist

- [ ] Real MB/min, peak, EPS and compression measured; servers sized from that data
- [ ] Retention (90 days?), RPO/RTO and search SLA approved by the ISP
- [ ] All four vendor parsers pass golden fixtures; quarantine rate understood
- [ ] Received = parsed + quarantined reconciles end to end
- [ ] Backups automated, encrypted, off-host; **restore tested**
- [ ] Monitoring and alerts live in our own UI and by Email (lag, disk %, stalled writer, parse errors, router silent for 5 min)
- [ ] Users/roles set up; audit log working; UI reachable only from the management network/VPN
- [ ] Runbooks written and rehearsed
- [ ] Rollback plan tested on staging

## 8. After go-live (day-2 operations)

- **Upgrades:** CI builds new RPMs, then staging, then rolling upgrade one node at a time with `upgrade.yml`. `rollback.yml` is ready.
- **New router:** add it to the device inventory, then a controlled reload. No code change (AT-01).
- **New vendor/firmware:** new samples, then fixtures, then adapter, then staging, then production.
- **Capacity:** watch disk growth and Kafka lag. Add writer/Kafka nodes before reaching 70–75% disk.
- **Security:** monthly patching, certificate rotation, access reviews, audit review.
