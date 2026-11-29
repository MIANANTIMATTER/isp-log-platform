# Deployment Automation Spec: One-Command Install on Rocky Linux 9 (v0.1)

> Put this file in the repo at `docs/deployment/DEPLOYMENT_AUTOMATION_SPEC.md`. **Owner requirement** (21 Nov 2026):
> "The system must be **properly checked**. After all checks pass, **push it to the Rocky Linux server**, **install all dependencies**, **connect it to the NAT logs**, and the **system starts OK**."

---

## 1. The flow

```
 ┌──────────────┐   git push   ┌──────────────────────────────┐   tag v1.x.y   ┌────────────────────┐
 │ Dev (WSL)    │ ───────────► │ GitHub CI: ALL CHECKS (§2)   │ ─────────────► │ Release artifacts  │
 │ code + tests │              │ must be 100% green           │                │ binaries + RPMs +  │
 └──────────────┘              └──────────────────────────────┘                │ SHA-256 + SBOM     │
                                                                                └─────────┬──────────┘
                     ./deploy/deploy.sh --target pilot|production --version v1.x.y        │
                                                                                          ▼
 ┌──────────────────────────────── ROCKY LINUX 9 SERVER ─────────────────────────────────────────┐
 │ 0 Preflight (read-only) → 1 Backup → 2 Install deps → 3 Configure → 4 Start in order          │
 │ → 5 Health + smoke test → 6 Connect NAT logs (separate confirmed step) → 7 Verify → Report    │
 │ Any failure: stop. After step 6, failure → automatic rollback of the rsyslog forward.         │
 └───────────────────────────────────────────────────────────────────────────────────────────────┘
```

**One command per environment.** It is **idempotent** (safe to re-run) and is **also used for upgrades** (same command, newer version).

---

## 2. Quality gate: "properly checked" before anything is deployed

A release tag is only created when **all** of these pass in CI:

| Check | Tool |
|---|---|
| Formatting, lint | `cargo fmt`, `cargo clippy -D warnings`, `gofmt`, `go vet`, `buf lint` |
| Schema compatibility | `buf breaking` against the last release |
| Unit + property tests | `cargo test`, `proptest`, `go test` |
| Parser golden fixtures (all vendors with parsers) | fixture checker: every expected output matches |
| Fuzz smoke | `cargo fuzz` short run per parser |
| Integration tests | Kafka + PostgreSQL (Docker in CI): pipeline end to end |
| Failure tests | worker/writer kill, Kafka restart, PG down, disk full (Step 1.11) |
| Reconciliation | received = parsed + quarantined = rows written |
| Alert rules | schema check of `alert-rules.yaml` + rule unit tests with fake metric series (DeviceSilent, PipelineDown, disk…) |
| Configs | JSON Schema + cross-checks (`validate_configs.py`), `isp-forward` config check, `rsyslogd -N1` in a container |
| Deployment code | `ansible-lint`, `--syntax-check`, Molecule test on a **Rocky 9 container/VM** |
| Security | `cargo deny`, `govulncheck`, secret scan, **real-data leak scan** |
| Packaging | RPMs build, install, uninstall cleanly on Rocky 9 |

Then **manual gates** (owner):
1. **Pilot VM:** `deploy.sh --target pilot` passes, plus replayed real logs and the acceptance tests.
2. Owner says "go" for production.

---

## 3. What `deploy.sh` does on the server

### Stage 0: Preflight (read-only; nothing changes if any check fails)
- SSH works; sudo allowed; target is **Rocky Linux 9.x**, x86_64.
- **SELinux = Enforcing**, firewalld running, chronyd synced.
- CPU/RAM meet the minimum; **required mounts exist** (`/var/lib/kafka`, `/var/lib/pgsql`, `/data/parquet`, `/data/quarantine`) with enough free space.
- **Platform data dirs are NOT on the same filesystem as the rsyslog archive** (`<log-archive>`).
- Required ports are free: 5514, 9092, 5432, 8080, 443 (plus the loopback ports of our own services).
- rsyslog running, `rsyslogd -N1` valid, archive is currently being written (newest file < 2 min old).
- `devices.yaml` + `platform.yaml` validate; secrets present on the server (SMTP password, DB passwords, TLS cert).
- Release artifacts downloaded and **SHA-256 verified**.
- Prints a **plan of what will change**. `--dry-run` stops here (Ansible `--check --diff`).

### Stage 1: Backup
- Copy `/etc/rsyslog.conf` + `/etc/rsyslog.d/`, existing platform configs, and (on upgrade) a `pg_dump` of the catalog → `/var/backups/isp-log/<timestamp>/`.

### Stage 2: Install dependencies (pinned versions)
| Component | Source |
|---|---|
| Base packages: `java-21-openjdk-headless`, `nginx`, `chrony`, `policycoreutils-python-utils`, `tar`, `zstd`, `smartmontools` | Rocky repos (dnf) |
| PostgreSQL 18 | PGDG repo |
| Kafka 4.3.2 | Apache tarball, checksum verified |
| `smartmontools` (read by our own `isp-monitor`) | Rocky repos (dnf) |
| **Our services** (forward, ingest-worker, segment-writer, **isp-monitor**, api, CLIs) | **our RPMs** from the release |

### Stage 3: Configure
- System users per service; directories and permissions.
- **SELinux:** file contexts, `semanage port` for custom ports, our policy module. Never disabled.
- **firewalld:** 514 only from the router ipset (generated from `devices.yaml`; **monitor mode** until L1 enforcement is approved), 443 only from the management network, everything else on loopback.
- systemd units with hardening + `MemoryMax`/`CPUQuota` (priority: rsyslog > ingestion > search).
- Kafka: KRaft format (first install only), config, topics with retention.
- PostgreSQL: init (first install), least-privilege roles, **migrations**, load device inventory.
- `isp-forward` config (listen 127.0.0.1:5514, envelope, Kafka producer).
- `isp-monitor` config: `alert-rules.yaml`, email (SMTP from the secret file). **No Prometheus, Alertmanager, Grafana or exporters (owner decision 25 Nov 2026).**
- nginx HTTPS (Phase 2 UI/API).

### Stage 4: Start in dependency order (each waits for healthy, with a timeout)
`PostgreSQL → Kafka → topics check → segment-writer → ingest-worker → isp-forward → isp-monitor → API → nginx`

### Stage 5: Health + smoke test (before touching rsyslog)
- Every unit `active`; `/health` + `/ready` OK on every service.
- **Synthetic self-test:** inject a synthetic MikroTik line (tenant `_selftest`, documentation IPs) into `isp-forward` on loopback. Verify it reaches Kafka, then is parsed, written to Parquet, and registered in the catalog (and, from Phase 2, is **searchable**). The self-test data is kept separate from real tenants.
- Inject one malformed line, and check it lands in quarantine.
- Send a **test alert email**; check that `isp-monitor` reaches every service's `/metrics`.
- Any failure → stop, show the logs, leave rsyslog untouched.

### Stage 6: Connect NAT logs (separate, explicitly confirmed)
- Runs only with `--connect-logs` **and** a typed confirmation (`type CONNECT to continue`).
- Installs `/etc/rsyslog.d/90-forward-isp-platform.conf` (forward copy with its own bounded disk queue), validates with `rsyslogd -N1`, restarts rsyslog.
- **Watchdog for 120 s:**
  - ✅ the archive is **still being written** (new lines in the current minute file)
  - ✅ rsyslog has no errors and its main queue is not growing
  - ✅ platform counters rise for real routers (`isp_device_lines_total`)
- If any ❌ → **automatic rollback**: remove the snippet, restart rsyslog, check the archive is healthy, report.

### Stage 7: Verify & report
- Per-router table: last seen, lines/min, parsed %, quarantined % (reasons).
- Service status, disk usage, versions installed, URLs (UI), and where the logs and the backup are.
- Report saved on the server: `/var/log/isp-log/deploy-<timestamp>.txt`.

---

## 4. Commands (from the dev machine in WSL)

```bash
./deploy/deploy.sh --target pilot      --version v1.0.0 --dry-run        # show the plan
./deploy/deploy.sh --target pilot      --version v1.0.0                  # install + start + smoke test
./deploy/deploy.sh --target pilot      --version v1.0.0 --connect-logs   # attach NAT log forward
./deploy/deploy.sh --target production --version v1.0.0                  # same, on the real server
./deploy/status.sh   --target production                                 # health of everything
./deploy/rollback.sh --target production --to v0.9.0                    # previous version
./deploy/rollback.sh --target production --disconnect-logs               # remove forward only
```

Inventories: `deploy/ansible/inventories/{pilot,production}/hosts.yml`. Real IPs live there, so the folder is **git-ignored** (only `*.example.yml` is committed). Secrets: Ansible Vault, or root-owned files on the server.

---

## 5. Safety rules
1. **Pilot first, always.** Production deploys only a version that passed on the pilot.
2. **The rsyslog archive is never put at risk.** It is only touched in Stage 6, with a backup, validation, a watchdog and automatic rollback.
3. No step disables SELinux or opens the firewall wider than the spec.
4. PostgreSQL migrations are forward-only and tested. A `pg_dump` is taken before every upgrade.
5. Every run is logged. A failed run leaves the server in a known state (previous version still running, or nothing changed).
6. Deploying the same version twice changes nothing (idempotent).

---

## 6. Where this fits in the plan

| When | What |
|---|---|
| Step 1.12 | `deploy.sh` stages 0–5 + 7 for the **pilot VM**, Ansible roles, RPM packaging, `status.sh`, `rollback.sh`, Molecule tests |
| Step 1.12 | Stage 6 (`--connect-logs`) tested on the pilot with a local rsyslog fed by replayed log files |
| Phase 2 | Adds API/UI/nginx to the playbook (monitoring and alerts pages are in our own UI); the smoke test includes a search |
| Phase 3 | CI release pipeline (tags → RPMs → GitHub Release), backup jobs, upgrade path tested |
| Go-live | `deploy.sh --target production`, then `--connect-logs` → shadow mode |

## 7. Acceptance
- On a **fresh Rocky 9 VM**: one command installs everything, all services healthy, smoke test passes.
- Re-running changes nothing.
- Preflight blocks: SELinux off, missing mount, port in use, data dir on the archive disk, bad config.
- `--connect-logs`: archive keeps writing. A simulated failure triggers automatic rollback.
- Upgrade v1.0.0 → v1.0.1 and rollback both work, with no data loss.
