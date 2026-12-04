# ADR 0027: deploy.sh runs the playbook on the server

- **Status:** Proposed (Phase 1 Step 1.12c; not applied to production)
- **Date:** 2026-11-29
- **Decided by:** the owner, 29 Nov 2026 ("decision 1": Ansible runs on the server); `docs/spec/DEPLOYMENT_AUTOMATION_SPEC.md`
- **Changes:** `deploy/deploy.sh`, `deploy/ansible/`, `scripts/e2e_deploy.py`, `make test-deploy`

## Context

The spec asks for one command per environment that checks the server, backs up, installs pinned dependencies,
configures, starts in order, smoke-tests and reports, and that is idempotent. Ansible can run from the dev machine
over SSH, or on the server itself. Running it from WSL would install `ansible-core`, its collections and
`ansible-lint` on the dev machine.

## Decision

1. **The playbook runs on the server itself, with Rocky's own `ansible-core` (2.14.18-5.el9) and built-in modules
   only.** `deploy.sh` on the dev machine builds a release bundle (the playbook, the RPMs, the validation binary,
   `SHA256SUMS` and itself), copies it over SSH and runs `deploy.sh --local` there with sudo. Nothing is installed
   on the dev machine. No collection is downloaded.
2. **Stages are roles, run in order, and any failure stops the run.** 0 preflight, 1 backup, 2 to 5 (Steps
   1.12c2 and 1.12c3), 7 report. Stage 6 (`--connect-logs`) is separate (Step 1.12d) and refused until then.
3. **Preflight is read-only and collects every failure** before it stops, so one run lists every problem. It
   checks Rocky 9 on x86_64, SELinux enforcing, firewalld active, time synchronised, CPU and memory, each required
   mount (a real mount point, enough free space, not on the archive's filesystem), free ports (or held by the
   platform itself on an upgrade), rsyslog running with a valid configuration and the archive being written, the
   configs (`isp-inventory check`), the secret files named in `platform.yaml`, and the bundle's SHA-256 sums.
   Then it prints the plan. `--dry-run` stops there.
4. **Every run is logged** to `/var/log/isp-log/deploy-run-<time>.log`, **backs up** `/etc/rsyslog.conf`,
   `/etc/rsyslog.d` and the platform's config (and the catalog with `pg_dump` on an upgrade) to a new root-only
   directory, and **reports** to `/var/log/isp-log/deploy-<time>.txt`. Nothing old is deleted.
5. **Real inventories are git-ignored** (`deploy/ansible/inventories/*/hosts.yml`). Target values are host
   variables there, so they win over the playbook's defaults.

## Evidence (Step 1.12c1, `make test-deploy`, Rocky 9 test image)

Fresh containers with real separate mounts, rsyslog, ports and the real `isp-inventory`; only SELinux's,
firewalld's and chronyd's state are stand-ins, because a container cannot run them.

| Case | Result |
|---|---|
| Healthy host: syntax check, dry run (plan, no change), full run (backup, report, run log), second run | Pass |
| SELinux permissive | Blocked, named, nothing changed |
| A required mount missing | Blocked, named, nothing changed |
| Port 5432 in use | Blocked, named, nothing changed |
| A data mount on the archive's filesystem | Blocked, named, nothing changed |
| An invalid `devices.yaml` | Blocked, named, nothing changed |
| A release artifact that does not match `SHA256SUMS` | Blocked, named, nothing changed |
| The archive not written for 10 minutes | Blocked, named, nothing changed |
| Three problems at once | All three named in one run |

## Consequences

- The server needs `ansible-core` from Rocky's AppStream; Stage 2 will install it on a first deploy.
- `ansible-lint` is not run yet (it is not packaged for Rocky); the playbook is checked with `--syntax-check` and by
  running it. Adding `ansible-lint` in a container is planned with the Molecule test (Step 1.12e).
- The secret files moved to `/etc/isp-log-platform/secrets/` in the example config, to match the RPMs, the SELinux
  `isp_secret_t` context and the units (they had been `/etc/isp-log/secrets/`).

## Addendum: Stage 2, dependencies (Step 1.12c2a, 2026-12-02)

### Conditions for downloads (owner, 29 Nov and 2 Dec 2026)

The 1.12c2 and 1.12c3 test containers may go online only so far: downloads happen only while the test image is
built, from the named hosts, with checksums from the vendors' own files; the Kafka SHA-512 is pinned in the
repository and Apache's `.asc` signature verified; the Rocky mirror hosts are named and `gpgcheck` stays on;
runtime containers have no route out; no privileged container and no Docker socket; nothing is claimed as tested
that was not. If a download or checksum fails, or a step needs more than this, work stops and the owner is told.

### Decisions

1. **All pins are in `deploy/ansible/artifacts.json`:** URLs, SHA-512 and SHA-256 sums, signing key fingerprints
   and the pinned Rocky package versions.
2. **Hosts:** `archive.apache.org` (Kafka tarball, `.asc`, `KEYS`), `download.postgresql.org` (PostgreSQL 18.7
   RPMs and the PGDG key) and, for the test image's Rocky packages, `dl.rockylinux.org` only. The base image's
   mirror lists, which can send a download to any mirror, are removed. A real target uses its own Rocky
   repositories.
3. **Kafka's signature** must be made by key `062C22C0F467AF9A02D512B5504473FAF80CBBCB`. The fingerprint was taken
   from the first verification against Apache's `KEYS` file on `archive.apache.org`. Compared on 2 Dec 2026: the
   `KEYS` file linked by Apache's Kafka downloads page (`downloads.apache.org/kafka/KEYS`) lists the same
   fingerprint, for Jiunn Yang Huang's apache.org key created 2026-09-16. The page itself prints no fingerprint,
   both files are published by Apache, and `KEYS` does not say which release a key signed.
4. **One verifier** (`roles/dependencies/files/verify_artifacts.py`) runs in the image build and on every Stage 2
   run, before anything is installed.
5. **Only the listed packages are pinned.** Their dependencies come from Rocky's repositories, checked by Rocky's
   signature.
6. **Our own RPMs are not signed** (deferred to the Phase 3 release pipeline, owner, 2 Dec 2026). They are installed in a transaction of their own with every repository
   disabled and the signature check skipped; preflight has already checked them against the bundle's
   `SHA256SUMS`.
7. **`deploy.sh --artifacts DIR`** installs from a directory already on the target and downloads nothing. Without
   it, Stage 2 downloads from the pinned URLs.

### Evidence (`make test-deploy`)

13 of 13 cases on 2 Dec 2026, in containers without a network. The 9 cases of 1.12c1 still pass, now in the new
image.

| Case | Result |
|---|---|
| Healthy host: Stage 2 installs the pinned Rocky packages, PostgreSQL 18.7, Kafka 4.3.2 (its tool runs on the installed Java) and the 6 platform packages; no platform or PostgreSQL unit is enabled | Pass |
| The same host again: no Stage 2 task reports a change | Pass |
| A damaged Kafka tarball, Kafka signature, PGDG package or Rocky package | Each blocked and named; nothing installed |

The image build verified Kafka, 3 PGDG and 50 Rocky packages.

**Found by the test:** the Rocky container base image lacks `rocky-release`'s systemd preset files, so installing
`postgresql18-server` enabled `postgresql-18.service` there. The image build now restores them, as a server has
them. Stage 2 relies on the server's presets for packages that are not ours.

### Not tested

The download path of a real target (the containers have no network), systemd running the services, and SELinux on
a running kernel. The last two are proven only on the pilot machine.

## Addendum: Stage 3, first half: host configuration (Step 1.12c2b1, 2026-12-02)

No service is enabled or started. Role `configure_host`:

1. **Accounts:** the group `isp-monitor-ops`, which `isp-monitor.service` runs with and nothing created before, and
   a `kafka` account.
2. **Data directories** are private to their service: `/data/parquet` and `/data/quarantine` (`isp-writer`, 0700),
   Kafka's data and log directories (`kafka`).
3. **Configuration** is `root:isp-platform 0640`. **Each secret is owned by its one reader, 0400:** the catalog
   password by `isp-writer`, the monitor's by `isp-monitor` (a group would be lost, because the monitor unit
   replaces its primary group). Default alert rules are copied only if there are none.
4. **SELinux:** `install.sh`, run again only when the modules or the script change. Never disabled.
5. **firewalld:** the inventory's port 514 allowlist in **monitor mode** (unknown senders logged, nothing blocked,
   no port opened), applied again when `devices.yaml` changes; then the internal-port check, which stops the run on
   any exposed port.
6. **Kafka:** `/etc/kafka/server.properties` (one KRaft node, loopback only, ADR 0019's flush settings) and
   `kafka.service`, hardened like ours except `MemoryDenyWriteExecute`, which a JVM cannot run with.
7. **Drop-ins** (`50-isp-host.conf`): CPU caps from the host's cores (a share per unit, at least one core; on 16
   cores they equal the units' placeholders), and `After=postgresql-18.service`. The units named
   `postgresql.service`, which PGDG does not install, so they were not ordered after PostgreSQL.
8. **`systemd-analyze verify`** must accept all six units.

Heap, memory limits and CPU shares are placeholders until the pilot (D-18).

### Test stand-ins and what is not tested

`systemctl` (answers `is-active`, accepts `daemon-reload` and `list-units`, refuses the rest), `getenforce`,
`chronyc` and `firewall-cmd` (passed to `firewall-offline-cmd`; `--reload` does nothing) are stand-ins.
`deploy.sh --offline-test-host` puts SELinux into the policy store without loading it, and the report says so.
**Not tested:** systemd running any unit (including whether Kafka runs under its hardening), SELinux enforcement and
relabelling, and a live firewalld.

**Risk for the pilot:** applying the allowlist ends with `firewall-cmd --reload`, which drops any firewall rule that
exists only at runtime. Check for such rules before the first deploy.

### Evidence (`make test-deploy`)

13 of 13 cases on 2 Dec 2026, in containers without a network. On the healthy host, after Stage 3's first half:

| Check | Result |
|---|---|
| Accounts, private data directories, readable configs, each secret readable by its one service only, alert rules | Pass |
| SELinux modules and port 5514 in the policy store (offline) | Pass |
| firewalld permanent configuration (offline): four log rules, no drop rule, no port opened, valid | Pass |
| Kafka loopback only; CPU caps match the core count; ordered after PGDG's unit; all six units verify | Pass |
| Nothing enabled or started | Pass |
| A second run: no `configure_host` task reports a change | Pass |
| A changed `devices.yaml`: the allowlist is applied again | Pass |
| An opened internal port (9092): the run stops and names it | Pass |

## Addendum: Stage 3, second half: Kafka and PostgreSQL (Step 1.12c2b2, 2026-12-02)

Role `configure_services`. Both services are started, because topics, roles, migrations and the inventory need
them. Nothing is enabled: enabling and starting in order is Stage 4 (Step 1.12c3).

1. **Kafka:** storage formatted once (`meta.properties` present means never again), started, restarted only when
   its config or unit changed; topics created only if missing (`isp-kafka topics`, which never changes or deletes
   one).
2. **PostgreSQL 18:** `initdb` once, `listen_addresses = '127.0.0.1'`, `pg_hba.conf` with peer on the local socket
   and `scram-sha-256` on loopback TCP only.
3. **Roles:** `isp_log_migrator` owns the catalog database and may create roles, **but is not a superuser**; its
   password is generated on the server into a root-only file. `isp_log_writer` (`catalog_writer`) and
   `isp_log_monitor` (`monitor_writer`) log in with the passwords in their secret files and nothing more.
   Passwords reach `psql` on its input, never on a command line or in Ansible's output, and are set again only if
   the role cannot log in with its file (`files/ensure-login-role.sh`).
4. **Migrations 1 to 11** as the migration role, then the device inventory (`isp-catalog load-inventory`, which
   refuses a changed file without a higher `config_version`).
5. **The internal-port check runs again** with both services listening.

**Preflight additions (owner, 2 Dec 2026):**
- **firewalld's running and saved rules must agree**, because Stage 3 ends with `firewall-cmd --reload`. Every
  difference is named: a runtime-only rule (a reload would drop it) or a saved-only one (a reload would activate it).
- **A port held on a re-run** is accepted only if a platform account owns the socket (`ss -e`). It had been matched
  by process name, which `ss -p` cannot show without ptrace rights, so a second run in a container refused Kafka
  and PostgreSQL as strangers.

**Found by the test:** `check-internal-ports.sh` counted Kafka's loopback listener, which Java shows as the
IPv4-mapped `::ffff:127.0.0.1`, as exposed. It now accepts that form.

**Test stand-in.** The `systemctl` stand-in starts exactly `kafka` (its own start script, as the `kafka` account)
and `postgresql-18` (`pg_ctl`, as `postgres`), and refuses everything else. **Not tested:** both services under
their systemd units (`kafka.service`'s hardening, PGDG's `postgresql-18.service`), a live firewalld, and SELinux
labels on the running services. These are proven only on the pilot machine.

### Evidence (`make test-deploy`, 14 of 14, 2 Dec 2026)

| Check on the healthy host | Result |
|---|---|
| Topics match the configuration; Kafka and PostgreSQL listen on loopback only | Pass |
| Schema version 11; the migration role is not a superuser | Pass |
| The service roles log in, with no superuser, create-role or create-database right, and the writer is not a monitor writer | Pass |
| Device inventory loaded | Pass |
| Second run: no Stage 3 task changes; Kafka's cluster id unchanged (not formatted again); the catalog is dumped before it (an upgrade) | Pass |
| A changed `devices.yaml` with a higher `config_version`: the firewall allowlist and the catalog inventory are both applied again | Pass |
| An opened internal port stops the run | Pass |
| **New case:** a firewall rule only at runtime: preflight blocks and names it, nothing changes | Pass |

The other 12 cases still pass.

## Addendum: Stage 4, start in order (Step 1.12c3a, 2026-12-03)

Role `start`. PostgreSQL and Kafka must answer (Stage 3 started them for the topics and migrations; here they are
enabled at boot), the topics must match the configuration, then each platform service in the spec's order:
segment writers (one per `segments.writer_shards`), quarantine store, ingest worker, `isp-forward`, `isp-monitor`.
Each is enabled, started if it is not running, and must answer `/ready` with 200 within `isp_ready_timeout`
(120 s) before the next one starts. A running service is restarted only when this run installed new platform
packages or changed its drop-in. The `/ready` ports come from `platform.yaml`. API and nginx come in Phase 2.

**Needed on the pilot, found while building this:** a mail relay on `127.0.0.1:25` (`monitor.email.smtp`).
Without one, `isp-monitor` reports itself not ready after repeated send failures. Preflight does not check it
yet; a proposal for Step 1.12c3b.

**Test stand-in.** The `systemctl` stand-in starts a platform unit by running its installed `ExecStart` as its
`User`, with its `Group` as primary group and the user's own supplementary groups (as systemd does), and
creates its `RuntimeDirectory`. Nothing else of the unit applies: no `Restart=`, no limits, no hardening, no
system-call filter, no watchdog. A small SMTP catcher on `127.0.0.1:25` stands in for the relay. **Not tested:**
systemd running the units. That is proven only on the pilot.

**Found by the test:** the stand-in at first dropped the supplementary groups, so the writer could not read
`platform.yaml`; that was the stand-in's fault, not the units'.

### Evidence (`make test-deploy`, 14 of 14, 3 Dec 2026)

| Check on the healthy host | Result |
|---|---|
| PostgreSQL and Kafka running before the first platform service; the 8 platform services started in the spec's order | Pass |
| All 10 enabled; every `/ready` (writers 9610 to 9613, store 9630, worker 9599, forward 9598, monitor 9620) 200 | Pass |
| The monitor's start email reached the relay | Pass |
| A second run: no `start` task changes, nothing restarted, all still ready | Pass |

## Addendum: Stage 6 and the rollbacks (Step 1.12d, 2026-12-03)

The owner chose (a), 3 Dec 2026: Stage 6 automates the reviewed runbook procedure (ADR 0020) and is tested in
containers; the restart gap is measured on the pilot. Version rollback: owner's decision, 3 Dec 2026.

1. **`deploy.sh --connect-logs`** asks for a typed `CONNECT`, else nothing changes. Role `connect_logs` checks
   `isp-forward`'s `/ready`, runs `preflight-forward.sh` (and `pre-restart-check.sh` when a forward is already
   there), keeps what it replaces, installs the forward and its logrotate file, refuses a configuration that
   `rsyslogd -N1` rejects before any restart, restarts rsyslog and runs a watchdog (`connect_watch.py`, 120 s): the
   archive is written and grows, rsyslog runs, its main queue does not keep growing, the forward's line counter
   rises, and lines from real routers rise. **Any failure rolls the forward back at once** and the report says so.
   An unchanged forward is not touched again.
   **Against false rollbacks (owner, 4 Dec 2026; `connect_watch.py`, unit-tested in `make check`):** a 30 s
   baseline before the restart records whether the archive was written regularly (it grew in every 10 s
   interval); "not written for 30 s", "did not grow" and the line counters apply only if it was. Growth is the
   bytes added to each file during the watch, so a file ageing out or removed by retention never looks like the
   archive stopping. The main queue fails only if it grew at every sample and by more than 10,000 lines.
2. **`rollback.sh --disconnect-logs`** asks for a typed `DISCONNECT`, waits for `pre-restart-check.sh` unless
   `--force`, removes the forward only and confirms the archive is written again.
3. **`rollback.sh --to X --bundle DIR`** deploys release X from its own bundle with downgrades allowed: a new backup
   (kept), its RPMs, Stage 4's ordered restarts with `/ready`. Every bundle records its version and newest
   migration (`VERSION`, `SCHEMA_VERSION`, in `SHA256SUMS`); **preflight refuses any release older than the
   catalog's newest migration**, so nothing restores a dump or rewinds offsets automatically. The manual procedure
   for that case is in `docs/runbooks/deploy.md`.

**Test stand-ins:** a container rsyslog writing the archive from UDP 514 and fed by a local sender; `systemctl` for
rsyslog's restart. The router-lines check is off for the connect (one container cannot send from router
addresses) and on to force the rollback. The watchdog runs 30 s in the test. **Not tested:** real routers, the
restart gap, systemd, SELinux enforcement (pilot).

## Rollback

Delete the bundle on the server (`/var/tmp/isp-deploy`). Stages 0, 1 and 7 change nothing but the backup and
report directories, which are kept.
