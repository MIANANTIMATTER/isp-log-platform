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

## Rollback

Delete the bundle on the server (`/var/tmp/isp-deploy`). Stages 0, 1 and 7 change nothing but the backup and
report directories, which are kept.
