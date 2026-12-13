# Runbook: deploy, connect the logs, roll back

`deploy/deploy.sh` and `deploy/rollback.sh` (ADR 0027, ADR 0028). They run the playbook on the server itself with
Rocky's own `ansible-core`; every run is logged in `/var/log/isp-log/deploy-run-<time>.log` and reported in
`/var/log/isp-log/`. **Pilot first, always. Never run the tests of this repository on the production server.**

## 1. Prerequisites on the server

- Rocky Linux 9, SELinux enforcing, firewalld and chronyd running; the mounts of `isp_required_mounts`.
- **A mail relay on `monitor.email.smtp`** (usually `127.0.0.1:25`, for example Postfix relaying to the ISP's
  mail server). Preflight blocks without one.
- `platform.yaml`, `devices.yaml` and the secret files under `/etc/isp-log-platform/`.
- **Leave out the `search` section of `platform.yaml` until part 2.10 packages `isp-search`.** With it, preflight
  demands its secret, and `isp-monitor` alerts that `isp-search` is down (`docs/runbooks/search.md`).
- **Leave out the `api` section too until part 2.10 packages `isp-api`.** With it, `isp-monitor` polls `isp-api`
  and alerts `ApiDown` (`docs/runbooks/metrics.md` section 5).

## 2. Deploy or upgrade

```bash
deploy/deploy.sh --target pilot --version X.Y.Z --dry-run     # preflight and the plan; nothing changes
deploy/deploy.sh --target pilot --version X.Y.Z               # stages 0 to 5 and 7
```

Stage 5 sends the deployment self-test's two lines to `isp-forward` on loopback (ADR 0028). On a repeat deploy the
report says the self-test rows already existed and the path was not re-proven.

## 3. Connect the NAT logs (Stage 6)

```bash
deploy/deploy.sh --target pilot --version X.Y.Z --connect-logs     # asks you to type CONNECT
```

It checks that `isp-forward` is ready and that the forward's queue fits its own filesystem, installs rsyslog's
forward, validates it with `rsyslogd -N1`, watches the archive for 30 s, **restarts rsyslog**, and watches for
120 s: the archive is still written and grows, rsyslog runs and its main queue does not keep growing, and lines
from real routers reach the platform. If the archive was quiet before the restart (no line in some 10 s), its
writing and the line counters are not checked, and the report says so.
**Any failed check rolls the forward back at once** (rsyslog restarted again without it) and reports it. Each
restart can lose UDP lines before rsyslog sees them (ADR 0020); run it when traffic is lowest.

### Pilot day: the BNG line check (must pass before the forward is switched on for good)

The forward sends RFC 5424 lines (the BNG) as received (`%rawmsg%`, ADR 0020 decision 11). **That template is
UNCONFIRMED:** it rests on exported sample files, not on the archive. A forwarded copy exists only after Stage 6
connects, so the check runs straight after the first connect, while the forward is still on trial:

1. Before connecting, look at how the archive writes lines (read-only; nothing restarts):
   `rsyslogd -N1 -o /tmp/rsyslog-full.conf && grep -n -B1 -A3 "template\|ActionFileDefaultTemplate\|omfile" /tmp/rsyslog-full.conf`.
   If RFC 5424 lines are not written as received, do not connect: change `IspArchiveLineRfc5424` in
   `deploy/rsyslog/90-forward-isp-platform.conf` (and the test archive in `scripts/e2e_forward.py`) to the archive's
   template, and pass the local suites first.
2. Connect (Stage 6, above) and let BNG lines arrive for a few minutes.
3. Compare real BNG lines from the archive with their forwarded copies, byte for byte (reads the archive only,
   prints counts, never log content):
   ```bash
   /opt/isp-log-platform/bin/isp-segment-writer verify-raw --config /etc/isp-log-platform/platform.yaml \
     --archive-root <log-archive> --event-type nat_session --sample 1000 --require-pass
   ```
   It passes only when `sampled` is at least 1 and `exact_matches` equals `sampled`. `sampled` 0 means no BNG line
   became a session row, which is what a wrong template causes (the lines are quarantined instead).
4. **If it fails, disconnect** (`deploy/rollback.sh --target pilot --disconnect-logs`), change the template as in
   step 1, pass the local suites, and connect again. The archive is never changed by any of this.
5. Record the result, and the archive's template, in ADR 0020 decision 11; only then is the template confirmed.

## 4. Disconnect the NAT logs

```bash
deploy/rollback.sh --target pilot --disconnect-logs            # asks you to type DISCONNECT
deploy/rollback.sh --target pilot --disconnect-logs --force    # even when pre-restart-check.sh says NOT SAFE
```

It removes the forward only. `isp-forward` keeps running and the forward's saved queue stays in
`/var/lib/rsyslog/isp-forward`. Without `--force` it waits for in-flight batches first; with it, they may be lost
from the forwarded copy (`isp-kafka audit` finds them; the archive is not affected).

## 5. Roll back a version

```bash
deploy/deploy.sh --build-bundle /var/tmp/bundle-X.Y.Z ...      # from that release's checkout, kept with the release
deploy/rollback.sh --target pilot --to X.Y.Z --bundle /var/tmp/bundle-X.Y.Z
```

It runs that release's deployment: preflight, a new backup (kept), that release's RPMs, and Stage 4 restarts every
service in order, each `/ready` before the next.

**Preflight refuses when the catalog has a migration that release does not know.** The catalog is forward-only
(ADR 0017). Nothing restores a dump or rewinds committed offsets automatically (owner, 3 Dec 2026).

### Going back across a migration: manual, with the owner only

Prefer to roll **forward**: fix the problem and deploy a newer release. If going back is unavoidable:

1. The owner approves it in writing.
2. Stop the platform in reverse order: `isp-monitor`, `isp-forward`, `isp-ingest-worker`,
   `isp-quarantine-store`, `isp-segment-writer@*`. rsyslog keeps writing the archive.
3. Take a new `pg_dump -Fc isp_log_catalog`, and keep the dump the upgrade's backup took
   (`/var/backups/isp-log/<time>/isp_log_catalog.dump`).
4. Restoring that older dump **rewinds the writers' and the worker's committed positions**. Segments written since
   the dump stay on disk but are no longer catalogued, and Kafka holds their input only within its retention.
   Before restoring, list what would be lost with `isp-catalog reconcile` (report only) and `reconcile-range` over
   the time since the upgrade.
5. Restore, install the older release with `rollback.sh --to`, then reconcile the whole time since the upgrade
   against the archive and backfill any gap from the archive (`docs/runbooks/rsyslog-forward.md`, section 6).

This procedure is untested; it is an accepted open item for the pilot (`docs/acceptance/phase1.md`).
