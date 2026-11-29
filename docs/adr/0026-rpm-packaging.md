# ADR 0026: RPM packaging for the Rocky 9 pilot

- **Status:** Proposed (Phase 1 Step 1.12b; not applied to production)
- **Date:** 2026-11-29
- **Decided by:** `docs/spec/PHASE1_PROMPT.md` Step 1.12b, `docs/spec/SINGLE_SERVER_DEPLOYMENT.md`
- **Changes:** `packaging/rpm/isp-log-platform.spec`, `scripts/e2e_rpm.py`, `make rpm`, `make test-rpm`

## Context

Step 1.12b asks for RPMs of the services and the command-line tools that install and uninstall cleanly on a
Rocky 9 container. Ansible (Step 1.12c) installs them and then configures and starts the services in order. The
spec's rules apply: one system user per service, configs and data are never lost, and nothing starts by itself.

## Decision

1. **Six packages from one spec.** `isp-log-platform-common` (accounts, directories, SELinux and firewall files,
   `status.sh`, the rsyslog forward files, example configs, runbooks), `isp-forward`, `isp-ingest-worker`,
   `isp-segment-writer` (with the writer and quarantine-store units, which share its binary), `isp-monitor` and
   `isp-log-platform-cli` (`isp-catalog`, `isp-kafka`, `isp-inventory`, `isp-replay`, `isp-parse`,
   `isp-segment`). Each service package requires the same version of `common`.
2. **The binaries are the tested ones.** The RPMs hold the static musl binaries of `make build-static`. Debuginfo,
   stripping and RPM's other rewriting are turned off, so the installed bytes are the bytes every test ran.
3. **Layout.** Binaries in `/opt/isp-log-platform/bin`, units in `/usr/lib/systemd/system`, the shipped files in
   `/opt/isp-log-platform/share`. `/etc/isp-log-platform` and its `secrets/` are `0750 root:isp-platform`. Real
   configs and secrets are never shipped, only examples.
4. **Accounts.** `isp-forward`, `isp-worker`, `isp-writer` and `isp-monitor`, each with its own group, as the units
   require, and all in the group `isp-platform` so they can read the config. They are kept on uninstall, the
   usual RPM rule, so file ownership on the data disks stays valid.
5. **Installing never enables or starts a service.** The `common` package ships a preset that disables every
   platform unit, so this holds whatever the host's own preset policy is. Ansible enables and starts them in
   order. Upgrading does not restart a service.
6. **Uninstalling stops and disables the services and removes only the packages' files.** It never touches
   `/data`, the real configs, the secrets, the logs or the accounts.

## Evidence (Step 1.12b, Rocky 9 test image)

`make test-rpm` builds the six RPMs and then, in a fresh container without network:

| Check | Result |
|---|---|
| All six packages install | Pass |
| The four accounts exist, each in `isp-platform` | Pass |
| Every binary answers `--version` | Pass |
| Every installed unit passes `systemd-analyze verify` | Pass |
| No service is enabled after installing | Pass, after a fix: `%systemd_post` follows the host's preset policy, and without a "disable" preset it enabled four services. The `common` package's own preset now disables them |
| `/etc/isp-log-platform` and `secrets/` are `0750 root:isp-platform` | Pass |
| Uninstall leaves no package and no package file | Pass |
| An operator's config, secret, data file and log survive the uninstall | Pass |

## Consequences

- The server needs `policycoreutils-python-utils` (for `semanage`), which `common` requires.
- An upgrade must be followed by an ordered restart, which `deploy.sh` does (Step 1.12c).
- Signing the RPMs and a local repository are not part of Phase 1.

## Rollback

`rpm -e` the packages, or install the previous version's RPMs. Neither touches data, configs or secrets.
