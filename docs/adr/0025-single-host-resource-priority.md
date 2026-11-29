# ADR 0025: Resource priority and unit hardening on the single host

- **Status:** Proposed (Phase 1 Step 1.12a1; not applied to production)
- **Date:** 2026-11-29
- **Decided by:** `docs/spec/SINGLE_SERVER_DEPLOYMENT.md` (owner), `docs/spec/PHASE1_PROMPT.md` Step 1.12a
- **Changes:** the five systemd units under `deploy/systemd/`

## Context

The platform runs on the same server as the existing rsyslog, which writes about 2 GB/min of archive. The spec
requires that one service can never starve the others, that rsyslog is never starved, and that ingestion has
priority over search: "rsyslog > ingestion > search". It also asks for hardened units, one system user per
service. The units already had `MemoryMax`, no capabilities, a read-only system and loopback-only networking.

**rsyslog's own unit must not be touched** (owner's rule). So rsyslog's priority comes from giving our services
less, not from giving rsyslog more.

## Decision

1. **rsyslog wins under contention.** rsyslog keeps systemd's default `CPUWeight` and `IOWeight` (100). Every
   platform service gets 50 and `Nice=5`. Search (Phase 2) will get less than ingestion, so the order holds.
2. **Under memory pressure the kernel ends our services first.** `OOMScoreAdjust=300` on each.
3. **Every service is capped.** `MemoryMax` stays as before, with `MemoryHigh` at about 85% of it so reclaim starts
   early. `CPUQuota` caps each service: forward 400%, worker 800%, each writer shard 400%, quarantine store 200%,
   monitor 100%. **These CPU caps are placeholders** until the server's cores are known (D-18): Ansible sets the
   real values with drop-ins (Step 1.12c). Memory caps are confirmed on the pilot.
4. **More hardening.** `SystemCallFilter=@system-service` and `~@privileged`, `SystemCallErrorNumber=EPERM`,
   `UMask=0077` (the data directories are already `0700`), `ProtectProc=invisible`.

## Evidence (Step 1.12a1, Rocky 9 test image, systemd 252)

| Unit | `systemd-analyze security --offline` before | After |
|---|---:|---:|
| `isp-forward.service` | 3.1 | 1.4 |
| `isp-ingest-worker.service` | 3.1 | 1.4 |
| `isp-segment-writer@.service` | 3.1 | 1.4 |
| `isp-quarantine-store.service` | 3.1 | 1.4 |
| `isp-monitor.service` | 3.1 | 1.4 |

Lower is safer. `systemd-analyze verify` loads every unit with no warning. Both checks run in the forward suite's
`config` scenario, which fails if a unit warns or its exposure rises above 2.0.

## Not yet proven

These units have been checked statically, not run. WSL does not run them under systemd. The system-call filter,
`ProtectProc`, the weights and the caps are proven at run time when the services run under systemd in a Rocky 9
VM or container (Step 1.12e, Molecule). A system call our binaries need and the filter refuses would show there
as `EPERM`, and is fixed by allowing that call, never by dropping the filter.

## Rollback

Each setting can be removed with a drop-in under `/etc/systemd/system/<unit>.d/`, without editing the unit.
