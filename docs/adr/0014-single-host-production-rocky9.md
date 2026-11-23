# ADR 0014: Single-host production on Rocky Linux 9 (accepted risks)

- **Status:** Accepted (owner decision, recorded in `docs/spec/PHASE1_PROMPT.md` and
  `docs/deployment/single-server-plan.md`). RPO/RTO remain open (D-07).
- **Date:** 2026-11-21

## Context

The spec treats one host as development or pilot only (spec 2.2, 3.1). The owner has decided that
production runs on **one physical Rocky Linux 9 server with SELinux enforcing**, the same server
that already runs rsyslog on port 514 and writes the current log archive
(`<log-archive>/YYYY/MM/DD/HH/MM.log`). That archive is today's evidence store and must keep working.

## Decision

1. All services run on the one host as separate, hardened systemd units, installed by Ansible so the
   host can be rebuilt from git.
2. **Ingress** (receiver changed from Vector to `isp-forward` by ADR 0020): existing rsyslog on :514 -> forwarded copy -> Vector on `127.0.0.1:5514` -> Kafka ->
   Rust workers. Routers are not reconfigured.
3. **The existing archive has priority over the platform.** The forward uses its own bounded,
   disk-assisted queue. If the platform is slow or down, rsyslog keeps writing files; when the queue
   is full the *forward* drops, never the file write. Those drops are counted, alerted and recovered
   from the archive (Phase 1 steps 1.8 and 1.10).
4. Platform data lives on volumes separate from the archive, or under hard quotas if that is not
   possible. systemd `MemoryMax`/`CPUQuota` protect rsyslog from the platform, and ingestion from
   search.
5. Kafka is a **single KRaft node** (ADR 0003). Kafka, PostgreSQL and other internal ports listen on
   loopback only. Traffic that never leaves the host may be plaintext; everything else keeps the
   spec's TLS rules.
6. Backups go **off the server** and restores are tested. The target is open (D-23).
7. Go-live order: pilot VM with replayed files -> install -> shadow mode for 2-4 weeks -> 7-day soak
   and restore test -> trusted. Rollback is removing the rsyslog forward snippet.
8. The multi-server design (`docs/deployment/production-plan.md`) stays as the scale-out path.

## Accepted risks

| Risk | Effect | Mitigation | Residual |
|---|---|---|---|
| Server down | No collection and no search; UDP logs sent meanwhile are lost | UPS, redundant PSU, spares, hardware alerts | **No HA** |
| Disk failure | Data loss on that volume | RAID on every volume, hot spare | Multi-disk or controller failure |
| One Kafka copy | No broker redundancy; power loss can lose records already acknowledged but not yet on disk | RAID, short retention, reconciliation and backfill from the rsyslog archive | Gap until backfilled |
| Whole server lost | Everything on it is gone | Off-server backups, tested restores | Data since the last backup |
| Resource contention | rsyslog or ingestion could starve | Per-service limits, separate volumes, alerts at 70/80/90% disk | Must be proven under load |
| Platform fills the archive disk | Current evidence store stops | Separate volumes or quotas | None if enforced |
| Upgrades | Downtime | Short windows, tested on the pilot VM first | Planned gaps |

## Alternatives

- **Multi-server from the start** (spec 3.1). Better availability; rejected by the owner for now.
- **Vector takes over port 514.** Rejected: puts the existing evidence path at risk and needs a
  riskier cutover.
- **No Kafka; parse straight from the rsyslog files.** Simpler on one host, but loses the replay and
  backpressure boundary the Phase 1 design relies on. The archive remains the recovery source.

## Consequences

- We must not claim HA, zero loss, or a throughput figure until end-to-end tests on the actual
  hardware prove it (spec 17.1).
- Disk I/O is shared by rsyslog files, Kafka and Parquet, so the capacity plan must measure them
  together.
- `configs/platform.example.yaml` now models this deployment, and the validator enforces its rules.
