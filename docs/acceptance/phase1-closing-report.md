# Phase 1 closing report

**Date:** 2026-12-04. **Branch:** `phase-1`. **Last code:** c92e9e9 (gate CI green).

**The gate verdict for Step 1.12d is c92e9e9's CI run**, not 34873f5's: 34873f5's pipeline gate job was cancelled
when c92e9e9 was pushed before it finished (CI cancels a branch's running run on a new push). c92e9e9 contains all
of 34873f5's code; its run passed every gate job (pipeline 18 of 18) and the not-gate job (3 of 3). Detailed results:
[acceptance table](phase1.md), [failure coverage](../failure-coverage.md), [handoff](../handoff.md).

Phase 1 built the ingestion platform for the ISP's NAT logs on one Rocky Linux 9 server: rsyslog's forward into
`isp-forward`, Kafka, the MikroTik parser in `isp-ingest-worker`, Parquet segments with a PostgreSQL catalog,
durable quarantine, reconciliation, `isp-monitor`, and a one-command deployment with rollbacks. Search and the UI
are Phase 2.

Nothing has been applied to a production server or a live router.

## 1. Proven here (laptop, containers and CI)

All with fictional data, except the real sample, which stayed read-only outside the repository and was used only in
memory-only containers.

| Area | What is proven | Evidence |
|---|---|---|
| Parsing | Every field of every golden fixture; all 21 quarantine reasons produced through the worker's real path | Unit tests; pipeline `fixtures` |
| No silent loss | Every archive line has exactly one output, or is a counted discard or still queued; 0 unexplained in every pipeline scenario | Every pipeline scenario ends with `reconcile`; real sample, 920,806 lines, monitor and enforce mode: 0 unexplained |
| Exactly once | Output and offsets in one Kafka transaction; segments and offsets in one PostgreSQL transaction; replays never double-count | `worker-kill`, `writer-kill`, `rebalance`, `overlap`, `repeated-ids` (one unexplained CI failure, see section 4), `identical`, `quarantine-replay` |
| Durability under failures | Restart and crash of every service, Kafka and PostgreSQL down, disk full, a long forward outage | Pipeline and forward suites; the forward's archive-impact runs |
| The archive is never put at risk | Six archive-impact conditions at 200 MB/min, 200,000 lines each: the archive complete, 0 main-queue discards, input never delayed | Full-size forward suite (1.12e) |
| Byte-exact retrieval | Sampled rows equal their archive lines byte for byte | Every pipeline scenario; real sample: 20,000 of 20,000 |
| Range reconciliation | Archive minutes against segments and the quarantine store, also after Kafka retention removed the data | Pipeline `range` (ADR 0024) |
| Monitoring and alerts | Every service's `/metrics`, `/health`, `/ready`; `isp-monitor` rules and alert email, including `OffsetsUnstable` | `device-silent`, `hostile-input`, `long-outage`; unit tests |
| Size | The full-size suite: 45 of 45 scenarios at 200,000 lines (18 pipeline gate, 3 crash and outage, 24 forward) | 1.12e, binaries at 34873f5 |
| Packaging | RPMs install and uninstall cleanly; nothing enabled by installing | `make test-rpm` |
| Deployment | Preflight blocks every bad host it is built for and changes nothing; pinned, verified dependencies; configuration; start in order with `/ready`; the deployment self-test; connecting and disconnecting the logs with an automatic rollback; version rollback without a migration, refused across one; a second run changes nothing | `make test-deploy` in containers (ADR 0025 to ADR 0028) |
| Security basics | Loopback-only internal ports, checked; secrets readable by one service each; the forward port reachable only by rsyslog's account; forged and malformed frames quarantined | Forward `config`, `forged`; deploy tests |

## 2. Proven only on the pilot

None of these can be proven on the laptop or in containers. Each is in the acceptance table's open items.

- **systemd running every unit,** with its limits, hardening, system-call filter and watchdog (stand-ins here).
- **SELinux enforcing and a live firewalld** (configured offline here).
- **Real disks:** forwarded-copy discards during an outage; Kafka's flush behaviour.
- **A hard Kafka crash under its real systemd unit,** `transaction.version` 2 against 1, and the real stall rate.
- **Stage 6 with real rsyslog and real routers' lines,** the router-lines check on, and the UDP gap of an rsyslog
  restart measured. **The watchdog was tested in containers only with 30 to 60 second windows and with the
  router-lines check off** (one container cannot send from router addresses; it was turned on only to force a
  rollback). **The production setting, 120 seconds with the router-lines check on, is proven only on the pilot.**
- **The deployment smoke test under systemd,** and Stage 2's download path on a real target.
- **Throughput at 2 GB/min.** The laptop reached at most 94,538 lines/s against 121,700 needed (D-35).
- **Rolling back across a catalog migration,** rehearsed once with the owner.
- **No backup has ever been restored** (spec section 11.4); a restore test is needed before production
  ([D-23](../open-questions.md), [D-07](../open-questions.md), [D-08](../open-questions.md)).

## 3. Open items accepted by the owner

| Item | Accepted | State |
|---|---|---|
| A hard Kafka kill mid-transaction can leave the worker's offset commit unstable; the worker then waits | 3 Dec 2026 | No record lost. Detected by `OffsetsUnstable`; the runbook keeps Kafka's abort as a last resort (it leaves copies in `normalized.events`; the writer keeps each record once in segments). Cause investigated on the pilot (ADR 0021) |
| Forwarded-copy discards during an outage (69 counted in one CI run, not reproduced) | 3 Dec 2026 | The archive kept every line; every discard is counted and now attributed by range reconcile. Pilot test on real disks |
| Rolling back across a catalog migration | 3 Dec 2026 | `rollback.sh --to` refuses it; a manual procedure with the owner (`docs/runbooks/deploy.md`) |
| The crash and outage scenarios are not a CI gate | 3 Dec 2026 | They run on every push; their real proof is on the pilot (`CLAUDE.md`) |
| Signing our own RPMs | 2 Dec 2026 | Deferred to the Phase 3 release pipeline; installed after the bundle's SHA-256 check |
| Stage 2's download path on a real target is untested | 2 Dec 2026 | Only installation from a prepared directory is tested |
| Kafka's signer fingerprint confirmed through Apache's `KEYS` file only | 2 Dec 2026 | The downloads page prints no fingerprint |
| `raw_message` kept in every row | 25 Nov 2026 (D-20) | Until D-08 (archive checksums, backup, retention) is settled |
| A possible deadlock at revocation, recorded and not changed | 29 Nov 2026 | Not observed; a watchdog exit would restart the worker safely (ADR 0021) |

## 4. Known, not yet explained

**Both of these are still unexplained, even though both passed in the full-size run (1.12e) and in every CI run
since.** A pass does not explain a failure that came once.

- **`repeated-ids` on CI effba0f:** a test container stopped during set-up. Not reproduced; the harness now names
  the container and why. Watching.
- **`long-outage` on CI 7a20e8b:** see section 3. Diagnostics in place, watching.
- **The `kafka-restart` stall's cause** (section 3) is suspected in Kafka, unproven; the pilot settles it.

## 5. Open decisions for the owner and the ISP

The questions without an answer in [`docs/open-questions.md`](../open-questions.md). The ones that block go-live:

- **D-18** the server's hardware (CPU caps, memory limits and Kafka's disk budget are placeholders until then).
- **D-23** off-server backups and **D-07** the RPO and RTO; **D-08** the archive's retention and checksums.
- **D-26** SMTP details for alert email; **D-38** how a total failure of the one server is noticed.
- **D-30, D-33, D-34** sender addresses, NAT pools and subscriber ranges per router, before enforce mode
  (**D-27**).
- **D-35** real forward capacity; **D-02** the real input rate.
- **D-36** what else restarts rsyslog on the log server; **D-13** rsyslog's repeat suppression; **D-24** how long
  the forward may be down before backfill.

**Needed before the Phase 2 parts that use them:** **D-14** who may see PPPoE usernames and full NAT mappings (before
the roles in 2.4c); **D-04** legal retention (before exports and audit retention); **D-06** the search SLA (set after
the pilot benchmark).

Engineering items carried into Phase 2: **D-10** sidecar index structure, **D-28** `chrono` pulled in indirectly.

## 6. Next

1. Pilot Rocky 9 VM (D-18): `deploy.sh --target pilot`, then each item of section 2, then `--connect-logs` with
   replayed and then real router lines.
2. The owner's "go" for production only after the pilot passes (DEPLOYMENT_AUTOMATION_SPEC section 5).
