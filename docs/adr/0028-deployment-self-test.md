# ADR 0028: The deployment self-test

- **Status:** Proposed (Phase 1 Step 1.12c3b; not applied to production)
- **Date:** 2026-12-03
- **Decided by:** the owner, 3 Dec 2026 (enabled and isolated; reserved id `_selftest`; a deploy-owned
  `selftest.yaml`; a fixed ingest id with a strict catalog lookup); `docs/spec/DEPLOYMENT_AUTOMATION_SPEC.md`
  section 3, Stage 5
- **Changes:** `crates/common` (id validation), `crates/inventory`, `crates/catalog` (migration 12),
  `crates/monitor`, `crates/forward-receiver`,
  `deploy/ansible` (roles `configure_host`, `preflight`, `smoke`, `report`)

## Context

Stage 5 must prove, before rsyslog is touched, that a line injected into `isp-forward` on loopback reaches Kafka,
is parsed, written to Parquet and catalogued, and that a malformed one reaches quarantine. The worker accepts a
line only from a device in the inventory, so the self-test needs a device and a tenant of its own, kept apart from
real routers and real tenants.

## Decision

1. **A deploy-owned `selftest.yaml` next to `devices.yaml`.** Stage 3 installs it, `root:root 0644`: readable by
   the services, writable by none of them. Every service loads it with the shared loader, the same way, when it
   loads `devices.yaml`; a missing file means no self-test.
2. **The loader accepts exactly one tenant and one device, both `_selftest`, with documentation addresses only**
   (192.0.2.0/24, 198.51.100.0/24, 203.0.113.0/24, 2001:db8::/32), and refuses anything else: a second device, a
   wrong tenant, another address, an address any router uses. **An operator's `devices.yaml` may not use any id
   that starts with `_`.** The shared validation of envelopes, events and quarantine records
   (`common::validation::is_tenant_or_device_id`) and the catalog's checks (migration 12) admit exactly
   `_selftest` as a tenant or device id, and nothing else starting with `_`; collector and parser ids keep the
   strict rule. **Found by the deploy test:** without this, the worker quarantined both self-test lines as
   `INVALID_ENVELOPE`.
3. **The device is enabled.** A disabled device's lines are quarantined as `DEVICE_DISABLED` and would prove
   nothing beyond the worker.
4. **It is isolated.** Its address (198.51.100.254) is left out of the port-514 allowlists; it has no silence
   alert and is left out of the monitor's device checks, the device metrics, the forward's per-source counts and
   the catalog sync's device counts; normal search (the two search views) and quarantine listing, export and
   replay never return its rows. Reconciliation still counts its lines, so no line is ever unaccounted for.
5. **The self-test file is versioned by the deployment, not by `config_version`.** A reload applies a changed
   `selftest.yaml` without a higher `config_version`; the operator's file keeps its rule. `isp-catalog
   load-inventory` keeps the self-test tenant and device in step at every load, outside the operator's versions.
6. **`isp_inventory_info{sha256,selftest}`** on the forward's, the worker's and the monitor's `/metrics` shows which
   inventory each loaded. Its only labels are the operator file's hash and whether the self-test is loaded; it
   must never gain others.
7. **Stage 5 sends through `isp-forward` on loopback only** (one HTTP batch in rsyslog's frame format), never
   through rsyslog, port 514 or the archive. The two lines have **fixed ingest ids**. A strict catalog lookup comes
   first and only what is missing is sent, so a repeat deploy adds no rows; the report then says the rows already
   existed and the path was not re-proven this run.
8. **Preflight blocks without a mail relay** on `monitor.email.smtp`: `isp-monitor` would not become ready.

## Evidence

Unit and integration tests, and `make test-deploy` (see the handoff and the step's commit for the counts):
the loader's refusals (a second device, a wrong tenant, a non-documentation address, a leading `_`, a router's
address), the reload rule, the exclusions from device metrics and allowlists, the worker and the monitor
agreeing on `isp_inventory_info`, the catalog sync without an operator version, search and quarantine export
leaving the self-test out, the file's ownership, the smoke test's first run and its repeat.

## Consequences

- The address 198.51.100.254 and the pool 198.51.100.240/29 are reserved for the self-test.
- The self-test's segment and quarantine record stay in the data and are reachable by an admin only.
- systemd running the services is still proven only on the pilot.

## Rollback

Remove `/etc/isp-log-platform/selftest.yaml`: every service then loads the operator's inventory alone at its next
reload or start. Migration 12 is forward-only; its rows stay and remain invisible to search.
