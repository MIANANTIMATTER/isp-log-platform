# ADR 0018: Device inventory, controlled reload and content admission

- **Status:** Proposed (implemented in Phase 1 step 1.6)
- **Date:** 2026-11-22

## Context

ADR 0010 makes the inventory the only source of a record's tenant, vendor and parser, and the owner's
source admission policy adds layered checks. Step 1.6 must let an operator add a router, disable it,
change a NAT pool or change an alert threshold with no code change and no restart of ingestion. A
mistake in that file must never stop ingestion or let a wrong subscriber into a lookup answer.

## Decision

**One validated file.** `configs/devices.yaml` is the source of truth and stays git-ignored. Loading
runs the embedded JSON Schema, then cross-record rules: unique ids, known tenants, canonical addresses,
no overlapping NAT pools unless both devices share a group, and known notification groups.

**Controlled reload.** A complete new snapshot is built and validated first, then swapped in one step.
A worker uses one snapshot per batch and never waits for a reload. On any error the running version
stays active. A changed file must carry a higher `config_version`.

**Catalog copy and audit.** `isp-catalog load-inventory` copies the file into `devices` in one
transaction and records who changed which fields. Version and audit tables are append-only, even for
their owner. A device removed from the file is retired, never deleted.

**Admission order.** L3 and L4 run in `process_record`. L5 runs in `process_admitted`, so the golden
parser fixtures stay independent of NAT pools.

| Layer | Failure | Enforce mode | Monitor mode |
|---|---|---|---|
| L3 identity | Unknown, disabled, wrong name, bad envelope | Quarantine | Quarantine |
| L4 format | No parser, wrong format, oversized, bad encoding, parse errors | Quarantine | Quarantine |
| L5 content | NAT IP outside the pools, clock skew | Quarantine | Keep, flag `ADMISSION_WOULD_QUARANTINE` |
| L5 content | Source outside subscriber ranges | Keep, flag `SRC_RANGE_UNEXPECTED` | Same |

**Monitor mode** exists because a NAT pool guessed from a short sample could otherwise hide real
traffic. A flagged record is stored for review, but **search must never use it for a CGNAT answer**.
Phase 2 must filter on this flag and test it. L3 and L4 failures have no trustworthy parsed record, so
they are quarantined in both modes.

**`NO_PARSER`** is a new quarantine reason (schema addition, number 21). An enabled device may have
`parser: null`. Its lines are kept with their device attached, even if their header format is unknown,
and are replayed once a parser exists.

**Metrics.** Per-device series use label values from the inventory only. Every other sender shares one
`unknown` series, so forged sources cannot create unbounded metrics. Step 1.10 adds the HTTP endpoint.

## Alternatives

- **Hand-written validation only.** Rejected: the schema would drift from the code. The same schema
  file is used at runtime and in CI.
- **Read the inventory from PostgreSQL at runtime.** Rejected for now: ingestion would depend on the
  database to resolve devices.
- **Quarantine everything in monitor mode.** Rejected: it hides real traffic while the inventory is
  still unconfirmed, which is what monitor mode exists to avoid.

## Consequences

- `jsonschema` 0.62.0 is added with its HTTP resolver disabled. One transitive crate is MIT-0, allowed
  as a single-crate exception in `deny.toml`.
- Until Phase 2 filters the flag there is no search, so a flagged record cannot reach an answer.
- Sender IPs are not in archive files. Real enforcement needs the confirmed list (D-30).
