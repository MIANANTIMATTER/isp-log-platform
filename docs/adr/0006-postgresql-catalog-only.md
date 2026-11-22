# ADR 0006: PostgreSQL holds the catalog and metadata only

- **Status:** Proposed
- **Date:** 2026-11-20

## Context

The platform needs transactional metadata: tenants, devices, parser versions, segments and their
lifecycle, IP-range pruning metadata, users/roles, search and export audit, retention jobs
(spec section 8). Event volume (on the order of 10^10 records per day) is far beyond what a
row-store should hold, and the spec forbids storing raw events in PostgreSQL (spec 8, 17.1).

## Decision

- PostgreSQL stores **only** control-plane and metadata entities: `tenants`, `devices`,
  `parser_versions`, `segments`, `segment_ip_ranges`, `users`/`roles`, `search_audit`, `exports`,
  `retention_jobs`.
- **No raw or normalized NAT events, ever**, including quarantine payloads (they live in
  `quarantine_root`; the catalog may index quarantine files, not their records).
- Writes are batched per segment, never per event.
- Schema changes go through versioned migrations (a small built-in runner, ADR 0017).
- Least-privilege roles: writer (segment registration), reader (search), admin (inventory),
  auditor (read-only audit). TLS between hosts (`sslmode=verify-full`), encrypted backups.
- Credentials are never in config files; `catalog.password_file` points to a root-owned file.

## Alternatives

- **SQLite per node.** Simpler, but no concurrent multi-node writers, weaker HA and access control.
- **etcd / Consul for metadata.** Not designed for relational queries (time-range pruning, audit).
- **Store the catalog in Parquet metadata only.** Rejected: no transactions, so "searchable only
  after commit" cannot be guaranteed.

## Consequences

- PostgreSQL availability gates publication: if it is down, writers back-pressure and nothing new
  becomes searchable (spec 11.3).
- Query plans and indexes for `segments` (tenant, event_type, time range) must be tested at
  realistic segment counts (about 288 windows/day x shards x tenants).
