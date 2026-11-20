# ISP Log Management and CGNAT Search Platform

A self-hosted platform that collects syslog and NAT events from ISP routers of different vendors
(MikroTik, Cisco, Huawei and others). It normalizes them into one versioned schema, stores them
compressed, and answers the core CGNAT question: **"which subscriber used public IP X, port Y,
protocol Z at time T?"** All core ingest and storage runs on ISP-owned infrastructure with no
public-cloud dependency.

The authoritative design is
[docs/spec/ISP_Log_Platform_Spec_v1.0.md](docs/spec/ISP_Log_Platform_Spec_v1.0.md).

## Architecture (summary)

Routers send syslog, preferably over TCP/TLS, to a collector. The collector attaches a trusted
device and tenant identity and writes to a durable Kafka buffer. Rust parser workers pick a
vendor-specific adapter for each device and normalize valid records into a versioned Protobuf
canonical event. Anything that fails to parse goes to a quarantine stream; nothing is silently
dropped. Rust segment writers batch events by event-time window into Parquet files compressed with
Zstandard. Each file is published atomically with a checksum and a rebuildable sidecar lookup
index, and is registered in a PostgreSQL catalog (metadata only, never raw events). A Go search API
uses the catalog and indexes to prune candidate files and row groups, then reads only those through
DataFusion/Arrow. The API enforces authentication, tenant isolation, audit and bounded CSV export.

## Phase status

| Phase | Scope | Status |
|-------|-------|--------|
| Step 0 | Dev environment + empty repository foundation | ✅ Done |
| Phase 0 | Requirements freeze: canonical schema v1, ADRs, golden fixtures, capacity plan | 🟡 In progress |
| Phase 1 | Durable ingestion, first parser (MikroTik), segment writer, catalog | ⬜ Not started |
| Phase 2 | CGNAT search, sidecar index, minimal API/UI, CSV export | ⬜ Not started |
| Phase 3 | Multi-vendor parsers and production hardening | ⬜ Not started |
| Phase 4 | Scale-out and product-grade capabilities | ⬜ Not started |

Work proceeds one approved phase at a time (spec section 15).

## Repository layout

| Path | Contents |
|------|----------|
| `docs/spec/` | Specification and phase prompts |
| `docs/adr/` | Architecture Decision Records |
| `docs/dev-setup.md` | How to set up the dev environment; pinned tool versions |
| `proto/` | Protobuf contracts (buf module) |
| `tests/fixtures/` | Golden parser fixtures (anonymized only) |

## Running checks

Prerequisites: see [docs/dev-setup.md](docs/dev-setup.md).

```bash
make help    # list targets
make check   # CI gate: cargo fmt --check, clippy -D warnings, buf lint, cargo deny
make fmt     # format code in place
make test    # run tests
```

Each step is skipped with a message while there is nothing for it to check (no crates or no
`.proto` files yet), so `make check` passes on an empty project.

## Data handling

Never commit secrets, real customer data, real subscriber identifiers or real IP addresses.
Test fixtures must be anonymized, using documentation ranges such as `192.0.2.0/24`,
`198.51.100.0/24`, `203.0.113.0/24`, `2001:db8::/32`, and `100.64.0.0/10` for CGNAT-side
addresses.
