# ADR 0012: Sidecar lookup index (open, to be benchmarked in Phase 2)

- **Status:** Proposed (open decision D-10)
- **Date:** 2026-11-20

## Context

The primary query is `public_ip + public_port + protocol + time range`. Parquet min/max statistics
alone are weak for this: a NAT pool of a few addresses with all ports appears in every row group
(spec 6.3, 7.3). The spec requires a rebuildable sidecar index to narrow candidate files and row
groups.

## Decision (for now)

- A per-segment sidecar index file (`index-<writer>-<sequence>.idx`) maps
  `(public_ip, public_port, protocol)` (plus a coarse time bucket) to row-group references.
- Requirements fixed now: rebuildable from the Parquet file alone; versioned format; checksum stored
  in the catalog; never the evidence store; a missing or corrupt index degrades to a slower scan, not
  to wrong results.
- **The structure is open.** Candidates to benchmark in Phase 2 on real cardinality and query mix:
  sorted sparse index, hash index, Bloom/xor filters per row group, B-tree-like file, or sorting the
  segment by public endpoint so Parquet statistics become selective.

## Alternatives

- **No sidecar; rely on Parquet statistics and page indexes.** Only viable if the segment sort
  order is by public endpoint; to be benchmarked.
- **A separate serving database (ClickHouse, OpenSearch).** Only with benchmark justification
  (spec 14).

## Consequences

- Phase 2 must produce a benchmark report (candidate segments, scanned bytes, p50/p95/p99) before
  this ADR moves to Accepted.
