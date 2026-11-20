# ADR 0002: Rust for the data plane, Go for the API

- **Status:** Proposed
- **Date:** 2026-11-20

## Context

The data plane must parse, validate, normalize, sort, compress and write a sustained raw input of
about 33 MB/s (2 GB/min; possibly 67 MB/s, see D-02), on the order of 100,000-250,000 events per
second at the measured ~274-byte mean line size. That requires predictable latency, bounded memory
and safe handling of adversarial input. The API/UI layer is I/O-bound: authentication, authorization,
validation, audit, streaming CSV export. Spec section 14 recommends Rust for the data plane and Go
for the API.

## Decision

- **Rust** for every component on the event path: parser adapters, normalizer, segment writer,
  sidecar index builder, ingest workers, and the selective query engine (DataFusion/Arrow are Rust
  libraries).
- **Go** for the search/admin API service (spec section 9). The API calls the Rust query component
  over a defined boundary (in-process FFI is not planned; a local gRPC/HTTP service boundary is the
  default, to be fixed in Phase 2).
- Shared contracts are Protobuf (`proto/`), not language-specific types.
- Python is allowed only for helper tooling (config/fixture validation, anonymization), never in
  the data path (spec section 14).

## Alternatives

- **All Rust (API in axum or similar).** Viable; one toolchain fewer. Not chosen because the spec
  names Go for the API, and Go's standard library is a strong fit for auth/session/streaming HTTP.
  Can be revisited by a superseding ADR if the Rust/Go boundary proves costly.
- **All Go.** Rejected for the data plane: GC pauses and less control over memory layout, and the
  Arrow/DataFusion/Parquet stack is most mature in Rust.
- **JVM (Kafka Streams / Flink).** Rejected: heavier operational footprint on self-hosted nodes;
  the spec baseline is Rust.

## Consequences

- Two toolchains (pinned in `rust-toolchain.toml` and `docs/dev-setup.md`) and two CI paths.
- A clear process boundary between the API and the query engine must be designed in Phase 2
  (latency, cancellation, result streaming, back-pressure).
- Parser safety is easier to achieve: no unchecked memory access, explicit bounds.
