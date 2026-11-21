# ADR 0004: Canonical schema in Protobuf with a schema registry and compatibility rules

- **Status:** Proposed
- **Date:** 2026-11-20

## Context

Several vendors and formats must normalize into one record that downstream components (segment
writer, index, query, API) rely on. The record will evolve (new vendors, fields), while old Parquet
files and Kafka records must stay readable for the full retention period. Spec sections 5.2 and 5.4
require a versioned Protobuf contract with a schema registry and compatibility rules.

## Decision

- The contract is `proto/canonical/v1/event.proto`, package `canonical.v1`, messages
  `CanonicalEvent`, `QuarantineRecord`, `IngestRef`. Human documentation:
  `docs/schema/canonical-v1.md`.
- Every record carries `schema_version` (= 1 for `canonical.v1`) plus `parser_id` and
  `parser_version`.
- **Compatibility rules within v1** (enforced by `buf breaking`, FILE rules, in CI against the
  base branch):
  1. Additive and optional changes only. New fields get new numbers.
  2. Never change a field's number, type, name, or meaning; never reuse a number or name.
     Removed fields are added to `reserved` (numbers and names).
  3. New enum values may be added. Consumers must handle unknown values (treat as unspecified /
     other) and must not fail.
  4. Field semantics are documented before use; a field whose meaning changes is a new field.
- **Breaking changes** require a new package (`canonical.v2`), a superseding ADR, a migration and
  dual-read plan for Parquet and Kafka, and tests.
- **Schema registry:** Kafka records carry the schema identity. Phase 1 uses a minimal registry
  (the `proto/` module at a git tag + a `schema_version` field, with a file-descriptor set
  published as a build artifact). A networked registry (e.g. Buf Schema Registry self-hosted or
  an Apicurio/Confluent-compatible registry) is evaluated in Phase 1 step 1.7; choosing one is
  recorded in a follow-up ADR.
- **IP representation:** canonical text (IPv4 dotted quad; IPv6 RFC 5952), never IPv4-mapped IPv6.
  See `docs/schema/canonical-v1.md` section 3 for the justification. Storage uses a derived
  16-byte binary form (ADR 0005).

## Alternatives

- **Avro + Confluent registry.** Strong schema evolution, but weaker multi-language codegen for
  Rust and Go than Protobuf, and the spec names Protobuf.
- **JSON with JSON Schema.** Human-friendly but larger, slower, and evolution rules are not enforced
  by tooling as `buf breaking` does.
- **Arrow schema only.** Good for storage, but not a wire/contract format between services.
- **IP as `bytes` (16-byte) in the contract.** Compact and unambiguous, but makes every golden
  fixture and debug output unreadable (base64), which hurts review of parser correctness. Kept as
  the storage/index form instead.

## Consequences

- `buf lint` and `buf breaking` gate every change to `proto/`.
- Rust types are generated (`crates/common`) with prost; proto3 JSON via pbjson for fixtures.
- Golden fixtures (`tests/fixtures/**/*.expected.json`) are the executable contract the Phase 1
  parser must reproduce.
