# ADR 0001: Record architecture decisions

- **Status:** Accepted
- **Date:** 2026-11-20

## Context

This platform has many decisions that are hard to reverse: the canonical schema, the segment
format, the index design, retention, and durability semantics. The specification
(`docs/spec/ISP_Log_Platform_Spec_v1.0.md`, section 17.1) requires that the schema and segment
format never change without an ADR, a compatibility plan and tests. Work is also done phase by
phase, possibly by different people or coding agents, so the reasons behind each decision must be
written down where the code is.

## Decision

We record architecturally significant decisions as Architecture Decision Records (ADRs), in the
lightweight format described by Michael Nygard.

- ADRs live in `docs/adr/` as `NNNN-short-kebab-title.md`, numbered sequentially and never reused.
- Each ADR has: **Status**, **Date**, **Context**, **Decision**, **Consequences**.
- Status is one of: `Proposed`, `Accepted`, `Rejected`, `Deprecated`, `Superseded by ADR NNNN`.
- Once accepted, an ADR is not rewritten. To change a decision, write a new ADR that supersedes it
  and update the old one's status line only.
- A change that replaces architecture, changes the canonical schema or segment format, or adds a
  new storage/search engine must include an ADR in the same change.

## Consequences

- Reviewers and later contributors can see why the system is shaped the way it is.
- There is a small, deliberate amount of extra work per significant decision.
- The ADR list is the index of open and settled decisions. Spec section 17 items (D-01 to D-10)
  should each end up resolved by an ADR.
