# ADR 0001: Record architecture decisions

- **Status:** Accepted
- **Date:** 2026-11-20 (amended 2026-11-20 in Phase 0: added the *Alternatives* section required by
  the Phase 0 ADR format; the decision is unchanged)

## Context

This platform has many decisions that are hard to reverse: the canonical schema, the segment
format, the index design, retention, and durability semantics. The specification
(`docs/spec/ISP_Log_Platform_Spec_v1.0.md`, section 17.1) requires that the schema and segment
format never change without an ADR, a compatibility plan and tests. Work is also done phase by
phase, possibly by different people or coding agents, so the reasons behind each decision must be
written down where the code is.

## Decision

We record architecturally significant decisions as Architecture Decision Records (ADRs).

- ADRs live in `docs/adr/` as `NNNN-short-kebab-title.md`, numbered sequentially and never reused.
- Each ADR has: **Status**, **Date**, **Context**, **Decision**, **Alternatives**, **Consequences**.
- Status is one of: `Proposed`, `Accepted`, `Rejected`, `Deprecated`, `Superseded by ADR NNNN`.
  Open items stay `Proposed` until the project owner accepts them; they are never marked
  `Accepted` by the author alone.
- Once accepted, an ADR is not rewritten. To change a decision, write a new ADR that supersedes it
  and update the old one's status line only.
- A change that replaces architecture, changes the canonical schema or segment format, or adds a
  new storage/search engine must include an ADR in the same change.

## Alternatives

- **No ADRs, rely on commit messages and the spec.** Rejected: rationale gets lost across phases
  and agents, and the spec explicitly requires ADRs for schema and format changes.
- **A single design document that is edited over time.** Rejected: it hides when and why a
  decision changed; superseding ADRs keep that history.
- **Heavier templates (e.g. MADR with full option scoring).** Not needed at this size; can be
  adopted later without renumbering.

## Consequences

- Reviewers and later contributors can see why the system is shaped the way it is.
- There is a small, deliberate amount of extra work per significant decision.
- The ADR list is the index of open and settled decisions. Spec section 17 items (D-01 to D-10)
  are tracked in `docs/open-questions.md` and each should end up resolved by an ADR.
