# ADR 0013: UI technology (HTMX vs React + TypeScript): open

- **Status:** Proposed (open decision)
- **Date:** 2026-11-20

## Context

The initial UI needs: login, a CGNAT lookup form, advanced filters, paginated results, CSV export,
device/parser health and an audit view (spec 9). The UI is separate from ingestion. The team size
and front-end skills are not yet known.

## Decision (for now)

No decision before Phase 2. Default proposal: **server-rendered HTML with HTMX from the Go API**,
because the screens are forms and tables, it needs no separate build chain, and it simplifies CSRF,
session and CSP handling (spec 10.3). Revisit if richer interaction is required.

## Alternatives

- **React + TypeScript SPA.** Richer interactivity and component ecosystem; adds a Node toolchain,
  a separate deploy artifact, and token/CORS handling.
- **Embedded admin UI in the Rust query service.** Rejected: mixes concerns; the API owns auth and
  audit.

## Consequences

- Phase 2 must record the choice in a superseding ADR before UI work starts.
