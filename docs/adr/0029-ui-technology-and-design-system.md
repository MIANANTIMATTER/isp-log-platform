# ADR 0029: UI technology and design system

- **Status:** Proposed (Phase 2 part 2.0a; waits for the owner's approval). Supersedes ADR 0013 when accepted.
- **Date:** 2026-12-04
- **Decided by:** not yet. The owner settled already: our own UI, no Grafana or other dashboard product, no CDN and
  no Node on the server (25 Nov and 2 Dec 2026, `docs/spec/PHASE2_PROMPT.md`)
- **Numbering:** the Phase 2 prompt calls this ADR 0028; 0028 is the deployment self-test, so the Phase 2 ADRs are
  0029 to 0032 (`docs/phase2-design-gate.md` section 2)
- **Changes (when built):** a new Go service `services/api-go` (part 2.4a), `web/` (templates, static assets, Playwright
  tests), `Makefile`, CI

## Context

The UI is forms and tables for a small team: login, the CGNAT lookup, results, export, audit, alerts, device
status, live logs and admin pages (spec section 9, monitoring spec section 4). It runs on the evidence server,
offline, behind nginx on the management network. Every page that shows subscriber data must be safe by
construction (spec section 10.3; the prompt's UI checklist): auto-escaping, a strict Content-Security-Policy with
no inline script, nothing sensitive in URLs or browser storage.

## Decision

1. **Server-rendered HTML from `isp-api`, using Go's `html/template`.** It escapes by context (HTML, attribute, URL,
   JavaScript, CSS), so a hostile router name or log line is text, never markup. No other template engine.
2. **HTMX for partial updates, plus a small amount of plain JavaScript in files.**
   - HTMX is vendored in `web/static/vendor/` at a pinned version, with its SHA-256 recorded in
     `web/static/vendor/CHECKSUMS` and checked by `make check`. Its licence goes with it.
   - HTMX is configured for the CSP: `includeIndicatorStyles: false` (no injected inline style), `allowEval: false`,
     `allowScriptTags: false`, `selfRequestsOnly: true`. The configuration is a `<meta>` tag, not a script.
   - No inline `<script>`, no `on*=` attributes, no `hx-on`. Our own JavaScript (copy buttons, theme toggle, the
     live-log view) is a few small modules in `web/static/js/`.
3. **Assets are embedded in the `isp-api` binary** (`embed.FS`), served with content-hashed file names and
   `Cache-Control: public, max-age=31536000, immutable`. There is no separate front-end artifact. nginx only
   proxies.
4. **Content-Security-Policy on every response:** `default-src 'none'; script-src 'self'; style-src 'self';
   img-src 'self'; font-src 'self'; connect-src 'self'; form-action 'self'; frame-ancestors 'none'; base-uri 'none'`.
   Also `X-Content-Type-Options: nosniff`, `Referrer-Policy: no-referrer`, `Cross-Origin-Opener-Policy: same-origin`
   and `Permissions-Policy` with everything off. Every page that shows subscriber data sends
   `Cache-Control: no-store`.
5. **Charts are inline SVG drawn by Go on the server.** There is no chart library to vendor, audit or update. The
   charts are a fixed set: time series over 1 h, 24 h, 7 d and 30 d, plus bars and a status strip (monitoring spec
   section 4.3). Each chart has a `<title>`, a `<desc>` and a "show as table" link, so it is readable by screen
   readers. Colour never carries the meaning alone.
6. **The design system is our own CSS in `web/static/css/`, with no CSS framework.**
   - **Tokens** are CSS custom properties: colour, spacing, type scale, radius and elevation.
   - **Themes:** light and dark from the same tokens. The default follows `prefers-color-scheme`; a user's choice is
     stored server-side.
   - **Fonts:** the system UI font and the system monospace font, so there are no font files to vendor. IPs, ports
     and timestamps are monospaced.
   - **Components:** buttons, inputs, selects, tables with sticky headers, tabs, badges (icon, text and colour),
     toasts, modal and drawer, empty state, skeleton loader, pagination and a copy button.
   - `prefers-reduced-motion` is respected.
7. **Live updates:**
   - **Live logs:** Server-Sent Events (ADR 0032).
   - **The alert bell and banner:** an HTMX poll every 15 seconds (configurable). This is simpler than a second
     stream per open tab, and the count is one small request.
8. **Strings live in one English catalogue,** `web/i18n/en.toml`, loaded at start. Templates refer to keys, never
   literal text. Another language is one more file.
9. **Page weight budget, checked in CI by Playwright:**
   - **Budget:** at most 150 KB of our CSS and JavaScript plus vendored assets per page, uncompressed and excluding
     data. HTMX 2 is about 50 KB minified.
   - **Data:** a results page sends only the rows it shows.
   - **Speed:** first meaningful render under 1 second on the container stack. Laptop numbers are not server
     numbers.
10. **Tests:**
    - Go tests for templates and handlers.
    - Playwright (`web/e2e/`, pinned) on the container stack with fictional data.
    - An axe accessibility check on every page (WCAG AA).
    - Screenshot comparison at 1366×768, 1920×1080 and a tablet width.
    - CSP violations fail the test, through a `report-uri` collector in the test stack.
    - Playwright, axe and the Playwright MCP exist on the dev machine and in CI only, never on the server.

## Options considered

| Option | Result |
|---|---|
| **Go templates + HTMX + vendored assets** | **Proposed.** One binary, no build chain for the front end, CSRF and CSP are simple because every request is a same-origin form or HTMX call with the session cookie, and the supply chain is one vendored file |
| React + TypeScript single-page app | Not proposed. It needs Node in CI and a bundler, several hundred npm packages to pin and audit, a JSON API for every screen plus its own client state, and a separate artifact to deploy. It does not remove CSRF handling while cookies are used. It would make highly interactive views easier, but none of our pages need that |
| A chart library (vendored, for example uPlot or Chart.js) | Not proposed. It is one more asset to audit, needs `<canvas>` and script for every chart, and the charts are a fixed small set |
| UI inside the Rust search service | Rejected (as in ADR 0013): `isp-api` owns authentication, authorization and audit |

## Consequences

- The UI ships inside the `isp-api` RPM; upgrading the UI is upgrading `isp-api`.
- Interaction-heavy features (for example drag-to-zoom on charts) are harder; they are not planned.
- Server-side rendering costs CPU in `isp-api`. It is small next to search and measured in 2.10d.
- Strict CSP rules out convenient inline handlers; reviews check for them, and the Playwright CSP check fails on
  them.

## Owner decision needed

Approve Go templates + HTMX (default) or choose the React alternative, **before part 2.8a**. If the owner wants a
specific font, it is vendored with its licence, and the budget changes.
