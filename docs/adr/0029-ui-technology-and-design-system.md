# ADR 0029: UI technology and design system

- **Status:** **Accepted: option A** (owner, 5 Dec 2026, after the mockups of part 2.0a3). Supersedes ADR 0013.
  The owner also approved cutting the fonts with `fonttools` on the dev machine (done in 2.0b1: 318 KB to 92 KB).
- **Date:** 2026-12-04 (revised the same day after the owner's review)
- **Decided by:** the owner, 5 Dec 2026 (option A). Settled before that:
  - our own UI, with no Grafana or other dashboard product;
  - no CDN, no external origin and no Node on the server;
  - the look of a professional log and security platform (owner, 4 Dec 2026). Wazuh and Graylog are the reference
    for layout ideas only: no copied code, logos, icons or branding;
  - dark theme by default with a light option;
  - every font, icon and chart file bundled in the repository and served from our own origin.
- **Numbering:** the Phase 2 prompt calls this ADR 0028; 0028 is the deployment self-test, so the Phase 2 ADRs are
  0029 to 0032 (`docs/phase2-design-gate.md` section 2)
- **Design:** the UI design direction is `docs/phase2-design-gate.md` section 6
- **Changes (when built):** a new Go service `services/api-go` (2.4a), `web/` (templates, static assets, Playwright
  tests), `Makefile`, CI

## Context

The pages the owner asked for need real client-side interaction, which server-drawn SVG cannot give:
- **Charts:** time series with hover values and drag-to-zoom.
- **Search:** a histogram above the results that narrows the window by dragging, expandable result rows, a field
  sidebar, filter pills, and a global time-range picker.

The UI runs on the evidence server, offline, behind nginx on the management network, with a strict
Content-Security-Policy that allows only our own origin. Every page that shows subscriber data must be safe by
construction: auto-escaping, no inline script, nothing sensitive in URLs or browser storage.

## Sizes measured (4 Dec 2026, from the npm packages, not from a CDN)

| File | Version, licence | Minified | gzip -9 |
|---|---|---|---|
| uPlot `uPlot.iife.min.js` + `uPlot.min.css` | 1.6.32, MIT | 51.1 KB + 1.9 KB | 22.0 KB + 0.8 KB |
| HTMX `htmx.min.js` | 2.0.11, 0BSD | 52.2 KB | 16.8 KB |
| Apache ECharts `echarts.min.js` (full) | 6.1.0, Apache-2.0 | 1,121.9 KB | 367.9 KB |
| Apache ECharts `echarts.simple.min.js` | 6.1.0, Apache-2.0 | 500.3 KB | 168.9 KB |
| React `react.production.js` + React DOM `react-dom-client.production.js` | 19.3.1, MIT | 18.0 KB + 625.2 KB as shipped (not minified) | 4.6 KB + 110.5 KB |

React's files are shipped unminified for bundlers. A bundler's minified size would be smaller; that is **not
measured** here and would be measured if option B were chosen.

**The page-weight budget** (prompt: recorded and checked in CI) is proposed as three parts:
- **Script and style:** at most **150 KB** of JavaScript and CSS per page, uncompressed, vendored files included and
  data excluded.
- **Fonts:** at most **250 KB** of woff2 in total. They are loaded once and cached as immutable, so they are not
  counted per page.
- **Icons:** at most **30 KB** for the icon sprite.

## Options

### Option A: Go templates + HTMX + uPlot (bundled) + our own small JavaScript modules

1. **Rendering:** `html/template` renders every page on the server and escapes by context. HTMX swaps parts of the
   page: tables, pagination, expanded rows and the bell.
2. **Charts:** **uPlot 1.6.32 (MIT)**. It has time series and bars, a hover cursor with live values, drag-to-zoom on
   the time axis built in, and cursor sync between charts.
   - **Donut charts:** uPlot has none. They are SVG drawn by Go, with CSS hover highlight, a native tooltip and
     keyboard-focusable segments next to a legend table. That needs no JavaScript.
   - **Zoom and the time picker:** a zoom or a histogram drag sets the global time range, shown in the time picker
     and as a filter pill. It is never applied silently.
3. **Our own JavaScript:** plain ES modules in `web/static/js/`, each with one job: the time picker, filter pills,
   the field sidebar, chart set-up and teardown on HTMX swaps, copy buttons, the theme toggle, the live-log view.
   The estimate is a few hundred lines in total; Playwright tests cover each module.
4. **Budget:** HTMX 52.2 KB + uPlot 53.0 KB = **105.2 KB**, which leaves about 45 KB for our CSS and JavaScript
   under the 150 KB budget.
5. **CSP:** unchanged, `'self'` only. uPlot sets element styles through the DOM (allowed by CSP) and its CSS is a
   file. HTMX is configured with `includeIndicatorStyles: false`, `allowEval: false`, `allowScriptTags: false` and
   `selfRequestsOnly: true`. No inline script and no `on*=` attributes.
6. **Strengths:**
   - one Go codebase, and assets embedded in the `isp-api` binary;
   - no Node build in CI for the product;
   - a tiny supply chain: two vendored files with recorded SHA-256;
   - CSRF and sessions are plain same-origin forms with the session cookie;
   - a page works, with less interaction, if a script fails.
7. **Risks:**
   - **JavaScript sprawl:** the client-side interaction (pills, field sidebar, histogram drag, zoom-to-time-picker)
     is hand-written. Without discipline it can turn into scattered JavaScript. Mitigation: one module per feature,
     a size budget, and Playwright tests per module.
   - **HTMX swap lifecycle:** charts must be set up again and torn down on `htmx:afterSwap`. That is a known source of
     leaks; a module and tests handle it.
   - **uPlot's narrow scope:** no pie, no maps, no heat maps. Anything beyond time series and bars is SVG drawn by
     us.
   - **Fewer people know HTMX than React.** That matters if another team takes the UI over.

### Option B: React + TypeScript single-page application (bundled), Go JSON API

1. **Rendering:** React renders in the browser from a JSON API served by `isp-api`. The build output (Vite and the
   TypeScript compiler, run in CI only) can still be embedded in the Go binary, so there is no separate artifact on
   the server.
2. **Charts:** the same uPlot through a thin wrapper, so the charts cost the same in both options. React-specific
   chart libraries (Recharts, for example) are larger and pull in more dependencies.
3. **Budget:**
   - React + React DOM alone ship as 643 KB unminified (115 KB gzip). Their minified size is not measured.
   - With a router, data fetching, uPlot and our own code, the 150 KB script budget cannot be met. It would have to
     be raised, likely to about 300 KB or more; that is an estimate.
4. **Strengths:**
   - client state (pills, field sidebar, zoom, saved searches, live view) fits React's component model naturally;
   - a large ecosystem and many developers who know it;
   - TypeScript types for the API.
5. **Risks:**
   - **A Node toolchain** in CI and on the dev machine, and a dependency tree of hundreds of npm packages at build
     time. Each must be pinned, audited (`npm audit`, licence check) and updated. That is a supply-chain surface on
     an evidence platform.
   - **Two codebases (Go and TypeScript)** and a JSON contract for every screen. Every endpoint needs its own JSON
     authorization tests, as well as the page tests.
   - **CSRF still needs handling,** because cookies carry the session. XSS protection depends on never using
     `dangerouslySetInnerHTML`; a lint rule and review enforce that.
   - **Without JavaScript,** no page works.
   - Larger and slower first load on old office PCs. The LAN makes this small, but it is measured either way.

## Recommendation

**Option A** (Go templates + HTMX + uPlot), for these reasons:
- the smallest supply chain and attack surface on the evidence server;
- one language;
- the budget can be met;
- the interaction the owner asked for is achievable with uPlot plus a few small modules.

Option B would become the better choice if the UI later grows much richer client-side views, such as a correlation
graph or a drag-and-drop dashboard editor. Neither is planned.

The mockups (2.0a3) are built as option A would build them: plain HTML, CSS, bundled uPlot and small modules. **The
look comes from the CSS and the layout, which would be the same in both options.** The mockups test the design and
uPlot's interaction, not the framework choice.

## Common to both options

- Fonts, icons and charts are bundled in the repository under `web/static/vendor/`, each with its licence and a SHA-256
  checked by `make check`. **Proposed:**
  - **Fonts:** Inter (OFL-1.1) for the UI and JetBrains Mono (OFL-1.1) for IPs, ports and raw lines, as woff2, Latin
    subset.
  - **Icons:** Lucide (ISC) as one SVG sprite holding only the icons used.
  - No logo or icon from another product.
- **The Content-Security-Policy on every response:** `default-src 'none'; script-src 'self'; style-src 'self';
  img-src 'self'; font-src 'self'; connect-src 'self'; form-action 'self'; frame-ancestors 'none'; base-uri 'none'`.
  - **Other headers:** `nosniff`, `Referrer-Policy: no-referrer`, `Cross-Origin-Opener-Policy: same-origin`, and a
    `Permissions-Policy` with everything off.
  - **`Cache-Control: no-store`** on pages with subscriber data.
- **Strings** live in one catalogue, `web/i18n/en.toml`.
  - **Encoding:** UTF-8 everywhere.
  - **Layout:** CSS uses logical properties (`margin-inline-start`, `inset-inline-end`), so Urdu right-to-left can
    be added later with `dir="rtl"` (owner, 4 Dec 2026).
- **Tests:**
  - Playwright on the container stack with fictional data;
  - axe on every page (WCAG AA, in both themes);
  - screenshots at 1366×768, 1920×1080 and a tablet width;
  - a CSP-violation collector that fails the test;
  - the page-weight budget checked in CI.
- Playwright and the Playwright MCP run on the dev machine and in CI only, never on the server.

## Consequences

- **Option A:** the UI ships inside the `isp-api` RPM, and the client-side modules are ours to maintain.
- **Option B:** a Node build is added to CI and the script budget is raised. It is still embedded in `isp-api`.
- **Either way,** the design system (section 6 of the gate document) and the mockups carry over unchanged.

## Owner decision needed

Option A or B, after the mockups (2.0a3) and before part 2.8a. Approval of the bundled fonts and icons (Inter,
JetBrains Mono, Lucide) and of the three-part page-weight budget.
