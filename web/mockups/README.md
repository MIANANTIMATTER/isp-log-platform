# UI mockups (Phase 2 part 2.0a3)

Static pages that show the proposed look (`docs/phase2-design-gate.md` section 6, ADR 0029 option A). **Fictional
data only:** RFC 5737 and 198.18.0.0/15 addresses, invented router and PPPoE names. They are not the product: no
server, no login, no real search.

- `search.html`: CGNAT search with results (histogram, field sidebar, an expanded row with parsed fields and the
  raw line).
- `devices.html`: device status.
- `alerts.html`: alerts with the detail drawer (acknowledge and silence).
- `overview.html`: the platform overview dashboard.

**Viewing:** serve `web/` on loopback, for example `python3 -m http.server 8765 --bind 127.0.0.1 --directory web`, then
open `http://localhost:8765/mockups/`. Fonts load only over HTTP, not from `file://`.
- `?theme=light` shows the light theme.
- `?demo=1` puts a hover cursor and a drag selection on the charts, for screenshots.
- Each page shows its count of Content-Security-Policy violations at the bottom. It must be 0.

**Regenerating:** the pages are written by `generate.py` (`python3 -I web/mockups/generate.py .`). Edit the generator,
not the HTML. `css/app.css` and `js/app.js` are edited directly.

**Assets:** only `../static/vendor/`: uPlot, Inter, JetBrains Mono and Lucide, checked by `make check-vendor`. The CSP
is `'self'` only: no inline script, no style attributes, no external origin.
