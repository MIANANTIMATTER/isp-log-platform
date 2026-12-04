// ISP Log Platform: shared script for the 2.0a3 mockups. Fictional data only, generated here from a fixed seed.
// No inline script anywhere (CSP script-src 'self'); styles are set only through the DOM (CSSOM), never as text.
"use strict";

(function () {
  // ---- Theme: dark by default; ?theme=light for the light option (the real UI stores the choice server-side). ----
  const params = new URLSearchParams(location.search);
  document.documentElement.dataset.theme = params.get("theme") === "light" ? "light" : "dark";

  // ---- CSP violations are counted and shown, so a screenshot proves there were none. ----
  let violations = 0;
  document.addEventListener("securitypolicyviolation", function (e) {
    violations += 1;
    const out = document.getElementById("csp-count");
    if (out) out.textContent = String(violations) + " (" + e.violatedDirective + ")";
  });

  // ---- Fictional data: a fixed seed, so every screenshot is the same. ----
  let seed = 20261204;
  function rand() { seed = (seed * 1103515245 + 12345) % 2147483648; return seed / 2147483648; }
  const NOW = Date.UTC(2026, 11, 4, 10, 0, 0) / 1000; // 2026-12-04 10:00 UTC = 15:00 Asia/Karachi
  const TZ = "Asia/Karachi";

  function css(name) { return getComputedStyle(document.documentElement).getPropertyValue(name).trim(); }
  function series(points, step, base, wave, noise) {
    const xs = [], ys = [];
    for (let i = 0; i < points; i++) {
      const t = NOW - (points - 1 - i) * step;
      const hour = ((t / 3600) + 5) % 24; // local hour
      const day = Math.sin(((hour - 6) / 24) * 2 * Math.PI);
      xs.push(t);
      ys.push(Math.max(0, base + wave * day + (rand() - 0.5) * noise));
    }
    return [xs, ys];
  }

  // ---- Charts (uPlot, bundled): hover values and drag-to-zoom on the time axis. ----
  // Axis labels: 24-hour clock in the zone shown in the top bar (never a 12-hour or US date format).
  function timeLabels(kind) {
    const o = kind === "sec" ? { hour: "2-digit", minute: "2-digit", second: "2-digit" }
      : kind === "day" ? { day: "2-digit", month: "short" } : { hour: "2-digit", minute: "2-digit" };
    return function (u, splits) {
      return splits.map(function (s) {
        const d = new Date(s * 1000);
        const text = d.toLocaleString("en-GB", Object.assign({ timeZone: TZ, hourCycle: "h23" }, o));
        if (kind === "min" && text === "00:00") return d.toLocaleString("en-GB", { timeZone: TZ, day: "2-digit", month: "short" });
        return text;
      });
    };
  }
  function axes(kind) {
    const grid = { stroke: css("--grid"), width: 1 };
    const ticks = { stroke: css("--grid"), width: 1 };
    const font = "11px Inter, system-ui, sans-serif";
    return [
      { stroke: css("--text-3"), grid: grid, ticks: ticks, font: font, values: timeLabels(kind || "min") },
      { stroke: css("--text-3"), grid: grid, ticks: ticks, font: font, size: 52 },
    ];
  }
  function fill(color, alpha) {
    return color + Math.round(alpha * 255).toString(16).padStart(2, "0");
  }
  function zoomNote(el, u) {
    const note = el.closest(".card").querySelector("[data-zoom-note]");
    if (!note) return;
    const min = u.scales.x.min, max = u.scales.x.max;
    const f = function (s) {
      return new Date(s * 1000).toLocaleString("en-GB", { timeZone: TZ, hour: "2-digit", minute: "2-digit", second: "2-digit", hour12: false });
    };
    note.textContent = "Zoomed to " + f(min) + " → " + f(max) + " (" + TZ + "): the time range pill would change too";
  }
  function plot(el, data, seriesOpts, extra) {
    const opts = Object.assign({
      width: el.clientWidth,
      height: Math.max(60, el.clientHeight - 30),
      tzDate: function (ts) { return uPlot.tzDate(new Date(ts * 1000), TZ); },
      cursor: { drag: { x: true, y: false, setScale: true } },
      legend: { show: true },
      axes: axes(),
      series: [{ label: "Time (" + TZ + ")", value: function (u, v) {
        return v == null ? "--" : new Date(v * 1000).toLocaleString("en-GB", { timeZone: TZ, hourCycle: "h23", day: "2-digit", month: "short", hour: "2-digit", minute: "2-digit", second: "2-digit" });
      } }].concat(seriesOpts),
      hooks: {
        ready: [function (u) { u.isReady = true; }],
        setScale: [function (u, key) { if (key === "x" && u.isReady) zoomNote(el, u); }],
      },
    }, extra || {});
    const u = new uPlot(opts, data, el);
    el.uplot = u;
    // Size once now that the legend exists, so the first frame is final (stable screenshots).
    u.setSize({ width: el.clientWidth, height: Math.max(60, el.clientHeight - legendHeight(el)) });
    new ResizeObserver(function () { u.setSize({ width: el.clientWidth, height: Math.max(60, el.clientHeight - legendHeight(el)) }); }).observe(el);
    return u;
  }
  function legendHeight(el) { const l = el.querySelector(".u-legend"); return l ? l.offsetHeight : 0; }

  const builders = {
    throughput: function (el) {
      const a = series(288, 300, 17500, 6500, 1600);
      const out = a[1].map(function (v, i) { return i > 226 && i < 236 ? v * 0.62 : v * (0.985 + rand() * 0.01); });
      plot(el, [a[0], a[1], out], [
        { label: "In (lines/s)", stroke: css("--chart-1"), width: 1.5, fill: fill(css("--chart-1"), 0.12), value: function (u, v) { return v == null ? "-" : Math.round(v).toLocaleString("en-US"); } },
        { label: "Written (lines/s)", stroke: css("--chart-2"), width: 1.5, dash: [5, 4], value: function (u, v) { return v == null ? "-" : Math.round(v).toLocaleString("en-US"); } },
      ]);
    },
    lag: function (el) {
      const a = series(288, 300, 1.1, 0.5, 0.8);
      a[1][230] = 14.2; a[1][231] = 9.8; a[1][232] = 3.1;
      plot(el, a, [{ label: "Kafka lag (s)", stroke: css("--chart-3"), width: 1.5, fill: fill(css("--chart-3"), 0.10), value: function (u, v) { return v == null ? "-" : v.toFixed(1) + " s"; } }]);
    },
    disk: function (el) {
      const xs = [], data = [], arch = [];
      for (let i = 0; i < 30; i++) { xs.push(NOW - (29 - i) * 86400); data.push(48 + i * 0.45 + rand() * 0.4); arch.push(71 + i * 0.12 + rand() * 0.2); }
      plot(el, [xs, data, arch], [
        { label: "/data (%)", stroke: css("--chart-1"), width: 1.5, points: { show: false }, value: function (u, v) { return v == null ? "-" : v.toFixed(1) + " %"; } },
        { label: "archive (%)", stroke: css("--chart-4"), width: 1.5, points: { show: false }, value: function (u, v) { return v == null ? "-" : v.toFixed(1) + " %"; } },
      ], { scales: { y: { range: [40, 100] } }, axes: axes("day") });
    },
    hist: function (el) {
      // Matches in the search window, in 5-second buckets (09:31:10 to 09:33:10 UTC).
      const start = Date.UTC(2026, 11, 4, 9, 31, 10) / 1000, xs = [], ys = [];
      const counts = [0, 0, 1, 0, 0, 0, 1, 0, 2, 0, 0, 0, 3, 1, 0, 0, 0, 1, 0, 0, 0, 1, 0, 0];
      for (let i = 0; i < counts.length; i++) { xs.push(start + i * 5); ys.push(counts[i]); }
      plot(el, [xs, ys], [{
        label: "Matching records", stroke: css("--chart-1"), fill: fill(css("--chart-1"), 0.55),
        paths: uPlot.paths.bars({ size: [0.8, 40] }), points: { show: false },
      }], { scales: { y: { range: [0, 3.5] } }, axes: [axes("sec")[0], Object.assign(axes()[1], { size: 30, incrs: [1] })] });
    },
    alerts: function (el) {
      const xs = [], crit = [], warn = [];
      for (let i = 0; i < 48; i++) { xs.push(NOW - (47 - i) * 1800); crit.push(rand() < 0.12 ? 1 : 0); warn.push(Math.floor(rand() * 3)); }
      crit[45] = 1; crit[46] = 1; crit[47] = 1;
      plot(el, [xs, warn, crit], [
        { label: "Warning", stroke: css("--warn"), fill: fill(css("--warn"), 0.5), paths: uPlot.paths.bars({ size: [0.7, 30] }), points: { show: false } },
        { label: "Critical", stroke: css("--crit"), fill: fill(css("--crit"), 0.7), paths: uPlot.paths.bars({ size: [0.35, 14] }), points: { show: false } },
      ], { axes: [axes()[0], Object.assign(axes()[1], { size: 30 })] });
    },
  };
  // Charts draw their labels on a canvas, so they wait for the bundled fonts; then the page is marked ready.
  function buildCharts() {
    document.querySelectorAll("[data-chart]").forEach(function (el) { builders[el.dataset.chart](el); });
    requestAnimationFrame(function () { document.documentElement.dataset.ready = "1"; });
  }
  document.fonts.ready.then(buildCharts);

  // ?demo=1: put the hover cursor and a drag selection on the charts, so a static screenshot shows them.
  if (params.get("demo") === "1") {
    // Runs after buildCharts (registered first on the same promise).
    document.fonts.ready.then(function () {
      document.querySelectorAll("[data-chart]").forEach(function (el, i) {
        const u = el.uplot;
        if (!u) return;
        const w = u.over.clientWidth, h = u.over.clientHeight;
        if (i % 2 === 0) u.setCursor({ left: Math.round(w * 0.72), top: Math.round(h * 0.4) });
        else u.setSelect({ left: Math.round(w * 0.55), width: Math.round(w * 0.2), top: 0, height: h }, false);
      });
    });
  }
  document.querySelectorAll("[data-reset-zoom]").forEach(function (b) {
    b.addEventListener("click", function () { location.reload(); });
  });

  // ---- Donut: SVG built here; hover and focus are CSS; the legend table carries the numbers. ----
  const NS = "http://www.w3.org/2000/svg";
  document.querySelectorAll("svg[data-donut]").forEach(function (svg) {
    const values = svg.dataset.donut.split(",").map(Number);
    const labels = (svg.dataset.labels || "").split("|");
    const total = values.reduce(function (a, b) { return a + b; }, 0);
    let angle = -Math.PI / 2;
    const r = 70, ri = 46, cx = 75, cy = 75;
    values.forEach(function (v, i) {
      const a2 = angle + (v / total) * 2 * Math.PI;
      const large = a2 - angle > Math.PI ? 1 : 0;
      const p = function (rad, a) { return (cx + rad * Math.cos(a)).toFixed(2) + " " + (cy + rad * Math.sin(a)).toFixed(2); };
      const path = document.createElementNS(NS, "path");
      path.setAttribute("d", "M " + p(r, angle) + " A " + r + " " + r + " 0 " + large + " 1 " + p(r, a2) +
        " L " + p(ri, a2) + " A " + ri + " " + ri + " 0 " + large + " 0 " + p(ri, angle) + " Z");
      path.setAttribute("class", "f" + (i + 1));
      path.setAttribute("tabindex", "0");
      const title = document.createElementNS(NS, "title");
      title.textContent = (labels[i] || "") + ": " + (100 * v / total).toFixed(1) + " %";
      path.appendChild(title);
      svg.insertBefore(path, svg.firstChild);
      angle = a2;
    });
  });

  // ---- Sparklines (tiles and table cells). ----
  document.querySelectorAll("[data-spark]").forEach(function (box) {
    const kind = box.dataset.spark;
    const n = 40, ys = [];
    for (let i = 0; i < n; i++) {
      let v = 50 + 25 * Math.sin(i / 5 + rand()) + rand() * 15;
      if (kind === "flat" && i > 28) v = 0;
      if (kind === "spike" && (i === 31 || i === 32)) v = 98;
      ys.push(v);
    }
    const w = 100, h = 30, max = Math.max.apply(null, ys) || 1;
    const d = ys.map(function (v, i) { return (i ? "L" : "M") + (i * w / (n - 1)).toFixed(1) + " " + (h - 2 - (v / max) * (h - 4)).toFixed(1); }).join(" ");
    const svg = document.createElementNS(NS, "svg");
    svg.setAttribute("viewBox", "0 0 " + w + " " + h);
    svg.setAttribute("preserveAspectRatio", "none");
    svg.setAttribute("aria-hidden", "true");
    const path = document.createElementNS(NS, "path");
    path.setAttribute("d", d);
    if (box.classList.contains("kpi-spark")) {
      path.setAttribute("fill", "none");
      path.setAttribute("stroke", css(kind === "flat" ? "--crit" : kind === "spike" ? "--chart-3" : "--accent"));
      path.setAttribute("stroke-width", "1.5");
      path.setAttribute("vector-effect", "non-scaling-stroke");
    }
    svg.appendChild(path);
    box.appendChild(svg);
  });

  // ---- Bars: widths from data attributes, set through the DOM. ----
  document.querySelectorAll("[data-w]").forEach(function (b) { b.style.inlineSize = b.dataset.w + "%"; });

  // ---- Expandable result rows. ----
  document.querySelectorAll("tr[data-row] .expander button").forEach(function (btn) {
    btn.addEventListener("click", function () {
      const row = btn.closest("tr");
      const detail = row.nextElementSibling;
      const open = row.classList.toggle("expanded");
      btn.setAttribute("aria-expanded", String(open));
      if (detail && detail.classList.contains("detail")) detail.hidden = !open;
    });
  });

  // ---- Copy buttons. ----
  document.querySelectorAll("[data-copy]").forEach(function (b) {
    b.addEventListener("click", function () { if (navigator.clipboard) navigator.clipboard.writeText(b.dataset.copy); });
  });
})();
