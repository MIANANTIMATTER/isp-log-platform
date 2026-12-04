"""Writes the 2.0a3 static mockups (fictional data only) into web/mockups/. Run: python3 -I web/mockups/generate.py ."""
import html
import pathlib
import sys

OUT = pathlib.Path(sys.argv[1]) / "web" / "mockups"
SPRITE = "../static/vendor/lucide/sprite.svg"
CSP = ("default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self'; font-src 'self'; "
       "connect-src 'self'; base-uri 'none'; form-action 'self'")


def ic(name, cls=""):
    return f'<svg class="icon {cls}" aria-hidden="true"><use href="{SPRITE}#i-{name}"/></svg>'


def status(kind, text):
    icon = {"crit": "octagon-x", "high": "triangle-exclamation-point", "warn": "triangle-exclamation-point",
            "ok": "circle-check", "info": "circle-exclamation-point", "muted": "volume-x"}[kind]
    return f'<span class="status s-{kind}">{ic(icon)}{html.escape(text)}</span>'


NAV = [
    ("Investigate", [("search", "CGNAT search", "search.html", None), ("bookmark", "Saved searches", "#", None),
                     ("download", "Exports", "#", None)]),
    ("Monitor", [("layout-dashboard", "Overview", "overview.html", None), ("router", "Device status", "devices.html", None),
                 ("bell", "Alerts", "alerts.html", "2"), ("radio", "Live logs", "#", None)]),
    ("Administer", [("server", "Devices", "#", None), ("users", "Users and roles", "#", None),
                    ("shield-exclamation-point", "Quarantine", "#", None), ("settings", "System", "#", None)]),
    ("Audit", [("scroll-text", "Audit log", "#", None), ("file-text", "Export history", "#", None)]),
]
ROLE_GROUPS = {
    "investigator": {"Investigate", "Monitor"},
    "device_admin": {"Monitor", "Administer"},
    "platform_admin": {"Investigate", "Monitor", "Administer"},
}


def shell(page, title, group, user, role, body, banner=True, pills=""):
    nav = []
    for gname, items in NAV:
        if gname not in ROLE_GROUPS[role]:
            continue
        links = []
        for icon, label, href, count in items:
            if role == "device_admin" and label in ("Users and roles", "System"):
                continue
            cur = ' aria-current="page"' if href == page else ""
            cnt = f'<span class="count">{count}</span>' if count else ""
            links.append(f'<a href="{href}"{cur}>{ic(icon)}<span>{label}</span>{cnt}</a>')
        nav.append(f'<div class="nav-group"><div class="nav-title">{gname}</div>{"".join(links)}</div>')
    ban = ""
    if banner:
        ban = (f'<div class="banner" role="alert">{ic("siren")}<span><b>Critical:</b> DeviceSilent: '
               f'<span class="mono">EXAMPLE-SITEB-R07</span> (<span class="mono">192.0.2.27</span>) has sent nothing '
               f'for 12 min (threshold 5 min)</span><a href="alerts.html">View alert</a></div>')
    initials = "".join(p[0] for p in user.split(".")).upper()
    return f"""<!doctype html>
<html lang="en" dir="ltr" data-theme="dark">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<meta http-equiv="Content-Security-Policy" content="{CSP}">
<meta name="referrer" content="no-referrer">
<title>{html.escape(title)} · ISP Log Platform (mockup)</title>
<link rel="stylesheet" href="../static/vendor/uplot/uPlot.min.css">
<link rel="stylesheet" href="css/app.css">
<script src="../static/vendor/uplot/uPlot.iife.min.js" defer></script>
<script src="js/app.js" defer></script>
</head>
<body>
<a class="sr-only" href="#main">Skip to content</a>
<div class="app">
<aside class="sidebar" aria-label="Navigation">
<div class="brand"><span class="brand-mark">{ic("activity")}</span><span>ISP Log Platform<small>CGNAT search and monitoring</small></span></div>
<nav class="nav">{"".join(nav)}</nav>
<div class="sidebar-foot">Mockup 2.0a3 · fictional data only</div>
</aside>
<header class="topbar">
<div class="crumbs"><span class="hide-md">{group}</span><span class="hide-md">/</span><strong>{html.escape(title)}</strong></div>
<span class="spacer"></span>
<button class="timepicker" type="button">{ic("calendar")}<span>Last 24 hours</span><span class="range">03 Dec 15:00 → 04 Dec 15:00</span>{ic("chevron-down", "sm")}</button>
<span class="tz" title="Times are stored in UTC and shown in the zone below">{ic("globe")}<b>Asia/Karachi</b><span class="full">UTC+05:00 · switch to UTC</span></span>
<button class="iconbtn" type="button" aria-label="Theme: dark (switch to light)">{ic("moon")}</button>
<button class="iconbtn" type="button" aria-label="Alerts: 2 critical, 3 warning">{ic("bell")}<span class="badge-dot">2</span></button>
<div class="user"><span class="avatar">{initials}</span><span class="who">{user}<br><span class="role">{role}</span></span>{ic("chevron-down", "sm")}</div>
</header>
<div>{ban}{pills}</div>
<main id="main">
{body}
<p class="mock-note"><span>Static mockup, fictional data (RFC 5737 and 198.18.0.0/15 addresses, invented names).</span><span>CSP violations: <b id="csp-count">0</b></span></p>
</main>
</div>
</body>
</html>
"""


def pills(*items):
    out = []
    for kind, k, v in items:
        out.append(f'<span class="pill {kind}"><span class="k">{k}:</span> <span class="mono">{v}</span>'
                   f'<button type="button" aria-label="Remove filter {k}">{ic("x", "sm")}</button></span>')
    return f'<div class="pills">{ic("funnel", "dim")}{"".join(out)}<button class="add" type="button">+ Add filter</button></div>'


def copy(value):
    return f'<button class="copy" type="button" data-copy="{html.escape(value)}" aria-label="Copy {html.escape(value)}">{ic("copy", "sm")}</button>'


# ------------------------------------------------------------------------------------------------ search
ROWS = [  # time UTC, router, pppoe, private, destination, dport
    ("09:31:21.402", "sub-ex-04417", "198.18.24.117:51502", "192.0.2.80", 443),
    ("09:31:41.019", "sub-ex-04417", "198.18.24.117:51518", "192.0.2.14", 443),
    ("09:31:52.733", "sub-ex-04417", "198.18.24.117:51521", "192.0.2.14", 443),
    ("09:31:53.106", "sub-ex-09281", "198.18.61.20:40877", "192.0.2.201", 80),
    ("09:32:10.000", "sub-ex-04417", "198.18.24.117:51544", "192.0.2.80", 443),
    ("09:32:11.380", "sub-ex-04417", "198.18.24.117:51547", "192.0.2.80", 443),
    ("09:32:13.915", "sub-ex-09281", "198.18.61.20:40890", "192.0.2.201", 80),
    ("09:32:16.254", "sub-ex-04417", "198.18.24.117:51551", "192.0.2.14", 443),
    ("09:32:36.611", "sub-ex-09281", "198.18.61.20:40902", "192.0.2.53", 443),
    ("09:32:57.090", "sub-ex-04417", "198.18.24.117:51569", "192.0.2.80", 443),
]


def pkt(utc):
    h, m, s = utc.split(":")
    return f"2026-12-04 {int(h) + 5:02d}:{m}:{s}"


def search_page():
    rows = []
    for i, (t, user, private, dst, dport) in enumerate(ROWS):
        expanded = i == 4
        rows.append(
            f'<tr data-row class="{"expanded selected" if expanded else ""}">'
            f'<td class="expander"><button type="button" aria-expanded="{str(expanded).lower()}" aria-label="Show details">{ic("chevron-right", "sm")}</button></td>'
            f'<td class="mono">{pkt(t)}</td><td class="mono">EXAMPLE-SITEA-R03</td><td class="mono">{user}</td>'
            f'<td class="mono">{private} {copy(private)}</td><td class="mono">203.0.113.45:40112 {copy("203.0.113.45:40112")}</td>'
            f'<td class="mono">{dst}:{dport}</td><td>TCP</td><td>{status("info", "NAT flow")}</td></tr>')
        raw = (f"&lt;134&gt;Dec  4 {pkt(t)[11:19]} EXAMPLE-SITEA-R03 firewall,info srcnat: in:&lt;pppoe-{user}&gt; out:ether1, "
               f"connection-state:new src-mac 02:00:5e:10:00:01, proto TCP (SYN), {private}-&gt;{dst}:{dport}, "
               f"NAT ({private}-&gt;203.0.113.45:40112)-&gt;{dst}:{dport}, len 60")
        fields = [("event_time_utc", f"2026-12-04T{t}Z"), ("event_time (Asia/Karachi)", pkt(t)),
                  ("router", "EXAMPLE-SITEA-R03 (dev-0003)"), ("tenant", "isp-demo"), ("event_type", "NAT_FLOW"),
                  ("protocol", "TCP"), ("pppoe_user", user), ("private", private), ("public", "203.0.113.45:40112"),
                  ("destination", f"{dst}:{dport}"), ("in_interface", f"&lt;pppoe-{user}&gt;"),
                  ("raw_archive_ref", "&lt;log-archive&gt;/2026/12/04/09/32.log, line 18,342"),
                  ("row id", "seg 2026-12-04T09:30Z-w1-000213 · rg 4 · row 1,187"), ("parser", "mikrotik 1.4.0")]
        dl = "".join(f"<dt>{k}</dt><dd>{v}</dd>" for k, v in fields)
        rows.append(
            f'<tr class="detail"{"" if expanded else " hidden"}><td colspan="9"><div class="detail-grid">'
            f'<dl class="fields">{dl}</dl>'
            f'<div><div class="raw-h"><span>{ic("file-text", "sm")} Raw line (byte-exact from the archive)</span>{copy("raw line")}</div>'
            f'<div class="raw">{raw}</div>'
            f'<p class="hint">Raw lines are shown only to roles allowed to see them. Copy actions are not audited; the search is.</p></div>'
            f'</div></td></tr>')

    def topv(name, typ, vals, on=False):
        items = "".join(
            f'<span class="v">{v}</span><span class="c">{c}</span><span class="bar-track"><span class="bar" data-w="{c * 10}"></span></span>'
            for v, c in vals)
        mark = f'<span class="on">{ic("circle-check", "sm")}</span>' if on else ""
        return f'<div class="group"><div class="fname"><span class="type">{typ}</span>{name}{mark}</div><div class="topv">{items}</div></div>'

    sidebar = (
        '<aside class="card fieldbar" aria-label="Fields">'
        '<div class="card-h"><h2>Fields</h2><span class="meta">in these 10 rows</span></div>'
        + topv("router", "str", [("EXAMPLE-SITEA-R03", 10)], True)
        + topv("pppoe_user", "str", [("sub-ex-04417", 7), ("sub-ex-09281", 3)], True)
        + topv("private_ip", "ip", [("198.18.24.117", 7), ("198.18.61.20", 3)], True)
        + topv("destination", "ip", [("192.0.2.80", 4), ("192.0.2.14", 3), ("192.0.2.201", 2), ("192.0.2.53", 1)], True)
        + topv("destination_port", "int", [("443", 8), ("80", 2)])
        + topv("event_type", "enum", [("NAT_FLOW", 10)], True)
        + '<p class="note">Counts are over the rows returned, never totals of all data. Click a value to add a filter.</p>'
        '</aside>')

    form = f"""
<section class="card" aria-label="CGNAT lookup">
<div class="card-h"><h2>{ic("search")} CGNAT lookup</h2><span class="meta"><button class="btn ghost sm" type="button">{ic("bookmark", "sm")} Saved searches</button><button class="btn ghost sm" type="button">{ic("clock", "sm")} Recent</button></span></div>
<div class="card-b">
<div class="form-row">
<div class="field"><label for="ip">Public (NAT) IP <span class="req">*</span></label><input id="ip" class="input mono" value="203.0.113.45"></div>
<div class="field"><label for="port">Public port <span class="req">*</span></label><input id="port" class="input mono" value="40112"></div>
<div class="field"><label for="proto">Protocol</label><select id="proto" class="input"><option>TCP</option><option>UDP</option><option>Any</option></select></div>
<div class="field wide"><label for="time">Time (Asia/Karachi) <span class="req">*</span></label><input id="time" class="input mono" value="2026-12-04 14:32:10"><div class="hint">= 2026-12-04 09:32:10 UTC</div></div>
<div class="field"><label for="tol">Tolerance</label><select id="tol" class="input"><option>± 60 s</option><option>± 5 min</option><option>± 15 min</option></select><div class="hint">maximum ± 1 h</div></div>
</div>
<div class="form-row reason">
<div class="field"><label for="reason">Case reason <span class="req">*</span></label><input id="reason" class="input" value="Abuse report received for this address and port (fictional example)"><div class="hint">Required for every search and export. Recorded in the audit.</div></div>
<div class="field"><label for="ref">Case reference</label><input id="ref" class="input mono" value="CASE-2026-0412"><div class="hint">Optional</div></div>
<div class="field"><button class="btn primary" type="button">{ic("search", "sm")} Search</button><div class="hint">&nbsp;</div></div>
</div>
<div class="adv">{ic("list-filter", "sm")} <a href="#">Advanced filters</a><span class="dimmer">destination · PPPoE user · private IP:port · router</span></div>
</div>
</section>"""

    results = f"""
<section class="card" aria-label="Results">
<div class="window">
<span>{status("ok", "Complete")}</span>
<span>Window used <b class="mono">09:31:10 → 09:33:10 UTC</b> (<span class="mono">14:31:10 → 14:33:10</span> Asia/Karachi)</span>
<span>Tolerance <b>± 60 s</b></span>
<span class="dimmer">Read 3 segments · 5 row groups · 1.8 MB · 212 ms</span>
</div>
<div class="card-b"><div class="chart chart-hist" data-chart="hist" aria-label="Matching records over the window, 5-second buckets"></div>
<p class="hint" data-zoom-note>Drag across the histogram to narrow the window; the new window becomes a filter pill. Nothing is narrowed silently.</p></div>
<div class="toolbar"><b>10 records</b><span class="dimmer">sorted by time</span><span class="spacer"></span>
<button class="btn sm" type="button">{ic("settings", "sm")} Columns</button><button class="btn sm" type="button">{ic("save", "sm")} Save search</button><button class="btn sm" type="button">{ic("download", "sm")} Export CSV</button></div>
<div class="table-wrap"><table class="data">
<thead><tr><th></th><th>Time (Asia/Karachi)</th><th>Router</th><th>PPPoE user</th><th>Private IP:port</th><th>Public IP:port</th><th>Destination</th><th>Proto</th><th>Event</th></tr></thead>
<tbody>{"".join(rows)}</tbody></table></div>
<div class="pager"><span>Showing 1–10 of 10</span><span>Page 1 of 1</span></div>
</section>"""
    body = f'{form}<div class="search-layout" style-free>{sidebar}<div>{results}</div></div>'.replace(" style-free", "")
    body = body.replace('<div class="search-layout">', '<div class="search-layout" id="results-area">')
    pl = pills(("time", "window", "09:31:10 → 09:33:10 UTC"), ("", "public", "203.0.113.45:40112"), ("", "protocol", "TCP"))
    return shell("search.html", "CGNAT search", "Investigate", "demo.investigator", "investigator",
                 f'<div class="grid">{body}</div>', banner=False, pills=pl)


# ------------------------------------------------------------------------------------------------ devices
DEVICES = []
for n in range(1, 21):
    site = "ABCDEF"[(n - 1) // 4]
    DEVICES.append((f"EXAMPLE-SITE{site}-R{n:02d}", f"192.0.2.{20 + n}", f"Site {site}"))


def devices_page():
    rows = []
    for i, (name, addr, site) in enumerate(DEVICES):
        lpm = 900 + (i * 7919) % 2600
        kind, text, seen, silent, spark, q = "ok", "Sending", f"15:00:{(i * 7) % 60:02d}", "—", "", f"{(i * 13 % 40) / 100:.2f}"
        if name.endswith("R07"):
            kind, text, seen, silent, spark, lpm = "crit", "Silent", "14:48:02", "12 min", "flat", 0
        elif name.endswith("R12"):
            kind, text, lpm, q = "warn", "Slow", 96, "0.31"
        elif name.endswith("R18"):
            kind, text, seen, silent = "muted", "Muted", "14:59:58", "—"
        thr = "10 min" if name.endswith("R15") else "5 min"
        parsed = "—" if lpm == 0 else f"{100 - float(q):.2f}"
        act = (f'<button class="btn sm" type="button">{ic("volume-x", "sm")} Unmute</button>' if kind == "muted"
               else f'<button class="btn sm ghost" type="button">{ic("bell-off", "sm")} Mute</button>')
        rows.append(f'<tr><td>{status(kind, text)}</td><td class="mono">{name} {copy(name)}</td><td class="mono">{addr}</td>'
                    f'<td>{site}</td><td class="mono">{seen}</td><td class="num">{silent}</td>'
                    f'<td class="num">{lpm:,}</td><td><span class="spark-cell {spark}" data-spark="{spark or "normal"}"></span></td>'
                    f'<td class="num">{parsed}</td><td class="num">{q if lpm else "—"}</td><td class="num">{thr}</td><td>{act}</td></tr>')
    kpis = f"""
<div class="grid kpis four">
<div class="card kpi is-ok"><span class="label">{ic("circle-check", "sm")} Sending</span><span class="value">17<small>of 20</small></span><span class="delta">all within threshold</span></div>
<div class="card kpi is-warn"><span class="label">{ic("triangle-exclamation-point", "sm")} Slow</span><span class="value">1</span><span class="delta">rate &lt; 20 % of its 7-day median</span></div>
<div class="card kpi is-crit"><span class="label">{ic("octagon-x", "sm")} Silent</span><span class="value">1</span><span class="delta">EXAMPLE-SITEB-R07 · 12 min</span></div>
<div class="card kpi"><span class="label">{ic("volume-x", "sm")} Muted</span><span class="value">1</span><span class="delta">until 05 Dec 09:00 · maintenance</span></div>
</div>"""
    table = f"""
<section class="card" aria-label="Routers">
<div class="card-h"><h2>Routers</h2><span class="meta">20 devices · updated 15:00:04 Asia/Karachi · every 15 s</span></div>
<div class="table-wrap"><table class="data">
<thead><tr><th>Status</th><th>Router</th><th>Address</th><th>Site</th><th>Last seen</th><th class="num">Silent for</th><th class="num">Lines/min</th><th>Last hour</th><th class="num">Parsed %</th><th class="num">Quarantine %</th><th class="num">Threshold</th><th>Action</th></tr></thead>
<tbody>{"".join(rows)}</tbody></table></div>
</section>"""
    pl = pills(("time", "range", "last 24 hours"), ("", "tenant", "isp-demo"))
    return shell("devices.html", "Device status", "Monitor", "demo.noc", "device_admin",
                 f'<div class="grid">{kpis}{table}</div>', pills=pl)


# ------------------------------------------------------------------------------------------------ alerts
ALERTS = [
    ("crit", "Critical", "DeviceSilent", "EXAMPLE-SITEB-R07 (192.0.2.27)", "14:53:10", "7 min", ("crit", "Firing"), "—"),
    ("crit", "Critical", "DiskUsed", "/data at 91.2 % (threshold 90 %)", "14:41:55", "18 min", ("info", "Acknowledged"), "demo.noc"),
    ("warn", "Warning", "QuarantineSpike", "EXAMPLE-SITEE-R19 · 4.8 % in 10 min", "14:22:30", "37 min", ("crit", "Firing"), "—"),
    ("warn", "Warning", "ConsumerLag", "isp-segment-writer@2 · 41 s behind", "14:57:15", "2 min", ("warn", "Pending"), "—"),
    ("warn", "Warning", "UnknownSenderSeen", "198.51.100.77 (not in inventory)", "13:05:02", "1 h 55 min", ("muted", "Silenced"), "demo.noc"),
]


def alerts_page():
    rows = []
    for i, (k, sev, rule, subj, since, dur, state, by) in enumerate(ALERTS):
        sel = ' class="selected"' if i == 0 else ""
        rows.append(f'<tr{sel}><td>{status(k, sev)}</td><td><b>{rule}</b></td><td class="mono">{subj}</td>'
                    f'<td class="mono">{since}</td><td class="num">{dur}</td><td>{status(*state)}</td><td class="hide-lg">{by}</td>'
                    f'<td class="hide-lg"><button class="btn sm" type="button">Details</button></td></tr>')
    main = f"""
<div>
<section class="card" aria-label="Alerts over time">
<div class="card-h"><h2>Alerts fired</h2><span class="meta">last 24 hours · 30-minute buckets · Asia/Karachi</span></div>
<div class="card-b"><div class="chart chart-sm" data-chart="alerts"></div><p class="hint" data-zoom-note>Drag to zoom into a period.</p></div>
</section>
<section class="card" aria-label="Alerts">
<div class="tabs" role="tablist" aria-label="Alert lists"><a href="#" role="tab" aria-selected="true">Active <span class="n">5</span></a><a href="#" role="tab" aria-selected="false" tabindex="-1">History <span class="n">128</span></a><a href="#" role="tab" aria-selected="false" tabindex="-1">Silenced <span class="n">1</span></a></div>
<div class="table-wrap"><table class="data">
<thead><tr><th>Severity</th><th>Alert</th><th>Subject</th><th>Since</th><th class="num">Duration</th><th>State</th><th class="hide-lg">Acknowledged by</th><th class="hide-lg"></th></tr></thead>
<tbody>{"".join(rows)}</tbody></table></div>
<div class="pager"><span>5 active · email sent to group <b>noc</b> for each firing alert</span><span>Updated 15:00:04</span></div>
</section>
</div>"""
    drawer = f"""
<aside class="card drawer" aria-label="Alert details">
<div class="card-h">{status("crit", "Critical")}<h2>DeviceSilent</h2><span class="meta"><button class="btn ghost sm" type="button" aria-label="Close">{ic("x", "sm")}</button></span></div>
<div class="card-b">
<dl class="kv">
<dt>Router</dt><dd class="mono">EXAMPLE-SITEB-R07</dd>
<dt>Address</dt><dd class="mono">192.0.2.27</dd>
<dt>Last line</dt><dd class="mono">14:48:02 Asia/Karachi<br><span class="dimmer">09:48:02 UTC</span></dd>
<dt>Threshold</dt><dd>5 min (device setting)</dd>
<dt>Firing since</dt><dd class="mono">14:53:10 · 7 min</dd>
</dl>
</div>
<div class="card-b">
<h2 class="dim">History</h2>
<ul class="timeline">
<li><span class="dotc"></span><span><span class="mono">14:53:02</span> pending (silent 5 min)</span></li>
<li><span class="dotc crit"></span><span><span class="mono">14:53:10</span> firing</span></li>
<li><span class="dotc info"></span><span><span class="mono">14:53:12</span> email sent to <b>noc</b></span></li>
</ul>
</div>
<div class="card-b">
<div class="field"><label for="ack">Acknowledge: comment <span class="req">*</span></label><textarea id="ack" class="input">Site B power work, field team informed (fictional)</textarea></div>
<p class="hint">Recorded with your name in the alert history and the audit.</p>
<button class="btn primary" type="button">{ic("circle-check", "sm")} Acknowledge</button>
</div>
<div class="card-b">
<div class="field"><label for="sil">Silence until</label><select id="sil" class="input"><option>1 hour (until 16:00 Asia/Karachi)</option><option>4 hours</option><option>Custom…</option></select></div>
<div class="field"><label for="silr">Reason <span class="req">*</span></label><input id="silr" class="input" value="Planned maintenance window"></div>
<button class="btn" type="button">{ic("bell-off", "sm")} Silence</button>
</div>
</aside>"""
    pl = pills(("time", "range", "last 24 hours"), ("", "state", "active"))
    return shell("alerts.html", "Alerts", "Monitor", "demo.noc", "device_admin",
                 f'<div class="with-drawer"><div class="grid">{main}</div>{drawer}</div>', pills=pl)


# ------------------------------------------------------------------------------------------------ overview
def overview_page():
    def kpi(cls, icon, label, value, unit, delta, spark):
        return (f'<div class="card kpi {cls}"><span class="label">{ic(icon, "sm")} {label}</span>'
                f'<span class="value">{value}<small>{unit}</small></span><span class="delta">{delta}</span>'
                f'<span class="spark kpi-spark" data-spark="{spark}"></span></div>')
    kpis = ('<div class="grid kpis">'
            + kpi("is-ok", "activity", "Lines in", "18,420", "/s", '<span class="up">▲ 3.1 %</span> vs previous 24 h', "normal")
            + kpi("is-ok", "gauge", "Kafka lag", "1.2", "s", "peak 14.2 s at 10:10", "spike")
            + kpi("is-ok", "shield-exclamation-point", "Quarantine", "0.42", "%", '<span class="up">▼ 0.05</span> points', "normal")
            + kpi("is-crit", "hard-drive", "Disk /data", "91.2", "%", '<span class="down">full in ~6 days</span> at this rate', "normal")
            + kpi("is-crit", "router", "Routers silent", "1", "of 20", "EXAMPLE-SITEB-R07", "flat")
            + kpi("is-warn", "bell", "Active alerts", "5", "", "2 critical · 3 warning", "normal")
            + '</div>')
    donut_vals = [24, 18, 15, 12, 9, 7, 15]
    donut_lbl = ["EXAMPLE-SITEA-R03", "EXAMPLE-SITEA-R02", "EXAMPLE-SITEE-R19", "EXAMPLE-SITED-R14", "EXAMPLE-SITEE-R17", "EXAMPLE-SITEA-R01", "14 others"]
    legend = "".join(f'<span class="sw c{i + 1}"></span><span class="mono">{l}</span><span class="num">{v * 26.5:,.0f}M</span><span class="pc">{v} %</span>'
                     for i, (l, v) in enumerate(zip(donut_lbl, donut_vals)))
    donut = (f'<section class="card donut-card"><div class="card-h"><h2>Lines by router</h2><span class="meta">top 6 · last 24 h</span></div>'
             f'<div class="card-b donut-wrap"><svg class="donut" viewBox="0 0 150 150" role="img" aria-label="Share of lines by router" '
             f'data-donut="{",".join(map(str, donut_vals))}" data-labels="{"|".join(donut_lbl)}">'
             f'<text class="center-v" x="75" y="76" text-anchor="middle">1.59 B</text><text class="center-l" x="75" y="93" text-anchor="middle">lines</text></svg>'
             f'<div class="legend">{legend}</div></div></section>')
    reasons = [("UNKNOWN_DEVICE", 41), ("UNPARSEABLE_LINE", 27), ("NAT_POOL_MISMATCH", 14), ("TIMESTAMP_OUT_OF_RANGE", 9), ("FIELD_TOO_LONG", 6), ("other (4 reasons)", 3)]
    qrows = "".join(f'<tr><td class="mono">{r}</td><td class="w50"><span class="bar-cell"><span class="bar-track"><span class="bar" data-w="{p * 2.2:.0f}"></span></span></span></td><td class="num">{p} %</td></tr>' for r, p in reasons)
    quarantine = (f'<section class="card"><div class="card-h"><h2>Quarantine by reason</h2><span class="meta">281,904 lines · 0.42 %</span></div>'
                  f'<div class="card-b flush"><table class="data"><tbody>{qrows}</tbody></table></div></section>')
    services = [("isp-forward", "ready", ""), ("isp-ingest-worker", "ready", ""), ("isp-segment-writer ×4", "ready", ""),
                ("Kafka", "ready", ""), ("PostgreSQL", "ready", ""), ("isp-monitor", "ready", ""), ("rsyslog", "active", ""),
                ("isp-search", "ready", ""), ("isp-api", "ready", ""), ("nginx", "active", ""), ("chrony", "offset 3 ms", ""), ("backup", "26 h ago", "warn")]
    svc = "".join(f'<div class="svc {c}">{ic("triangle-exclamation-point" if c else "circle-check")}<span>{n}</span><span class="st">{s}</span></div>' for n, s, c in services)
    noisy = [("EXAMPLE-SITEA-R03", "381.6M", 4417, "0.11"), ("EXAMPLE-SITEA-R02", "286.2M", 3312, "0.20"),
             ("EXAMPLE-SITEE-R19", "238.5M", 2760, "4.80"), ("EXAMPLE-SITED-R14", "190.8M", 2208, "0.07"),
             ("EXAMPLE-SITEE-R17", "143.1M", 1656, "0.15")]
    nrows = "".join(f'<tr><td class="mono">{a}</td><td class="num">{b}</td><td class="num">{c:,}</td><td class="num">{d}</td></tr>' for a, b, c, d in noisy)
    newest = "".join(f'<tr><td>{status(k, sev)}</td><td><b>{rule}</b></td><td class="mono">{subj}</td><td class="mono">{since}</td></tr>' for k, sev, rule, subj, since, *_ in ALERTS[:4])
    body = f"""
<div class="grid">
{kpis}
<div class="grid cols-2">
<section class="card"><div class="card-h"><h2>Pipeline throughput</h2><span class="meta"><span data-zoom-note>Drag across the chart to zoom</span><button class="btn ghost sm" type="button" data-reset-zoom>Reset zoom</button></span></div>
<div class="card-b"><div class="chart chart-h" data-chart="throughput" aria-label="Lines per second in and written, last 24 hours"></div></div></section>
{donut}
</div>
<div class="grid cols-3">
<section class="card"><div class="card-h"><h2>Kafka consumer lag</h2><span class="meta">last 24 h</span></div><div class="card-b"><div class="chart chart-sm" data-chart="lag"></div></div></section>
<section class="card"><div class="card-h"><h2>Disk used</h2><span class="meta">30 days (fixed range)</span></div><div class="card-b"><div class="chart chart-sm" data-chart="disk"></div></div></section>
{quarantine}
</div>
<section class="card"><div class="card-h"><h2>Services</h2><span class="meta">systemd state and /ready · every 15 s</span></div><div class="card-b services">{svc}</div></section>
<div class="grid cols-1-1">
<section class="card"><div class="card-h"><h2>Noisiest routers</h2><span class="meta">last 24 h · click a row to filter</span></div>
<div class="card-b flush"><table class="data"><thead><tr><th>Router</th><th class="num">Lines</th><th class="num">Lines/min now</th><th class="num">Quarantine %</th></tr></thead><tbody>{nrows}</tbody></table></div></section>
<section class="card"><div class="card-h"><h2>Newest alerts</h2><span class="meta"><a href="alerts.html">All alerts</a></span></div>
<div class="card-b flush"><table class="data"><tbody>{newest}</tbody></table></div></section>
</div>
</div>"""
    pl = pills(("time", "range", "last 24 hours"), ("", "tenant", "isp-demo"))
    return shell("overview.html", "Overview", "Monitor", "demo.admin", "platform_admin", body, pills=pl)


INDEX = """<!doctype html>
<html lang="en" data-theme="dark"><head><meta charset="utf-8"><meta http-equiv="Content-Security-Policy" content="%s">
<title>Mockups 2.0a3</title><link rel="stylesheet" href="css/app.css"><script src="js/app.js" defer></script></head>
<body><main><h1>ISP Log Platform: UI mockups (part 2.0a3)</h1><p class="dim">Static pages with fictional data only. Not the product.</p>
<ul><li><a href="search.html">CGNAT search with results</a></li><li><a href="devices.html">Device status</a></li>
<li><a href="alerts.html">Alerts</a></li><li><a href="overview.html">Platform overview</a></li></ul>
<p class="dim">Add <span class="mono">?theme=light</span> to any page for the light theme.</p></main></body></html>
""" % CSP

OUT.mkdir(parents=True, exist_ok=True)
(OUT / "search.html").write_text(search_page())
(OUT / "devices.html").write_text(devices_page())
(OUT / "alerts.html").write_text(alerts_page())
(OUT / "overview.html").write_text(overview_page())
(OUT / "index.html").write_text(INDEX)
print("written:", sorted(p.name for p in OUT.glob("*.html")))
