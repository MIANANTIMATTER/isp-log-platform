#!/usr/bin/env python3
"""Fictional data for the UI stack (Phase 2 part 2.0b2a).

Writes a fictional inventory and 24 hours of fictional RouterOS NAT lines in the archive's minute-file layout, then
sends them through the platform's own tools: isp-parse (the parser), isp-segment (the segment writer's code) and
isp-catalog (migrations, tenants, inventory, and reconcile --apply to register the segments) on PostgreSQL in its
pinned image. Every name and address is fictional (documentation and benchmark ranges, EXAMPLE-* routers).

The parser's quarantined lines go into the quarantine store's files and rows, and a fictional alert timeline goes
into the monitor's history, both through the dev-only `isp-ui-seed` (crates/ui-seed), which calls the store's,
the catalog's and the monitor's own code.

The counts must reconcile or the seed fails: lines = events + quarantined (per reason), the catalog's rows = events,
the stored quarantine records = the parser's (per reason, and the files verify on export), and the alert history
holds exactly the timeline's transitions.

  ui_seed.py seed  --bin-dir <static binaries> --tool <isp-ui-seed> --out <new or empty dir> [--lines N] [--port P]
  ui_seed.py stack --bin-dir <static binaries> --tool <isp-ui-seed> --out <dir> [--port P] [--web-port W]
                   seeds the dir if it holds no seed yet, then runs PostgreSQL and nginx (web/ with the product's
                   security headers) on 127.0.0.1
  ui_seed.py down                                   stop both (the data stays)

Nothing here deletes a file. The output dir must be new or empty; a new seed goes to a new dir.
"""

import argparse
import datetime
import heapq
import json
import math
import os
import random
import secrets
import subprocess
import sys
import time
import zoneinfo
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
POSTGRES = "postgres:18.7@sha256:eb63372c1e05c755f55fa30cbd07aecc443676fc6c0fa90b9002d01537841e1a"
ADMIN = "isp_ui_admin"
DATABASE = "isp_log_catalog"
CONTAINER = "isp-ui-postgres"
WEB_CONTAINER = "isp-ui-nginx"
# An internal network for the Playwright MCP (part 2.0b3): its browser can reach nginx as http://ui:8080 and nothing
# else, no internet, no LAN and no host port. That network, not --allowed-origins, is the boundary.
MCP_NETWORK = "isp-ui-mcp"
NGINX = "nginxinc/nginx-unprivileged:1.31.7-alpine@sha256:b5047b9b76845eac124358373c6852377c52e4b05834a47647e955dd91cb8f1e"

# The same fixed "now" as the mockups (web/mockups/js/app.js), so screenshots and answers never move.
NOW = datetime.datetime(2026, 12, 4, 10, 0, tzinfo=datetime.timezone.utc)
HOURS = 24
ZONE = zoneinfo.ZoneInfo("Asia/Karachi")   # router clocks and archive paths (isp-parse defaults)
SILENT = "EXAMPLE-SITEB-R07"                # stops 12 minutes before NOW (the mockups' DeviceSilent)
SILENT_SINCE = NOW - datetime.timedelta(minutes=12)
SPIKE = "EXAMPLE-SITEE-R19"                 # malformed lines in the last 10 minutes (QuarantineSpike)
SPIKE_SINCE = NOW - datetime.timedelta(minutes=10)
UNKNOWN = ("EXAMPLE-SITEX-R98", "EXAMPLE-SITEX-R99")   # not in the inventory: UNKNOWN_DEVICE
# One known mapping for the search pages' tests: sub-ex-04417 behind 203.0.113.45:40112 TCP.
PLANTED = (datetime.datetime(2026, 12, 4, 9, 31, 21, tzinfo=datetime.timezone.utc), "EXAMPLE-SITEA-R03",
           "sub-ex-04417", "198.18.24.117", 51502, "192.0.2.80", 443, "203.0.113.45", 40112)

TENANTS = [
    ("isp-demo", "Fictional ISP (sites A to D)", "ABCD"),
    ("isp-demo-east", "Fictional ISP east (site E)", "E"),
    ("isp-demo-empty", "Fictional tenant with no routers", ""),
]
# Share of the lines by router number; the rest is spread evenly. Matches the mockups' top-N.
WEIGHTS = {3: 16, 2: 12, 19: 10, 14: 8, 17: 6, 1: 5}
SUBSCRIBERS = {"A": "198.18.0", "B": "198.18.64", "C": "198.18.128", "D": "198.18.192", "E": "198.19.0"}
DESTINATIONS = ["192.0.2.80", "192.0.2.14", "192.0.2.201", "192.0.2.53", "198.51.100.10", "198.51.100.77",
                "198.51.100.140", "198.51.100.200", "192.0.2.120", "192.0.2.180"]
PORTS = [(443, 6), (443, 6), (443, 6), (80, 6), (53, 3), (443, 3), (123, 1), (5222, 1), (8080, 1)]


class Failure(Exception):
    pass


def routers():
    """The 20 fictional routers: four per site, sources 192.0.2.21-40, a /28 NAT pool each."""
    out = []
    for n in range(1, 21):
        site = "ABCDE"[(n - 1) // 4]
        pool = f"203.0.113.{16 * (n - 1)}/28" if n <= 16 else f"198.51.100.{16 * (n - 17)}/28"
        out.append({"n": n, "site": site, "hostname": f"EXAMPLE-SITE{site}-R{n:02d}", "device_id": f"dev-{n:04d}",
                    "source": f"192.0.2.{20 + n}", "pool": pool,
                    "tenant": next(t for t, _, sites in TENANTS if site in sites)})
    return out


def inventory_yaml(devices):
    lines = ["# Fictional inventory for the UI stack (scripts/ui_seed.py). Every name and address is fictional.",
             "config_version: 1", "", "tenants:"]
    for tenant, name, _ in TENANTS:
        lines += [f"  - tenant_id: {tenant}", f"    display_name: {name}", "    enabled: true"]
    lines += ["", "devices:"]
    for d in devices:
        site_range = SUBSCRIBERS[d["site"]] + ".0/18"
        lines += [
            f"  - device_id: {d['device_id']}",
            f"    tenant_id: {d['tenant']}",
            f"    hostname: {d['hostname']}",
            f"    display_name: Site {d['site']} router {d['n']}",
            "    vendor: mikrotik",
            "    model: null",
            "    firmware: null",
            '    parser: { parser_id: mikrotik-firewall-nat, parser_version: "0.2.0" }',
            f"    identity: {{ source_addresses: [{d['source']}], tls_identity: null, reported_name: {d['hostname']} }}",
            "    admission:",
            f"      nat_pools: [{d['pool']}]",
            f"      subscriber_ranges: [{site_range}]",
            "      clock_skew_tolerance_seconds: 300",
            "      expected_eps_max: 50000",
            "      shared_nat_pool_group: null",
            "    transport: { protocol: udp, port: 514 }",
            "    partitioning: { key_buckets: 96 }",
            "    timestamp_policy:",
            "      format: rfc3164",
            "      timezone: Asia/Karachi",
            "      on_missing_timezone: use_device_timezone",
            "      year_source: receive_time",
            "    monitoring:",
            "      silence_alert_minutes: 5",
            "      severity: critical",
            "      notify: [noc]",
            "      expected_min_eps: null",
            "      muted_until: null",
            "    expected_subscribers: 2000",
            "    enabled: true",
            "    config_version: 1",
            "",
        ]
    return "\n".join(lines)


def stamp(moment):
    """RFC 3164 router time in the router's zone, day padded with a space."""
    local = moment.astimezone(ZONE)
    return f"{local:%b} {local.day:2d} {local:%H:%M:%S}"


def nat_line(moment, host, user, private, sport, dest, dport, public, pport, proto):
    head = f"{stamp(moment)} EXAMPLE-RELAY {host}: {host} forward: in:<pppoe-{user}> out:ether1, "
    flags = "proto TCP (SYN)" if proto == "TCP" else f"proto {proto}"
    return (head + f"connection-state:new,snat {flags}, {private}:{sport}->{dest}:{dport}, "
            f"NAT ({private}:{sport}->{public}:{pport})->{dest}:{dport}, len {60 if proto == 'TCP' else 120}")


def malformed(rng, moment, host, user):
    """One line the parser must quarantine, with a known reason."""
    base = f"{stamp(moment)} EXAMPLE-RELAY {host}: "
    kind = rng.randrange(4)
    if kind == 0:
        return "MISSING_NAT_TRANSLATION", base + (f"{host} forward: in:<pppoe-{user}> out:ether1, connection-state:new,"
                                                  "snat proto UDP, 198.18.1.1:5000->192.0.2.53:53, len 80")
    if kind == 1:
        return "INVALID_PORT", base + (f"{host} forward: in:<pppoe-{user}> out:ether1, connection-state:new,snat "
                                       "proto UDP, 198.18.1.1:5000->192.0.2.53:53, NAT (198.18.1.1:5000->"
                                       "203.0.113.1:70000)->192.0.2.53:53, len 80")
    if kind == 2:
        return "UNSUPPORTED_FORMAT", base + "this body is not any known vendor format"
    return "TRUNCATED_MESSAGE", base + (f"{host} forward: in:<pppoe-{user}> out:ether1, connection-state:new,snat "
                                        "proto UDP, 198.18.1.1:5000->192.0.2.53:53, NAT (198.18.1.1:5000->203.0.113.")


def per_minute(total, rng):
    """Lines per minute over the day: low before dawn, peak in the evening (Karachi time)."""
    shape = []
    for i in range(HOURS * 60):
        local = (NOW - datetime.timedelta(minutes=HOURS * 60 - i)).astimezone(ZONE)
        hour = local.hour + local.minute / 60
        shape.append(0.25 + 0.75 * (0.5 - 0.5 * math.cos((hour - 4.5) / 24 * 2 * math.pi)) * rng.uniform(0.9, 1.1))
    scale = total / sum(shape)
    counts = [max(1, int(s * scale)) for s in shape]
    for i in sorted(range(len(counts)), key=lambda i: -shape[i])[:max(0, total - sum(counts))]:
        counts[i] += 1   # the rounding remainder goes to the busiest minutes, so the total is exact
    return counts


def generate(out, devices, lines_total, seed):
    """Writes the minute files per tenant; returns the expected counts."""
    rng = random.Random(seed)
    weights = [WEIGHTS.get(d["n"], (100 - sum(WEIGHTS.values())) / (20 - len(WEIGHTS))) for d in devices]
    by_host = {d["hostname"]: d for d in devices}
    expected = {"lines": 0, "nat": 0, "quarantine": {}, "per_tenant": {}}
    files = {}
    for i, count in enumerate(per_minute(lines_total, rng)):
        start = NOW - datetime.timedelta(minutes=HOURS * 60 - i)
        rows = []
        for _ in range(count):
            moment = start + datetime.timedelta(seconds=rng.randrange(60), milliseconds=rng.randrange(1000))
            if rng.random() < 0.003:
                host, tenant = rng.choice(UNKNOWN), "isp-demo"
                rows.append((moment, tenant, "UNKNOWN_DEVICE", nat_line(
                    moment, host, f"sub-ex-{rng.randrange(100000):05d}", "198.18.9.9", 40000, "192.0.2.80", 443,
                    "203.0.113.250", 40000, "TCP")))
                continue
            d = rng.choices(devices, weights)[0]
            if d["hostname"] == SILENT and moment >= SILENT_SINCE:
                d = by_host["EXAMPLE-SITEB-R06"]
            user = f"sub-ex-{rng.randrange(100000):05d}"
            spike = d["hostname"] == SPIKE and moment >= SPIKE_SINCE and rng.random() < 0.05
            if spike or rng.random() < 0.002:
                reason, line = malformed(rng, moment, d["hostname"], user)
                rows.append((moment, d["tenant"], reason, line))
                continue
            dport, _ = rng.choices(PORTS, [w for _, w in PORTS])[0]
            proto = "UDP" if dport in (53, 123) or (dport == 443 and rng.random() < 0.1) else "TCP"
            private = f"{SUBSCRIBERS[d['site']]}.0"
            a, b, c = (int(x) for x in private.split(".")[:3])
            private = f"{a}.{b}.{c + rng.randrange(64)}.{rng.randrange(1, 255)}"
            net = d["pool"].split("/")[0].rsplit(".", 1)
            public = f"{net[0]}.{int(net[1]) + rng.randrange(16)}"
            rows.append((moment, d["tenant"], None, nat_line(
                moment, d["hostname"], user, private, rng.randrange(1024, 65536), rng.choice(DESTINATIONS), dport,
                public, rng.randrange(1024, 65536), proto)))
        if start <= PLANTED[0] < start + datetime.timedelta(minutes=1):
            t, host, user, private, sport, dest, dport, public, pport = PLANTED
            rows.append((t, "isp-demo", None, nat_line(t, host, user, private, sport, dest, dport, public, pport, "TCP")))
        rows.sort(key=lambda r: r[0])
        # A minute file holds what arrived in that minute, in the archive's zone.
        local = (start + datetime.timedelta(minutes=1)).astimezone(ZONE)
        for moment, tenant, reason, line in rows:
            path = out / "lines" / tenant / f"{local:%Y/%m/%d/%H/%M}.log"
            files.setdefault(path, []).append(line)
            expected["lines"] += 1
            t = expected["per_tenant"].setdefault(tenant, {"lines": 0, "nat": 0, "quarantined": 0})
            t["lines"] += 1
            if reason is None:
                expected["nat"] += 1
                t["nat"] += 1
            else:
                expected["quarantine"][reason] = expected["quarantine"].get(reason, 0) + 1
                t["quarantined"] += 1
    for path, text in files.items():
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("\n".join(text) + "\n")
    return expected


def at(minutes_before_now):
    return (NOW - datetime.timedelta(minutes=minutes_before_now)).strftime("%Y-%m-%dT%H:%M:%SZ")


OPERATOR = "ex-operator (uid 1001)"   # the monitor records "<user> (uid N)" for socket commands


def alert_timeline():
    """Fictional alert history over the seed's day, consistent with its lines. Summaries use the checks' formats."""
    episodes = [
        # EXAMPLE-SITEB-R07 stops 12 min before NOW; its silence threshold is 5 min.
        {"rule": "device_silent", "subject": "dev-0007", "level": "critical", "value": 420.0,
         "summary": "EXAMPLE-SITEB-R07 (192.0.2.27): no logs for 7 min, threshold 5 min",
         "from": at(7), "to": None, "acknowledge": None, "silence": None},
        # Two routers outside the inventory send all day; someone silenced it while they are added.
        {"rule": "unknown_sender_seen", "subject": "lines matching no device", "level": "warning", "value": 4.0,
         "summary": "lines matching no device: 4 lines in 5 min that match no device in the inventory",
         "from": at(24 * 60 - 5), "to": None, "acknowledge": None,
         "silence": {"at": at(24 * 60 - 30), "until": "2026-12-04T22:00:00Z", "by": OPERATOR,
                     "comment": "Fictional: two new routers are being added to the inventory"}},
        # The evening peak: the worker fell behind for half an hour and caught up.
        {"rule": "worker_lag", "subject": "isp-ingest-worker", "level": "warning", "value": 412000.0,
         "summary": "isp-ingest-worker is 412000 records behind, 6.2 min at its recent rate",
         "from": at(17 * 60 + 50), "to": at(17 * 60 + 19),
         "acknowledge": {"at": at(17 * 60 + 40), "by": OPERATOR, "comment": "Fictional: evening peak, watching"},
         "silence": None},
        # A writer restarted at night.
        {"rule": "pipeline_down", "subject": "isp-segment-writer@1", "level": "critical", "value": 1.0,
         "summary": "isp-segment-writer@1 is not ready: /ready answered 503",
         "from": at(11 * 60 + 48), "to": at(11 * 60 + 44), "acknowledge": None, "silence": None},
        # The data disk crossed 70 % and is still above; acknowledged.
        {"rule": "disk_warning", "subject": "/data", "level": "warning", "value": 72.0,
         "summary": "/data is 72% used, threshold 70%, 1180 GiB free",
         "from": at(9 * 60), "to": None,
         "acknowledge": {"at": at(8 * 60 + 30), "by": OPERATOR, "comment": "Fictional: retention runs tonight"},
         "silence": None},
    ]
    return {"start": at(HOURS * 60), "end": at(0), "poll_seconds": 60, "episodes": episodes}


def run(command, **options):
    result = subprocess.run(command, capture_output=True, text=True, **options)
    if result.returncode != 0:
        raise Failure(f"{Path(command[0]).name} {command[1] if len(command) > 1 else ''} exited "
                      f"{result.returncode}: {result.stderr.strip()[-1500:]}")
    return result.stdout


def in_container(bin_dir, out, command):
    """Runs one static binary as the current user with the seed mounted at /seed and no network."""
    result = subprocess.run(["docker", "run", "--rm", "--network", "none", "--user", f"{os.getuid()}:{os.getgid()}",
                             "--security-opt", "no-new-privileges:true", "--entrypoint", command[0],
                             "-v", f"{bin_dir.resolve()}:/isp:ro", "-v", f"{out}:/seed", "-w", "/seed",
                             POSTGRES, *command[1:]], capture_output=True, text=True)
    if result.returncode != 0:
        raise Failure(f"{command[0]} exited {result.returncode}: {result.stderr.strip()[-1500:]}")
    return result.stdout


def docker(*arguments, check=True):
    result = subprocess.run(["docker", *arguments], capture_output=True, text=True)
    if check and result.returncode != 0:
        raise Failure(f"docker {arguments[0]}: {result.stderr.strip()[-800:]}")
    return result


def start_postgres(out, port):
    if running(CONTAINER):
        raise Failure(f"a container {CONTAINER} already exists; run `ui_seed.py down --out <dir>` first")
    password = (out / "secrets/postgres-admin").read_text().strip()
    docker("run", "-d", "--rm", "--name", CONTAINER, "--user", f"{os.getuid()}:{os.getgid()}",
           "--security-opt", "no-new-privileges:true", "--memory", "512m",
           "-p", f"127.0.0.1:{port}:5432", "-v", f"{out / 'pgdata'}:/var/lib/postgresql",
           "-e", f"POSTGRES_USER={ADMIN}", "-e", f"POSTGRES_PASSWORD={password}", "-e", f"POSTGRES_DB={DATABASE}",
           POSTGRES)
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        ready = docker("exec", CONTAINER, "pg_isready", "-h", "127.0.0.1", "-U", ADMIN, "-d", DATABASE, check=False)
        if ready.returncode == 0:
            # The entrypoint restarts the server once after the first initdb; wait for a query to answer.
            if sql(ADMIN, "SELECT 1", check=False) == "1":
                return
        time.sleep(1)
    raise Failure("PostgreSQL did not become ready in 90 s")


def sql(user, query, check=True):
    result = docker("exec", CONTAINER, "psql", "-U", user, "-d", DATABASE, "-At", "-v", "ON_ERROR_STOP=1",
                    "-c", query, check=check)
    return result.stdout.strip()


def platform_yaml(out, port):
    text = (ROOT / "configs/platform.example.yaml").read_text()
    for old, new in (("  port: 5432\n", f"  port: {port}\n"),
                     ("user: isp_log_writer ", f"user: {ADMIN} "),
                     ("password_file: /etc/isp-log-platform/secrets/catalog-password",
                      f"password_file: {out / 'secrets/postgres-admin'}"),
                     ("data_root: /data/parquet ", f"data_root: {out / 'data/parquet'} "),
                     ("inprogress_dir: /data/parquet/.inprogress ",
                      f"inprogress_dir: {out / 'data/parquet/.inprogress'} "),
                     ("quarantine_root: /data/quarantine", f"quarantine_root: {out / 'data/quarantine'}"),
                     ("environment: production ", "environment: development "),
                     ("    user: isp_log_monitor ", f"    user: {ADMIN} "),
                     ("password_file: /etc/isp-log-platform/secrets/monitor-password",
                      f"password_file: {out / 'secrets/postgres-admin'}")):
        if old not in text:
            raise Failure(f"configs/platform.example.yaml no longer contains {old.strip()}")
        text = text.replace(old, new, 1)
    path = out / "platform.yaml"
    path.write_text(text)
    return path


def seed(args):
    out = args.out.resolve()
    if out.exists() and any(out.iterdir()):
        raise Failure(f"{out} is not empty; give a new or empty dir (nothing is ever deleted here)")
    binary = {name: args.bin_dir.resolve() / name for name in ("isp-parse", "isp-segment", "isp-catalog",
                                                                "isp-inventory")}
    binary["isp-ui-seed"] = args.tool.resolve()
    for name, path in binary.items():
        if not os.access(path, os.X_OK):
            raise Failure(f"{path} is missing; build the static binaries first")
    started = time.monotonic()
    for sub in ("secrets", "pgdata", "work", "data/parquet", "data/quarantine"):
        (out / sub).mkdir(parents=True, exist_ok=True)
    (out / "secrets").chmod(0o700)
    secret = out / "secrets/postgres-admin"
    secret.write_text(secrets.token_hex(24) + "\n")
    secret.chmod(0o600)

    devices = routers()
    inventory = out / "devices.yaml"
    inventory.write_text(inventory_yaml(devices))
    run([binary["isp-inventory"], "check", "--inventory", inventory])
    expected = generate(out, devices, args.lines, args.seed)
    print(f"==> {expected['lines']} fictional lines written ({expected['nat']} NAT, "
          f"{expected['lines'] - expected['nat']} to be quarantined)")

    # Parse each tenant's lines. isp-parse records the input's absolute path in every event id, so it runs in a
    # container that sees the seed as /seed: the dev machine's paths never enter the data.
    counted = {"events": 0, "quarantined": 0, "quarantine": {}}
    parsed = []
    for tenant, _, _ in TENANTS:
        if not (out / "lines" / tenant).exists():
            continue
        in_container(args.bin_dir, out, ["/isp/isp-parse", "--tenant", tenant, "--input", f"/seed/lines/{tenant}",
                                         "--inventory", "/seed/devices.yaml",
                                         "--out", f"/seed/work/events-{tenant}.jsonl",
                                         "--quarantine", f"/seed/work/quarantine-{tenant}.jsonl",
                                         "--report", f"/seed/work/parse-{tenant}.json"])
        parsed.append(out / f"work/events-{tenant}.jsonl")
        with (out / f"work/quarantine-{tenant}.jsonl").open() as f:
            for line in f:
                reason = json.loads(line).get("reason", "?").removeprefix("QUARANTINE_REASON_")
                counted["quarantine"][reason] = counted["quarantine"].get(reason, 0) + 1
                counted["quarantined"] += 1
    # One stream in arrival order, as the worker would hand it to the writer; otherwise a second tenant's
    # events would look late.
    events_all = out / "work/events.jsonl"
    handles = [path.open() for path in parsed]
    try:
        key = lambda line: (json.loads(line)["receiveTimeUtc"], json.loads(line)["eventTimeUtc"])  # noqa: E731
        with events_all.open("w") as merged:
            for line in heapq.merge(*handles, key=key):
                merged.write(line)
                counted["events"] += 1
    finally:
        for handle in handles:
            handle.close()
    if counted["events"] != expected["nat"] or counted["quarantine"] != expected["quarantine"]:
        raise Failure(f"parse counts differ: expected {expected['nat']} events and {expected['quarantine']}, "
                      f"got {counted['events']} and {counted['quarantine']}")
    print(f"==> parsed: {counted['events']} events, quarantined {counted['quarantine']}")

    segments = out / "work/segments"
    run([binary["isp-segment"], "--input", events_all, "--out-dir", segments, "--window-minutes", "15",
         "--writer-id", "seed", "--report", out / "work/segment-report.json"])
    for tenant_dir in segments.glob("tenant=*"):
        tenant_dir.rename(out / "data/parquet" / tenant_dir.name)

    start_postgres(out, args.port)
    config = platform_yaml(out, args.port)
    catalog = [binary["isp-catalog"]]
    run([*catalog, "migrate", "--config", config])
    for tenant, _, _ in TENANTS:
        run([*catalog, "add-tenant", "--config", config, "--tenant", tenant])
    run([*catalog, "load-inventory", "--config", config, "--inventory", inventory, "--actor", "ui-seed"])
    report = run([*catalog, "reconcile", "--config", config, "--data-root", out / "data/parquet", "--apply"])
    rows = int(sql(ADMIN, "SELECT coalesce(sum(row_count), 0) FROM isp_catalog.segments"))
    published = int(sql(ADMIN, "SELECT count(*) FROM isp_catalog.segments"))
    manifests = len(list((out / "data/parquet").rglob("*.manifest.json")))
    if rows != counted["events"] or published != manifests or published == 0:
        raise Failure(f"catalog does not match: {rows} rows in {published} segments, expected {counted['events']} "
                      f"rows in {manifests} segments. reconcile said: {report.strip()[-600:]}")
    devices_in_catalog = int(sql(ADMIN, "SELECT count(*) FROM isp_catalog.devices"))

    # Quarantine: the store's own file writer and the catalog's own registration.
    stored = json.loads(run([binary["isp-ui-seed"], "quarantine", "--config", config,
                             *[a for t, _, _ in TENANTS if (out / f"work/quarantine-{t}.jsonl").exists()
                               for a in ("--input", out / f"work/quarantine-{t}.jsonl")]]))
    in_catalog = dict(line.split("|") for line in sql(
        ADMIN, "SELECT reason, count(*) FROM isp_catalog.quarantined_records GROUP BY 1").splitlines())
    in_catalog = {reason: int(n) for reason, n in in_catalog.items()}
    if stored["by_reason"] != counted["quarantine"] or in_catalog != counted["quarantine"]:
        raise Failure(f"quarantine store does not match the parser: parser {counted['quarantine']}, "
                      f"tool {stored['by_reason']}, catalog {in_catalog}")
    admin = ["--config", config, "--user", ADMIN, "--password-file", out / "secrets/postgres-admin"]
    run([binary["isp-catalog"], "quarantine-list", *admin])
    # The export verifies every file it reads against the catalog's SHA-256.
    want = min(20, counted["quarantine"].get("UNKNOWN_DEVICE", 0))
    run([binary["isp-catalog"], "quarantine-export", *admin, "--reason", "UNKNOWN_DEVICE", "--limit", "20",
         "--out", out / "work/export-check.jsonl"])
    exported = len((out / "work/export-check.jsonl").read_text().splitlines())
    if exported != want or want == 0:
        raise Failure(f"quarantine-export wrote {exported} records, expected {want}")
    print(f"==> quarantine store: {stored['records']} records in {stored['files']} files, "
          f"by reason as parsed; export verified {exported}")

    # Alerts: the monitor's own lifecycle and history writer, over a fictional timeline.
    timeline = alert_timeline()
    (out / "work/alert-timeline.json").write_text(json.dumps(timeline, indent=2) + "\n")
    played = json.loads(run([binary["isp-ui-seed"], "alerts", "--config", config,
                             "--rules", ROOT / "configs/alert-rules.example.yaml",
                             "--timeline", out / "work/alert-timeline.json"]))
    kinds = {k: int(n) for k, n in (line.split("|") for line in sql(
        ADMIN, "SELECT kind, count(*) FROM isp_monitor.alert_events GROUP BY 1").splitlines())}
    open_rows = sql(ADMIN, "SELECT rule_id || ':' || subject || ':' || state || ':' || (ack_by IS NOT NULL) || ':' "
                           "|| (silenced_until IS NOT NULL) FROM isp_monitor.open_alerts ORDER BY 1").splitlines()
    episodes = timeline["episodes"]
    want_open = sorted(f"{e['rule']}:{e['subject']}:firing:{str(e['to'] is None and bool(e['acknowledge'])).lower()}:"
                       f"{str(bool(e['silence'])).lower()}" for e in episodes if e["to"] is None)
    expected_kinds = {"fired": len(episodes), "resolved": sum(e["to"] is not None for e in episodes),
                      "acknowledged": sum(bool(e["acknowledge"]) for e in episodes),
                      "silenced": sum(bool(e["silence"]) for e in episodes)}
    if any(kinds.get(k, 0) != n for k, n in expected_kinds.items()) or kinds != played["by_kind"] \
            or open_rows != want_open:
        raise Failure(f"alert history does not match the timeline: expected {expected_kinds} and open {want_open}, "
                      f"got {kinds} (tool said {played['by_kind']}) and open {open_rows}")
    print(f"==> alert history: {played['events_written']} events {kinds}, {len(open_rows)} open")
    summary = {"lines": expected["lines"], "events": counted["events"], "quarantined": counted["quarantine"],
               "quarantine_files": stored["files"], "alert_events": kinds, "open_alerts": len(open_rows),
               "segments": published, "devices": devices_in_catalog, "tenants": [t for t, _, _ in TENANTS],
               "per_tenant": expected["per_tenant"], "window_utc": [str(NOW - datetime.timedelta(hours=HOURS)),
                                                                     str(NOW)],
               "seconds": round(time.monotonic() - started, 1), "port": args.port}
    (out / "seed-report.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(f"==> catalog: {published} segments with {rows} rows, {devices_in_catalog} devices; "
          f"counts reconcile ({summary['seconds']} s)")
    print(f"==> PostgreSQL {CONTAINER} on 127.0.0.1:{args.port}")


def running(name):
    return docker("container", "inspect", name, check=False).returncode == 0


def stack(args):
    out = args.out.resolve()
    if (out / "seed-report.json").exists():
        if not running(CONTAINER):
            start_postgres(out, args.port)
        print(f"==> PostgreSQL {CONTAINER} on 127.0.0.1:{args.port} with the seed in {out}")
    else:
        seed(args)
    if not running(WEB_CONTAINER):
        docker("run", "-d", "--rm", "--name", WEB_CONTAINER, "-p", f"127.0.0.1:{args.web_port}:8080",
               "--read-only", "--tmpfs", "/tmp", "--cap-drop", "ALL", "--security-opt", "no-new-privileges",
               "-v", f"{ROOT / 'web'}:/srv/web:ro",
               "-v", f"{ROOT / 'web/e2e/stack/nginx.conf'}:/etc/nginx/conf.d/default.conf:ro", NGINX)
    if docker("network", "inspect", MCP_NETWORK, check=False).returncode != 0:
        docker("network", "create", "--internal", MCP_NETWORK)
    attached = docker("container", "inspect", "-f", "{{json .NetworkSettings.Networks}}", WEB_CONTAINER).stdout
    if MCP_NETWORK not in json.loads(attached):
        docker("network", "connect", "--alias", "ui", MCP_NETWORK, WEB_CONTAINER)
    print(f"==> nginx {WEB_CONTAINER}: http://127.0.0.1:{args.web_port}/mockups/, and http://ui:8080/ on the internal "
          f"network {MCP_NETWORK} (stop both with make ui-stack-down)")


def down(_args):
    for name in (WEB_CONTAINER, CONTAINER):
        if running(name):
            docker("container", "stop", name)
    print(f"==> {WEB_CONTAINER} and {CONTAINER} stopped; the data stays")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    s = sub.add_parser("seed")
    s.add_argument("--bin-dir", type=Path, required=True)
    s.add_argument("--tool", type=Path, required=True)
    s.add_argument("--out", type=Path, required=True)
    s.add_argument("--lines", type=int, default=300_000)
    s.add_argument("--seed", type=int, default=20261204)
    s.add_argument("--port", type=int, default=55433)
    u = sub.add_parser("stack")
    u.add_argument("--bin-dir", type=Path, required=True)
    u.add_argument("--tool", type=Path, required=True)
    u.add_argument("--out", type=Path, required=True)
    u.add_argument("--lines", type=int, default=300_000)
    u.add_argument("--seed", type=int, default=20261204)
    u.add_argument("--port", type=int, default=55433)
    u.add_argument("--web-port", type=int, default=8088)
    sub.add_parser("down")
    args = parser.parse_args()
    if args.command in ("seed", "stack") and not 1000 <= args.lines <= 5_000_000:
        parser.error("--lines must be between 1000 and 5000000")
    try:
        {"seed": seed, "stack": stack, "down": down}[args.command](args)
    except Failure as error:
        print(f"error: {error}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
