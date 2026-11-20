#!/usr/bin/env python3
"""Streaming statistics over a MikroTik log corpus (rsyslog archive format).

    .venv/bin/python -I scripts/corpus_stats.py ~/isp-samples/anonymized/logs ~/isp-samples/anonymized/needs-review
    .venv/bin/python -I scripts/corpus_stats.py --json stats.json <files or dirs>

Purpose (Phase 0): measure the corpus for the capacity plan (D-02, docs/capacity-plan.md section 5)
and find real examples of every line shape for fixtures (dstnat, ICMP, IPv6, other chains...).
It classifies lines with the reference patterns from docs/spec/MIKROTIK_LOG_FORMAT.md section 2.
It is an analysis tool, NOT a parser: it produces no canonical events.

Output contains router names and file names. Run it on ANONYMIZED logs before sharing the output.

Per-minute rates are computed when files follow the archive layout .../YYYY/MM/DD/HH/MM.log.
Memory is bounded: per-file duplicate detection only, and fixed-size example lists.
"""

from __future__ import annotations

import argparse
import gzip
import hashlib
import ipaddress
import json
import re
import sys
from collections import Counter, defaultdict
from datetime import datetime
from pathlib import Path

HEADER = re.compile(r"^(?:<\d{1,3}>)?([A-Z][a-z]{2}) {1,2}(\d{1,2}) (\d{2}):(\d{2}):(\d{2}) +(\S+) +([^\s:]+): (.*)$")
REPEAT = re.compile(r"^message repeated (\d+) times: \[ ?(.*)\]$")
NAT_PORTS = re.compile(
    r"^(\S+) (\S+): in:(<[^>]*>|\S+) out:([^,\s]+), (.*?)proto ([A-Z0-9]+)(?: \(([^)]*)\))?, "
    r"([\d.]+):(\d+)->([\d.]+):(\d+), NAT \(([\d.]+):(\d+)->([\d.]+):(\d+)\)->([\d.]+):(\d+), len (\d+)$"
)
ICMP_NAT = re.compile(r"^(\S+) (\S+): .*proto ICMP \(type (\d+), code (\d+)\), ([\d.]+)->([\d.]+), NAT \(")
FW_SHAPE = re.compile(r"^(\S+) (\S+): in:(<[^>]*>|\S+) out:([^,\s]+), ")
IPV6_HINT = re.compile(r"\[[0-9A-Fa-f:]+\]|[0-9A-Fa-f]{1,4}::[0-9A-Fa-f]|::[0-9A-Fa-f]{1,4}:")
ARCHIVE_PATH = re.compile(r"(\d{4})/(\d{2})/(\d{2})/(\d{2})/(\d{2})\.log(?:\.gz)?$")
MONTHS = {m: i for i, m in enumerate(["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"], 1)}
RFC1918 = [ipaddress.ip_network(n) for n in ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16")]
CGNAT = ipaddress.ip_network("100.64.0.0/10")
EXAMPLES_PER_SHAPE = 5


def addr_class(s: str) -> str:
    try:
        ip = ipaddress.ip_address(s)
    except ValueError:
        return "invalid"
    if any(ip in n for n in RFC1918):
        return "rfc1918"
    if ip in CGNAT:
        return "cgnat-100.64/10"
    return "other (non-RFC1918, non-CGNAT)"


def percentile(hist: Counter, total: int, q: float) -> int:
    target, seen = total * q, 0
    for size in sorted(hist):
        seen += hist[size]
        if seen >= target:
            return size
    return 0


def iter_files(args: list[Path]):
    """(path, label); label = <input dir name>/<relative path>, unambiguous across inputs."""
    for a in args:
        if a.is_dir():
            for p in sorted(a.rglob("*")):
                if p.is_file() and (p.name.endswith(".log") or p.name.endswith(".log.gz")):
                    yield p, f"{a.name}/{p.relative_to(a).as_posix()}"
        elif a.is_file():
            yield a, a.name


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("inputs", nargs="+", type=Path)
    ap.add_argument("--json", type=Path, help="also write all statistics as JSON")
    ap.add_argument("--top", type=int, default=15, help="rows to show in top-N tables")
    a = ap.parse_args()

    c: Counter = Counter()
    sizes: Counter = Counter()
    shapes: Counter = Counter()
    examples: dict[str, list[str]] = defaultdict(list)
    routers: Counter = Counter()
    protos: Counter = Counter()
    states: Counter = Counter()
    nat_types: Counter = Counter()
    chains: Counter = Counter()
    sub_class: Counter = Counter()
    minute_bytes: dict[str, int] = {}
    minute_lines: dict[str, int] = {}
    lag_hist: Counter = Counter()  # event time minus file minute, in whole minutes (clamped)

    for path, label in iter_files(a.inputs):
        c["files"] += 1
        opener = gzip.open if path.name.endswith(".gz") else open
        am = ARCHIVE_PATH.search(path.as_posix())
        file_minute = None
        if am:
            y, mo, d, h, mi = (int(x) for x in am.groups())
            file_minute = datetime(y, mo, d, h, mi)
            key = f"{y:04d}-{mo:02d}-{d:02d} {h:02d}:{mi:02d}"
        seen_hashes: set[bytes] = set()
        prev_ts = None
        fbytes = flines = 0
        with opener(path, "rb") as fh:
            for lineno, bline in enumerate(fh, start=1):
                raw = bline.rstrip(b"\n").rstrip(b"\r")
                c["lines"] += 1
                c["bytes"] += len(bline)
                fbytes += len(bline)
                flines += 1
                sizes[len(raw) + 1] += 1
                loc = f"{label}:{lineno}"
                digest = hashlib.blake2b(raw, digest_size=12).digest()
                if digest in seen_hashes:
                    c["identical_line_repeats_in_file"] += 1
                seen_hashes.add(digest)
                try:
                    text = raw.decode("utf-8")
                except UnicodeDecodeError:
                    shapes["invalid-utf8"] += 1
                    continue
                if not text.strip():
                    shapes["empty"] += 1
                    continue
                m = HEADER.match(text)
                if not m:
                    shapes["no-syslog-header"] += 1
                    if len(examples["no-syslog-header"]) < EXAMPLES_PER_SHAPE:
                        examples["no-syslog-header"].append(loc)
                    continue
                mon, day, hh, mm, ss, _host, tag, body = m.groups()
                routers[tag] += 1
                ts = (MONTHS.get(mon, 0), int(day), int(hh), int(mm), int(ss))
                if prev_ts and ts < prev_ts:
                    c["out_of_order_within_file"] += 1
                prev_ts = ts
                if file_minute and ts[0]:
                    try:
                        ev = datetime(file_minute.year, ts[0], ts[1], ts[2], ts[3])
                        lag = int((ev - file_minute).total_seconds() // 60)
                        lag_hist[max(-60, min(60, lag))] += 1
                    except ValueError:
                        c["impossible_timestamp"] += 1
                r = REPEAT.match(body)
                if r:
                    c["repeated_message_lines"] += 1
                    c["repeated_message_events_collapsed"] += int(r.group(1))
                    body = r.group(2)
                fw = FW_SHAPE.match(body)
                if fw:
                    chains[fw.group(2).rstrip(":")] += 1
                    if fw.group(3).startswith("<pppoe-"):
                        c["pppoe_interface"] += 1
                    if "packet-mark:" in body:
                        c["packet_mark"] += 1
                    if "src-mac " in body:
                        c["src_mac"] += 1
                    cs = re.search(r"connection-state:([a-z-]+)(?:,([a-z]+))?", body)
                    if cs:
                        states[cs.group(1)] += 1
                        nat_types[cs.group(2) or "(none)"] += 1
                nm = NAT_PORTS.match(body)
                if nm:
                    shape = "nat-tcp-udp"
                    protos[nm.group(6) + (f" ({nm.group(7)})" if nm.group(7) else "")] += 1
                    sub_class[addr_class(nm.group(8))] += 1
                    if nm.group(8) == nm.group(14) == nm.group(10):
                        c["hairpin"] += 1
                    if addr_class(nm.group(10)) == "rfc1918":
                        c["private_destination"] += 1
                    if "dstnat" in body[:200]:
                        shape = "nat-dstnat"
                elif ICMP_NAT.match(body):
                    shape = "nat-icmp"
                    protos["ICMP"] += 1
                elif IPV6_HINT.search(body):
                    shape = "ipv6"
                elif fw and " NAT " not in body and "NAT (" not in body:
                    shape = "no-nat-firewall"
                elif fw:
                    shape = "firewall-other"
                else:
                    shape = "unknown-body"
                shapes[shape] += 1
                if len(examples[shape]) < EXAMPLES_PER_SHAPE:
                    examples[shape].append(loc)
        if file_minute:
            minute_bytes[key] = minute_bytes.get(key, 0) + fbytes
            minute_lines[key] = minute_lines.get(key, 0) + flines

    n = c["lines"] or 1
    out = {"totals": dict(c), "shapes": dict(shapes), "examples": dict(examples),
           "size_bytes": {"mean": round(c["bytes"] / n, 1), "p50": percentile(sizes, n, .5),
                          "p90": percentile(sizes, n, .9), "p99": percentile(sizes, n, .99),
                          "max": max(sizes) if sizes else 0},
           "routers": {"distinct": len(routers), "top": routers.most_common(a.top)},
           "protocols": protos.most_common(), "connection_states": states.most_common(),
           "nat_types": nat_types.most_common(), "chains": chains.most_common(),
           "subscriber_source_class": sub_class.most_common(),
           "event_minus_file_minute": sorted(lag_hist.items())}
    if minute_bytes:
        mins = len(minute_bytes)
        hours: dict[str, list[int]] = defaultdict(lambda: [0, 0])
        for k, b in minute_bytes.items():
            hours[k[:13]][0] += b
            hours[k[:13]][1] += minute_lines[k]
        peak_min = max(minute_bytes, key=minute_bytes.get)
        busy_hour = max(hours, key=lambda h: hours[h][0])
        out["rates"] = {
            "minutes_covered": mins,
            "avg_MB_per_s": round(sum(minute_bytes.values()) / mins / 60 / 1e6, 3),
            "avg_EPS": round(sum(minute_lines.values()) / mins / 60),
            "peak_minute": peak_min,
            "peak_minute_MB_per_s": round(minute_bytes[peak_min] / 60 / 1e6, 3),
            "peak_minute_EPS": round(minute_lines[peak_min] / 60),
            "busy_hour": busy_hour,
            "busy_hour_MB_per_s": round(hours[busy_hour][0] / 3600 / 1e6, 3),
            "busy_hour_EPS": round(hours[busy_hour][1] / 3600),
            "note": "busy-hour values assume a full hour of files; per-second bursts need receive timestamps (capacity plan 5.2)",
        }

    t = out["totals"]
    print(f"files={t.get('files', 0)} lines={t.get('lines', 0):,} bytes={t.get('bytes', 0):,}")
    print("size bytes: " + " ".join(f"{k}={v}" for k, v in out["size_bytes"].items()))
    if "rates" in out:
        print("rates: " + " ".join(f"{k}={v}" for k, v in out["rates"].items() if k != "note"))
    print("\nline shapes (count, first examples):")
    for s, k in shapes.most_common():
        print(f"  {s:22} {k:>12,}   {', '.join(examples.get(s, []))}")
    print("\ncounters: " + " ".join(f"{k}={v:,}" for k, v in sorted(t.items()) if k not in ("files", "lines", "bytes")))
    for title, data in (("protocols/flags", out["protocols"]), ("connection states", out["connection_states"]),
                        ("nat types", out["nat_types"]), ("chains", out["chains"]),
                        ("subscriber source class", out["subscriber_source_class"])):
        print(f"\n{title}: " + ", ".join(f"{k}={v:,}" for k, v in data[: a.top]))
    print(f"\nrouters: {len(routers)} distinct; top: " + ", ".join(f"{k}={v:,}" for k, v in routers.most_common(a.top)))
    if lag_hist:
        print("event minute - file minute (minutes: lines): " + ", ".join(f"{k}:{v:,}" for k, v in sorted(lag_hist.items())))
    if a.json:
        a.json.write_text(json.dumps(out, indent=2) + "\n")
        print(f"\nJSON written to {a.json}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
