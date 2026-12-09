#!/usr/bin/env python3
"""Write the fictional BNG NAT fixtures in tests/fixtures/bng/ (ADR 0033).

    .venv/bin/python -I scripts/gen_bng_fixtures.py

Every value is fictional: documentation and CGNAT address ranges, made-up hostnames, usernames,
triggers and process ids. Only the line *shape* follows the one real sample (field names, field
order, quoting, separators, the time field), which was read for counts and shapes only and is never
copied. The output is deterministic. The expected JSON files are written by the parser-bng golden
test and then put in the corpus's form (proto field names, `Z` times, sorted extensions):

    UPDATE_BNG_GOLDEN=1 cargo test -p parser-bng --test golden
    .venv/bin/python -I scripts/gen_bng_fixtures.py --normalize-expected

and reviewed by hand before they are committed.
"""

from __future__ import annotations

import datetime as dt
import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
OUT = ROOT / "tests" / "fixtures" / "bng"

HOST = "example-bng-01"
PROCID = "4242"
LOCAL = dt.timedelta(hours=5)  # the example device's zone (Asia/Karachi, D-05 default)
FIELDS = ["TRIG", "PROTO", "SSUBIX", "IATYP", "USERNAME", "ISADDR", "IDADDR", "ISPORT", "IDPORT",
          "XATYP", "XSADDR", "XDADDR", "XSPORT", "XDPORT"]


def utc(text: str) -> dt.datetime:
    return dt.datetime.fromisoformat(text.replace("Z", "+00:00"))


def header_time(t: dt.datetime) -> str:
    return t.strftime("%Y-%m-%dT%H:%M:%S.") + f"{t.microsecond // 1000:03d}Z"


def local(t: dt.datetime) -> str:
    return (t + LOCAL).strftime("%Y-%m-%d %H:%M:%S")


def sd(values: dict[str, str], order: list[str] | None = None) -> str:
    keys = order if order is not None else FIELDS
    return "[nsess " + " ".join(f'{k}="{values[k]}"' for k in keys) + "]"


def line(msgid: str, written: dt.datetime, values: dict[str, str], time_text: str,
         host: str = HOST, order: list[str] | None = None) -> str:
    return (f"<134>1 {header_time(written)} {host} NAT {PROCID} {msgid} {sd(values, order)} "
            f"time='{time_text}'.")


def session(proto: str, user: str, inside: str, iport: str, dest: str, dport: str, public: str,
            xport: str) -> dict[str, str]:
    return {"TRIG": "EXMP", "PROTO": proto, "SSUBIX": "0", "IATYP": "IPv4", "USERNAME": user,
            "ISADDR": inside, "IDADDR": dest, "ISPORT": iport, "IDPORT": dport, "XATYP": "IPv4",
            "XSADDR": public, "XDADDR": dest, "XSPORT": xport, "XDPORT": dport}


def closed(values: dict[str, str]) -> dict[str, str]:
    return {**values, "TRIG": "EXMPLE"}


def pair(written: str, started: str, values: dict[str, str]) -> tuple[str, str]:
    """Both lines are written when the session closes: SADD carries the start, SDEL the end."""
    w = utc(written)
    return (line("SADD", w, values, local(utc(started))),
            line("SDEL", w, closed(values), local(w.replace(microsecond=0))))


def session_pairs() -> list[str]:
    tcp = session("6", "user.Example01", "100.64.12.34", "40001", "198.51.100.20", "443",
                  "203.0.113.130", "1024")
    udp = session("17", "A.B.C9", "100.127.255.254", "53001", "198.51.100.53", "53",
                  "203.0.113.131", "2048")
    icmp = session("1", "Ex4mple.User", "100.64.0.1", "512", "198.51.100.7", "0",
                   "203.0.113.132", "3072")
    reuse = session("6", "second.Example2", "100.80.1.2", "50000", "198.51.100.21", "80",
                    "203.0.113.130", "1024")
    lone_end = session("6", "lone.End3", "100.90.0.9", "41000", "198.51.100.22", "8080",
                       "203.0.113.133", "4096")
    lone_start = session("17", "", "100.100.3.3", "42000", "198.51.100.23", "123",
                         "203.0.113.134", "5120")
    a = pair("2026-11-18T19:15:20.120Z", "2026-11-18T19:13:41Z", tcp)
    b = pair("2026-11-18T19:15:40.450Z", "2026-11-18T19:14:50Z", udp)
    c = pair("2026-11-18T19:16:10.010Z", "2026-11-18T19:15:49Z", icmp)
    d = pair("2026-11-18T19:18:05.300Z", "2026-11-18T19:16:20Z", reuse)
    end_only = pair("2026-11-18T19:19:00.000Z", "2026-11-18T19:17:40Z", lone_end)[1]
    start_only = pair("2026-11-18T19:19:30.999Z", "2026-11-18T19:19:01Z", lone_start)[0]
    return [
        a[0], a[1],            # a TCP pair, in order
        b[1], b[0],            # a UDP pair whose SDEL comes first in the stream
        c[0], c[1],            # an ICMP pair: ports 0, the query id in the source ports
        d[0], d[1],            # the TCP pair's public IP and port again, for a later session
        end_only,              # an SDEL with no SADD
        start_only,            # an SADD with no SDEL, and an empty USERNAME
    ]


def unparsed() -> list[str]:
    w = utc("2026-11-18T19:17:00.500Z")
    good = session("6", "user.Example01", "100.64.12.34", "40001", "198.51.100.20", "443",
                   "203.0.113.130", "1024")
    end = local(w.replace(microsecond=0))
    full = line("SDEL", w, good, end)
    cut_sd = full[: full.index('ISPORT="')]                  # ends inside the structured data
    cut_time = full[: full.index("time='") + len("time='2026-11-19 00:1")]
    ipv6 = {**good, "IATYP": "IPv6", "XATYP": "IPv6", "ISADDR": "2001:db8::10",
            "IDADDR": "2001:db8:1::20", "XSADDR": "2001:db8:2::30", "XDADDR": "2001:db8:1::20"}
    no_user = [f for f in FIELDS if f != "USERNAME"]
    duplicate = FIELDS[:2] + ["PROTO"] + FIELDS[2:]
    return [
        cut_sd,                                                        # TRUNCATED_MESSAGE
        cut_time,                                                      # TRUNCATED_MESSAGE
        f"<134>1 {header_time(w)} {HOST} EXAMPLEDAEMONAP {PROCID} EXAMPLEMSG1 - "
        "a fictional line from another application",                  # UNSUPPORTED_FORMAT
        "SDEL fictional line with no syslog header time='2026-11-19 00:17:00'.",  # MISSING_SYSLOG_HEADER
        line("SDEL", w, ipv6, end),                                    # UNSUPPORTED_FORMAT (IPv6, D-41)
        line("SDEL", w, {**good, "PROTO": "47"}, end),                 # UNSUPPORTED_FORMAT (protocol)
        line("SDEL", w, {**good, "ISADDR": "100.64.1.300"}, end),      # INVALID_IP_ADDRESS
        line("SDEL", w, {**good, "XSPORT": "70000"}, end),             # INVALID_PORT
        line("SDEL", w, good, end, order=no_user),                     # MALFORMED_SYNTAX (missing)
        line("SDEL", w, good, end, order=duplicate),                   # MALFORMED_SYNTAX (duplicate)
        line("SDEL", w, good, end, host="example-bng-99"),             # DEVICE_IDENTITY_MISMATCH
        line("SDEL", w, good, w.strftime("%Y-%m-%d %H:%M:%S")),        # INVALID_TIMESTAMP (zone)
        line("SUPD", w, good, end),                                    # UNSUPPORTED_FORMAT (msgid)
        full.replace("time='", "time=").replace("'.", "."),            # MALFORMED_SYNTAX (no quotes)
    ]


def snake(name: str) -> str:
    return re.sub(r"(?<!^)([A-Z])", r"_\1", name).lower()


def normalized(value, key: str = ""):
    """proto field names, UTC written with Z, extension keys sorted; field order is kept. The JSON writer leaves out
    zero values, but check_fixtures.py reads ingest_ref.position, so the first line's offset 0 is written out."""
    if isinstance(value, dict):
        if key == "extensions":
            return {k: value[k] for k in sorted(value)}
        if key == "ingest_ref":
            value = {"position": "0", **value} if "position" not in value else value
            value = {k: value[k] for k in ("stream", "position") if k in value} | value
        return {snake(k): normalized(v, snake(k)) for k, v in value.items()}
    if isinstance(value, list):
        return [normalized(v, key) for v in value]
    if isinstance(value, str) and re.fullmatch(r"\d{4}-\d\d-\d\dT[0-9:.]+\+00:00", value):
        return value.removesuffix("+00:00") + "Z"
    return value


def normalize_expected() -> int:
    for path in sorted(OUT.glob("*.expected.json")):
        data = normalized(json.loads(path.read_text(encoding="utf-8")))
        path.write_text(json.dumps(data, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        print(f"normalized tests/fixtures/bng/{path.name}")
    return 0


def main() -> int:
    if sys.argv[1:] == ["--normalize-expected"]:
        return normalize_expected()
    OUT.mkdir(parents=True, exist_ok=True)
    for name, lines in (("session-pairs.log", session_pairs()), ("unparsed.log", unparsed())):
        (OUT / name).write_text("".join(f"{x}\n" for x in lines), encoding="utf-8")
        print(f"wrote tests/fixtures/bng/{name}: {len(lines)} lines")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
