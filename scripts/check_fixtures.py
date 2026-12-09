#!/usr/bin/env python3
"""Check the fixture corpus and guard against real data leaking into the repository.

    .venv/bin/python -I scripts/check_fixtures.py

Checks:
  1. Pairing: every input in tests/fixtures has exactly one expected file and vice versa, and the
     manifest lists each pair exactly once (no orphans on disk, no dangling manifest entries).
  2. Accounting: every input line yields exactly one event or one quarantine record (nothing is
     silently dropped); ids/positions/streams match the actual byte offsets; raw_message /
     raw_payload equal the input bytes.
  3. Coverage: every required case is covered by a fixture or listed under `missing:` with a reason.
  4. Provenance: origin is one of the allowed values; unverified shapes are marked synthetic.
  5. PII guard: no IPv4 or IPv6 address outside documentation / private / reserved ranges appears
     in tests/fixtures, configs, docs, README.md or source code.

The proto-level checks (strict JSON -> generated types, field rules) live in crates/common tests.
Helper tooling only; not part of the data path.
"""

from __future__ import annotations

import base64
import ipaddress
import json
import re
import sys
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parent.parent
FX = ROOT / "tests" / "fixtures"

ORIGINS = {
    "real",
    "real-anonymized",
    "real-anonymized+synthetic-context",
    "real-anonymized-modified",
    "synthetic",
}

# Phase 0 prompt step 5 + MIKROTIK_LOG_FORMAT.md section 6.
REQUIRED_CASES = {
    # valid
    "udp", "tcp-syn", "tcp-ack-psh", "tcp-ack-fin", "tcp-ack-rst", "snat", "dstnat", "icmp", "ipv6",
    "rfc3164-envelope", "rfc5424-envelope",
    # edge
    "identical-duplicate", "late-arrival", "year-missing", "timezone-missing", "out-of-order",
    "repeated-message", "hairpin", "pppoe-space", "pppoe-uppercase", "pppoe-leading-digit",
    "non-rfc1918-subscriber", "non-pppoe-interface", "packet-mark", "src-mac-present", "src-mac-absent",
    "double-space", "private-destination", "same-flow-different-len", "year-rollover", "clock-skew-future",
    "non-forward-chain", "routeros-topics", "out-interface-space", "priority-clause",
    # malformed
    "truncated", "bad-delimiters", "invalid-port", "invalid-ip", "invalid-utf8", "oversized", "empty",
    "unknown-format", "missing-nat", "missing-header", "invalid-timestamp", "ambiguous-timestamp",
    "device-identity-mismatch",
    # vendors
    "cisco", "huawei",
    # BNG NAT sessions (ADR 0033)
    "bng-sadd", "bng-sdel", "bng-pair", "bng-sdel-before-sadd", "bng-sdel-without-sadd",
    "bng-sadd-without-sdel", "bng-icmp", "bng-port-reuse", "bng-cgnat-inside", "bng-username-chars",
    "bng-timezone", "bng-identity-hostname", "bng-truncated", "bng-garbled", "bng-ipv6-flagged",
    "bng-time-cross-check",
}

# Ranges that may appear in committed files.
ALLOWED_NETS = [ipaddress.ip_network(n) for n in (
    "10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16",       # RFC 1918
    "100.64.0.0/10",                                       # RFC 6598 CGNAT
    "192.0.2.0/24", "198.51.100.0/24", "203.0.113.0/24",   # RFC 5737 documentation
    "198.18.0.0/15",                                       # RFC 2544 benchmarking
    "240.0.0.0/4",                                         # reserved; anonymizer overflow range
    "127.0.0.0/8", "0.0.0.0/32", "255.255.255.255/32",
)]
ALLOWED_NETS6 = [ipaddress.ip_network(n) for n in (
    "2001:db8::/32",                                       # RFC 3849 documentation
    "fe80::/10", "fc00::/7",                               # link-local, unique-local
    "::1/128", "::/128",
)]
# Exact strings that look like IPv4 but are not host addresses.
NOT_IPS = {"6.18.33.2", "100.0.0.0",  # kernel version; 100/8 network constant in the anonymizer
           "4.16.1.3"}                # the pinned rpm-build version (Step 1.12b)
PII_SCAN = [
    FX, ROOT / "configs", ROOT / "docs", ROOT / "README.md",
    ROOT / "crates", ROOT / "scripts", ROOT / "fuzz" / "fuzz_targets",
]
IPV4 = re.compile(r"(?<![\d.])(\d{1,3}(?:\.\d{1,3}){3})(?![\d.])")
IPV6 = re.compile(r"(?<![\w:])((?:[0-9A-Fa-f]{0,4}:){2,7}[0-9A-Fa-f]{0,4})(?![\w:.])")
# In source code, `e::E` style paths look like IPv6. A real address there contains a digit.
SOURCE_SUFFIXES = {".rs", ".py"}


def check_pii(errors: list[str]) -> int:
    scanned = 0
    for base in PII_SCAN:
        files = [base] if base.is_file() else sorted(p for p in base.rglob("*") if p.is_file())
        for path in files:
            text = path.read_bytes().decode("utf-8", errors="replace")
            scanned += 1
            for m in IPV4.finditer(text):
                s = m.group(1)
                if s in NOT_IPS:
                    continue
                try:
                    ip = ipaddress.ip_address(s)
                except ValueError:
                    continue  # not an address (e.g. deliberate invalid fixture value)
                if not any(ip in n for n in ALLOWED_NETS):
                    errors.append(f"PII guard: {path.relative_to(ROOT)}: address {s} outside allowed ranges")
            for m in IPV6.finditer(text):
                if path.suffix in SOURCE_SUFFIXES and not any(c.isdigit() for c in m.group(1)):
                    continue
                try:
                    ip6 = ipaddress.IPv6Address(m.group(1))
                except ValueError:
                    continue  # times, MACs, Rust paths: not IPv6 addresses
                if ip6.ipv4_mapped is not None:
                    if not any(ip6.ipv4_mapped in n for n in ALLOWED_NETS):
                        errors.append(f"PII guard: {path.relative_to(ROOT)}: address {m.group(1)} outside allowed ranges")
                elif not any(ip6 in n for n in ALLOWED_NETS6):
                    errors.append(f"PII guard: {path.relative_to(ROOT)}: IPv6 address {m.group(1)} outside allowed ranges")
    return scanned


def lines_with_offsets(data: bytes):
    pos = 0
    parts = data.split(b"\n")
    if parts and parts[-1] == b"":
        parts = parts[:-1]
    for part in parts:
        yield pos, part
        pos += len(part) + 1


def main() -> int:
    errors: list[str] = []
    manifest = yaml.safe_load((FX / "manifest.yaml").read_text(encoding="utf-8"))
    fixtures = manifest["fixtures"]

    # 1. pairing
    on_disk_inputs = {p.relative_to(FX).as_posix() for p in FX.rglob("*.log")}
    on_disk_expected = {p.relative_to(FX).as_posix() for p in FX.rglob("*.expected.json")}
    listed_inputs = [f["input"] for f in fixtures]
    listed_expected = [f["expected"] for f in fixtures]
    ids = [f["id"] for f in fixtures]
    for name, seq in (("id", ids), ("input", listed_inputs), ("expected", listed_expected)):
        for dup in {x for x in seq if seq.count(x) > 1}:
            errors.append(f"manifest: duplicate {name} {dup!r}")
    for orphan in sorted(on_disk_inputs - set(listed_inputs)):
        errors.append(f"pairing: input {orphan} is not in manifest.yaml")
    for orphan in sorted(on_disk_expected - set(listed_expected)):
        errors.append(f"pairing: expected file {orphan} is not in manifest.yaml")
    for f in fixtures:
        if f["input"].removesuffix(".log") != f["expected"].removesuffix(".expected.json"):
            errors.append(f"pairing: {f['id']}: input and expected names differ")
        for key in ("input", "expected"):
            if not (FX / f[key]).is_file():
                errors.append(f"pairing: {f['id']}: {key} file {f[key]} missing on disk")

    # 2. accounting + 4. provenance
    covered: set[str] = set()
    total_lines = total_events = total_quarantined = 0
    seen_ids: set[str] = set()
    for f in fixtures:
        fid = f["id"]
        if f["origin"] not in ORIGINS:
            errors.append(f"{fid}: unknown origin {f['origin']!r}")
        if not f.get("shape_verified", True) and f["origin"] != "synthetic":
            errors.append(f"{fid}: shape_verified=false requires origin synthetic")
        covered.update(f["cases"])
        if not (FX / f["input"]).is_file() or not (FX / f["expected"]).is_file():
            continue
        data = (FX / f["input"]).read_bytes()
        exp = json.loads((FX / f["expected"]).read_text(encoding="utf-8"))
        if set(exp) != {"events", "quarantined"}:
            errors.append(f"{fid}: expected file must have exactly 'events' and 'quarantined'")
            continue
        stream = f"fixture:{f['input']}"
        records = {}
        for kind, idkey in (("events", "event_id"), ("quarantined", "quarantine_id")):
            for rec in exp[kind]:
                rid = rec.get(idkey, "")
                if rid in seen_ids:
                    errors.append(f"{fid}: duplicate id {rid}")
                seen_ids.add(rid)
                ref = rec.get("ingest_ref", {})
                if ref.get("stream") != stream:
                    errors.append(f"{fid}: {rid}: ingest_ref.stream {ref.get('stream')!r} != {stream!r}")
                pos = int(ref.get("position", -1))
                if rid != f"{stream}@{pos}":
                    errors.append(f"{fid}: id {rid!r} does not equal stream@position")
                if pos in records:
                    errors.append(f"{fid}: two records for byte offset {pos}")
                records[pos] = (kind, rec)
        lines = list(lines_with_offsets(data))
        total_lines += len(lines)
        total_events += len(exp["events"])
        total_quarantined += len(exp["quarantined"])
        if len(records) != len(lines):
            errors.append(f"{fid}: {len(lines)} input lines but {len(records)} output records (silent drop?)")
        for pos, raw in lines:
            if pos not in records:
                errors.append(f"{fid}: line at byte {pos} has no event or quarantine record")
                continue
            kind, rec = records[pos]
            if kind == "events":
                if rec.get("raw_message", "").encode("utf-8") != raw:
                    errors.append(f"{fid}: event at byte {pos}: raw_message differs from input line")
            else:
                payload = base64.b64decode(rec.get("raw_payload", ""))
                if int(rec.get("raw_length", -1)) != len(raw):
                    errors.append(f"{fid}: quarantine at byte {pos}: raw_length != input length")
                if rec.get("raw_payload_truncated"):
                    if not raw.startswith(payload) or len(payload) >= len(raw) or not rec.get("raw_archive_ref"):
                        errors.append(f"{fid}: quarantine at byte {pos}: bad truncated payload / missing archive ref")
                elif payload != raw:
                    errors.append(f"{fid}: quarantine at byte {pos}: raw_payload differs from input bytes")
                if rec.get("reason", "QUARANTINE_REASON_UNSPECIFIED") == "QUARANTINE_REASON_UNSPECIFIED":
                    errors.append(f"{fid}: quarantine at byte {pos}: missing reason")
        if fid.startswith("malformed/") and exp["events"]:
            errors.append(f"{fid}: malformed fixtures must not produce events")

    # Golden NAT events must be admissible under the example inventory's NAT pools (ADR 0010).
    inventory = yaml.safe_load((ROOT / manifest["devices"]).read_text(encoding="utf-8"))
    pools = {
        d["device_id"]: [ipaddress.ip_network(n) for n in d["admission"]["nat_pools"]]
        for d in inventory["devices"]
    }
    for f in fixtures:
        path = FX / f["expected"]
        if not path.is_file():
            continue
        for ev in json.loads(path.read_text(encoding="utf-8")).get("events", []):
            device, public = ev.get("device_id"), ev.get("public_ip")
            if device not in pools:
                errors.append(f"{f['id']}: event device {device!r} is not in the inventory")
            elif public and not any(ipaddress.ip_address(public) in n for n in pools[device]):
                errors.append(f"{f['id']}: NAT IP {public} is outside the NAT pools of {device}")

    # 3. coverage
    missing_listed = {m["case"]: m.get("reason", "") for m in manifest.get("missing", [])}
    for case in sorted(REQUIRED_CASES):
        if case not in covered and case not in missing_listed:
            errors.append(f"coverage: required case {case!r} has no fixture and is not listed as missing")
        if case in covered and case in missing_listed:
            errors.append(f"coverage: case {case!r} is covered but still listed as missing")
    for case, reason in missing_listed.items():
        if not reason:
            errors.append(f"coverage: missing case {case!r} needs a reason")

    # 5. PII guard
    scanned = check_pii(errors)

    for e in errors:
        print(f"FAIL {e}")
    n_real = sum(1 for f in fixtures if f["origin"].startswith("real"))
    print(
        f"fixtures: {len(fixtures)} ({n_real} from real data, {len(fixtures) - n_real} synthetic), "
        f"{total_lines} input lines -> {total_events} events + {total_quarantined} quarantined; "
        f"cases covered {len(REQUIRED_CASES & covered)}/{len(REQUIRED_CASES)}, "
        f"listed missing {len(missing_listed)}; PII guard scanned {scanned} files"
    )
    print("check_fixtures: " + ("FAILED" if errors else "OK"))
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
