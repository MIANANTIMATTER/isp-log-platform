#!/usr/bin/env python3
"""Deterministically anonymize real MikroTik NAT log lines (files or whole archive trees).

Run this OUTSIDE the repository on real logs. Commit only selected lines of its *output*, and only
after a human has reviewed them. Raw logs, the key file, the overrides file and mapping.json must
never enter the repository.

    .venv/bin/python -I scripts/anonymize_mikrotik.py \\
        --key ~/isp-samples/.anon-key \\
        --overrides ~/isp-samples/anon-overrides.json \\
        --out ~/isp-samples/anonymized \\
        ~/isp-samples/raw            # files (*.log, *.log.gz) or directories (searched recursively)

Output (all files mode 0600, directory 0700):
    <out>/logs/<relative path>          anonymized lines of known NAT shape (same file layout as
                                        the input, so per-minute statistics still work)
    <out>/needs-review/<relative path>  header lines whose body is NOT the known NAT shape (ICMP,
                                        dstnat, IPv6, other chains...), anonymized with the same
                                        generic rules. Review these by eye before using any of them:
                                        unknown shapes may carry identifiers in unexpected places.
    <out>/skipped.txt                   "<file>:<line>" of lines with no syslog header (e.g. shell
                                        prompts copied with the logs). Content is not copied.
    <out>/mapping.json                  real -> fake mapping. Contains REAL values: never commit.
    <out>/summary.json                  counts only (safe to share)

Mapping rules (docs/spec/MIKROTIK_LOG_FORMAT.md section 6):
  * PPPoE names: keyed pseudo-random string with the same shape (case, digits, dots, hyphens,
    length, surrounding whitespace), so parser edge cases survive.
  * Header hostname / tag and non-generic interface names: overrides file, else a keyed placeholder.
  * MAC addresses: keyed pseudo-random hex, same case.
  * IPv4, one consistent mapping per address across all inputs:
      - RFC1918 (10/8, 172.16/12, 192.168/16) -> keyed address in the same block
      - CGNAT 100.64/10                         -> keyed address in 100.64/10
      - other 100/8 (subscriber pools outside CGNAT) -> 198.18.c.d / 198.19.c.d (RFC 2544)
      - public NAT (translated) addresses       -> 203.0.113.d (RFC 5737), last octet kept if free
      - other public addresses                  -> 198.51.100.2..254 (RFC 5737) in order of appearance
      - when a range is exhausted               -> 240.0.0.0/4 (reserved, never routable), sequential
  * IPv6: 2001:db8::/32 kept; fe80::/10 and fc00::/7 -> keyed in the same block;
    everything else -> keyed in 2001:db8::/32.
  * Timestamps, ports, protocols, flags, lengths and line order are unchanged.

Output depends only on (key, overrides, input order). Streaming, two passes, bounded memory (only
the mapping tables grow). Python standard library only.
"""

from __future__ import annotations

import argparse
import gzip
import hashlib
import hmac
import ipaddress
import json
import os
import re
import secrets
import string
import sys
from pathlib import Path

HEADER = re.compile(r"^([A-Z][a-z]{2} {1,2}\d{1,2} \d{2}:\d{2}:\d{2}) +(\S+) +([^\s:]+): (.*)$")
REPEAT = re.compile(r"^message repeated (\d+) times: \[ ?(.*)\]$")
BODY = re.compile(
    r"^(\S+) (\S+): in:(<[^>]*>|\S+) out:([^,\s]+), (.*?)proto ([A-Z0-9]+)(?: \(([^)]*)\))?, "
    r"([\d.]+):(\d+)->([\d.]+):(\d+), NAT \(([\d.]+):(\d+)->([\d.]+):(\d+)\)->([\d.]+):(\d+), len (\d+)$"
)
NAT_TARGET = re.compile(r"NAT \([^)]*?->\[?([0-9A-Fa-f.:]+?)\]?(?::\d+)?\)")
IPV4 = re.compile(r"(?<![\d.])(\d{1,3}(?:\.\d{1,3}){3})(?![\d.])")
IPV6 = re.compile(r"(?<![0-9A-Fa-f:])((?:[0-9A-Fa-f]{0,4}:){2,7}[0-9A-Fa-f]{0,4})(?![0-9A-Fa-f:.])")
MAC = re.compile(r"\b([0-9A-Fa-f]{2}(?::[0-9A-Fa-f]{2}){5})\b")
PPPOE = re.compile(r"<pppoe-([^>]*)>")
IFACE = re.compile(r"\b(in|out):(<[^>]*>|[^,\s]+)")
GENERIC_IFACE = re.compile(r"^(ether\d+|sfp\d*|sfp-sfpplus\d+|sfpplus\d+|qsfp\S*|bridge\d*|lo|wlan\d+|vlan\d+)$")

CGNAT = ipaddress.ip_network("100.64.0.0/10")
NET100 = ipaddress.ip_network("100.0.0.0/8")
PRIVATE_BLOCKS = [ipaddress.ip_network(n) for n in ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16")]
V6_DOC = ipaddress.ip_network("2001:db8::/32")
V6_LINK = ipaddress.ip_network("fe80::/10")
V6_ULA = ipaddress.ip_network("fc00::/7")
SPILL_BASE = int(ipaddress.ip_address("240.0.0.1"))
SPILL_LAST = int(ipaddress.ip_address("255.255.255.254"))


class Anonymizer:
    def __init__(self, key: bytes, overrides: dict):
        self.key = key
        self.host_over = overrides.get("hostnames", {})
        self.iface_over = overrides.get("interfaces", {})
        self.ip_map: dict[str, str] = dict(overrides.get("ips", {}))
        self.used_ips: set[str] = set(self.ip_map.values())
        self.name_map: dict[str, str] = {}
        self.used_names: set[str] = set()
        self.mac_map: dict[str, str] = {}
        self.host_map: dict[str, str] = {}
        self.iface_map: dict[str, str] = {}
        self.nat_ips: set[str] = set()
        self.next_public = 2  # 198.51.100.1 is reserved for the spec sample destination
        self.next_spill = SPILL_BASE
        self._token_re: dict[str, re.Pattern] = {}

    # -- keyed deterministic randomness -------------------------------------------------------
    def _stream(self, salt: str, value: str):
        counter = 0
        while True:
            block = hmac.new(self.key, f"{salt}|{value}|{counter}".encode(), hashlib.sha256).digest()
            yield from block
            counter += 1

    def _hex(self, salt: str, value: str, n: int) -> str:
        return hmac.new(self.key, f"{salt}|{value}".encode(), hashlib.sha256).hexdigest()[:n]

    # -- field mappers -------------------------------------------------------------------------
    def shape_fake(self, salt: str, value: str) -> str:
        rnd = self._stream(salt, value)
        out = []
        for ch in value:
            b = next(rnd)
            if ch.islower():
                out.append(string.ascii_lowercase[b % 26])
            elif ch.isupper():
                out.append(string.ascii_uppercase[b % 26])
            elif ch.isdigit():
                out.append(string.digits[b % 10])
            else:
                out.append(ch)
        return "".join(out)

    def pppoe(self, inner: str) -> str:
        core = inner.strip()
        if core not in self.name_map:
            fake = self.shape_fake("pppoe", core)
            while fake in self.used_names:
                fake = self.shape_fake("pppoe2", fake)
            self.name_map[core] = fake
            self.used_names.add(fake)
        lead = inner[: len(inner) - len(inner.lstrip())]
        trail = inner[len(inner.rstrip()):]
        return f"{lead}{self.name_map[core]}{trail}"

    def mac(self, value: str) -> str:
        key = value.upper()
        if key not in self.mac_map:
            h = self._hex("mac", key, 12)
            self.mac_map[key] = ":".join(h[i : i + 2] for i in range(0, 12, 2))
        fake = self.mac_map[key]
        return fake.upper() if value.upper() == value else fake

    def host(self, value: str) -> str:
        if value in self.host_over:
            return self.host_over[value]
        if value not in self.host_map:
            self.host_map[value] = f"HOST-{self._hex('host', value, 6).upper()}"
        return self.host_map[value]

    def iface(self, value: str) -> str:
        if value.startswith("<") or GENERIC_IFACE.match(value):
            return value
        if value in self.iface_over:
            return self.iface_over[value]
        if value not in self.iface_map:
            self.iface_map[value] = f"if-{self._hex('iface', value, 6)}"
        return self.iface_map[value]

    def _claim(self, candidate: str) -> str | None:
        if candidate in self.used_ips:
            return None
        self.used_ips.add(candidate)
        return candidate

    def _spill(self) -> str:
        while self.next_spill <= SPILL_LAST:
            cand = str(ipaddress.ip_address(self.next_spill))
            self.next_spill += 1
            if self._claim(cand):
                return cand
        raise RuntimeError("anonymized address space exhausted")

    def ip(self, value: str) -> str:
        if value in self.ip_map:
            return self.ip_map[value]
        try:
            addr = ipaddress.ip_address(value)
        except ValueError:
            return value  # not an address (e.g. 999.1.1.1 in a broken line); nothing to hide
        fake = None
        attempt = 0
        while fake is None:
            rnd = self._stream("ip", f"{value}|{attempt}")
            r1, r2, r3 = next(rnd), next(rnd), next(rnd)
            host = 1 + r3 % 254
            cand = None
            if any(addr in n for n in PRIVATE_BLOCKS):
                if addr in PRIVATE_BLOCKS[0]:
                    cand = f"10.{r1}.{r2}.{host}"
                elif addr in PRIVATE_BLOCKS[1]:
                    cand = f"172.{16 + r1 % 16}.{r2}.{host}"
                else:
                    cand = f"192.168.{r2}.{host}"
            elif addr in CGNAT:
                cand = f"100.{64 + r1 % 64}.{r2}.{host}"
            elif addr in NET100:
                if attempt >= 64:
                    fake = self._spill()  # already claimed
                else:
                    o = value.split(".")
                    cand = f"198.{18 + attempt % 2}.{o[2]}.{o[3]}" if attempt < 2 else f"198.19.{r2}.{host}"
            elif value in self.nat_ips:
                if attempt >= 64:
                    fake = self._spill()
                else:
                    last = value.split(".")[3]
                    cand = f"203.0.113.{last}" if attempt == 0 else f"203.0.113.{host}"
            elif self.next_public <= 254:
                cand = f"198.51.100.{self.next_public}"
                self.next_public += 1
            else:
                fake = self._spill()
            if fake is None and cand is not None:
                fake = self._claim(cand)
            attempt += 1
            if attempt > 2000:
                raise RuntimeError(f"could not allocate an anonymized address for {value}")
        self.ip_map[value] = fake
        return fake

    def ip6(self, value: str) -> str:
        try:
            addr = ipaddress.IPv6Address(value)
        except ValueError:
            return value  # times, MACs and other colon tokens are not IPv6 addresses
        if addr in V6_DOC:
            return value
        if value in self.ip_map:
            return self.ip_map[value]
        h = int(self._hex("ip6", str(addr), 32), 16)
        if addr in V6_LINK:
            fake = ipaddress.IPv6Address(int(ipaddress.IPv6Address("fe80::")) | (h & ((1 << 64) - 1)))
        elif addr in V6_ULA:
            fake = ipaddress.IPv6Address(int(ipaddress.IPv6Address("fd00::")) | (h & ((1 << 120) - 1)))
        else:
            fake = ipaddress.IPv6Address(int(ipaddress.IPv6Address("2001:db8::")) | (h & ((1 << 96) - 1)))
        out = fake.compressed if value.lower() == value else fake.compressed.upper()
        self.ip_map[value] = out
        return out

    # -- line processing -----------------------------------------------------------------------
    def prescan(self, body: str) -> None:
        m = BODY.match(body)
        if m:
            self.nat_ips.add(m.group(14))
            return
        t = NAT_TARGET.search(body)  # NAT target of other shapes (e.g. ICMP without ports)
        if t:
            self.nat_ips.add(t.group(1))

    def _token(self, token: str) -> re.Pattern:
        p = self._token_re.get(token)
        if p is None:
            p = re.compile(rf"(?<![\w.-]){re.escape(token)}(?![\w.-])")
            self._token_re[token] = p
        return p

    def line(self, line: str, m: re.Match) -> str:
        relay, tag, rest = m.group(2), m.group(3), m.group(4)
        out = rest
        for token in sorted({relay, tag}, key=len, reverse=True):
            out = self._token(token).sub(self.host(token), out)
        out = IFACE.sub(lambda x: f"{x.group(1)}:{self.iface(x.group(2))}", out)
        out = PPPOE.sub(lambda x: f"<pppoe-{self.pppoe(x.group(1))}>", out)
        out = MAC.sub(lambda x: self.mac(x.group(1)), out)
        out = IPV4.sub(lambda x: self.ip(x.group(1)), out)
        out = IPV6.sub(lambda x: self.ip6(x.group(1)), out)
        (rs, re_), (ts_, te) = m.span(2), m.span(3)
        head = line[:rs] + self.host(relay) + line[re_:ts_] + self.host(tag) + line[te : m.start(4)]
        return head + out


def body_of(rest: str) -> str:
    r = REPEAT.match(rest)
    return r.group(2) if r else rest


def collect_inputs(args: list[Path]) -> list[tuple[Path, str]]:
    """(path, relative output name) in deterministic order."""
    found: list[tuple[Path, str]] = []
    for a in args:
        if a.is_dir():
            for p in sorted(a.rglob("*")):
                if p.is_file() and (p.name.endswith(".log") or p.name.endswith(".log.gz")):
                    found.append((p, p.relative_to(a).as_posix()))
        else:
            found.append((a, a.name))
    names = [r for _, r in found]
    dups = {n for n in names if names.count(n) > 1}
    if dups:
        raise SystemExit(f"duplicate relative names in inputs: {sorted(dups)[:5]}")
    return found


def read_lines(path: Path):
    opener = gzip.open if path.name.endswith(".gz") else open
    with opener(path, "rb") as fh:
        for i, bline in enumerate(fh, start=1):
            yield i, bline.rstrip(b"\n").rstrip(b"\r")


def private_open(path: Path):
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    return os.fdopen(fd, "w", encoding="utf-8", newline="\n")


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--key", required=True, type=Path, help="secret key file (created if missing)")
    ap.add_argument("--overrides", type=Path, help="JSON with pinned real->fake mappings")
    ap.add_argument("--out", required=True, type=Path, help="output directory (outside the repo)")
    ap.add_argument("inputs", nargs="+", type=Path, help="log files or directories")
    a = ap.parse_args()

    if not a.key.exists():
        a.key.write_text(secrets.token_hex(32) + "\n")
        os.chmod(a.key, 0o600)
    key = bytes.fromhex(a.key.read_text().strip())
    overrides = json.loads(a.overrides.read_text()) if a.overrides else {}
    anon = Anonymizer(key, overrides)
    inputs = collect_inputs(a.inputs)
    a.out.mkdir(parents=True, exist_ok=True)
    os.chmod(a.out, 0o700)

    # Pass 1: find translated (NAT) addresses so they map into the NAT range.
    n_lines = 0
    for path, _ in inputs:
        for _, bline in read_lines(path):
            n_lines += 1
            m = HEADER.match(bline.decode("utf-8", errors="replace"))
            if m:
                anon.prescan(body_of(m.group(4)))
    print(f"pass 1: {len(inputs)} files, {n_lines} lines, {len(anon.nat_ips)} NAT addresses", file=sys.stderr)

    # Pass 2: write.
    counts = {"files": len(inputs), "lines": 0, "kept": 0, "needs_review": 0, "skipped": 0, "invalid_utf8": 0}
    with private_open(a.out / "skipped.txt") as skipped:
        for path, rel in inputs:
            out_f = review_f = None
            try:
                for i, bline in read_lines(path):
                    counts["lines"] += 1
                    try:
                        text = bline.decode("utf-8")
                    except UnicodeDecodeError:
                        counts["invalid_utf8"] += 1
                        counts["skipped"] += 1
                        skipped.write(f"{rel}:{i}: invalid UTF-8 (not copied)\n")
                        continue
                    m = HEADER.match(text)
                    if not m:
                        counts["skipped"] += 1
                        skipped.write(f"{rel}:{i}: no syslog header (not a log line)\n")
                        continue
                    anon_line = anon.line(text, m)
                    if BODY.match(body_of(m.group(4))):
                        if out_f is None:
                            out_f = private_open(a.out / "logs" / rel.removesuffix(".gz"))
                        out_f.write(anon_line + "\n")
                        counts["kept"] += 1
                    else:
                        if review_f is None:
                            review_f = private_open(a.out / "needs-review" / rel.removesuffix(".gz"))
                        review_f.write(anon_line + "\n")
                        counts["needs_review"] += 1
                    if counts["lines"] % 1_000_000 == 0:
                        print(f"  {counts['lines']:,} lines...", file=sys.stderr)
            finally:
                for f in (out_f, review_f):
                    if f:
                        f.close()

    mapping = {
        "WARNING": "contains REAL values - never commit",
        "pppoe": anon.name_map, "mac": anon.mac_map, "ip": anon.ip_map,
        "hosts": {**anon.host_over, **anon.host_map},
        "interfaces": {**anon.iface_over, **anon.iface_map},
    }
    with private_open(a.out / "mapping.json") as fh:
        fh.write(json.dumps(mapping, indent=2, sort_keys=True) + "\n")
    counts.update({"distinct_pppoe": len(anon.name_map), "distinct_ip": len(anon.ip_map),
                   "spilled_to_240": anon.next_spill - SPILL_BASE})
    with private_open(a.out / "summary.json") as fh:
        fh.write(json.dumps(counts, indent=2) + "\n")
    print(" ".join(f"{k}={v}" for k, v in counts.items()), f"-> {a.out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
