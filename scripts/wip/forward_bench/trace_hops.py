#!/usr/bin/env python3
"""SCRATCH: follows one sustained synthetic run through every stage's counters. Fictional data only."""
import json
import re
import sys
import time
from pathlib import Path

R = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(R / "scripts"))
import e2e_forward as e  # noqa: E402

LINES = int(sys.argv[1]) if len(sys.argv) > 1 else 2_400_000
RATE = sys.argv[2] if len(sys.argv) > 2 else "2gb-min"
WAIT = int(sys.argv[3]) if len(sys.argv) > 3 else 150


def rsyslog_counters(s):
    _, text = e.shell(s.collector, "tail -n 600 /var/log/isp-forward/rsyslog-stats.log")
    latest = {}
    for line in text.splitlines():
        at = line.find("{")
        if at < 0:
            continue
        try:
            item = json.loads(line[at:])
        except ValueError:
            continue
        name = item.get("name", "")
        if "isp_forward" in name or name in ("main Q", "imtcp(514)"):
            latest[name] = {k: v for k, v in item.items() if k not in ("name", "origin")}
    return latest


def vector_counters(s):
    wanted = ("vector_component_received_events_total", "vector_component_sent_events_total",
              "vector_component_discarded_events_total", "vector_component_errors_total",
              "vector_buffer_events", "vector_buffer_byte_size", "vector_buffer_discarded_events_total")
    out = {}
    for line in s.metrics().splitlines():
        if not line.startswith(wanted):
            continue
        name = line.split("{", 1)[0]
        cid = re.search(r'component_id="([^"]+)"', line)
        err = re.search(r'error_type="([^"]+)"', line)
        if cid and cid.group(1) not in ("rsyslog_forward", "envelope", "kafka_raw"):
            continue
        key = f"{name.replace('vector_', '')}[{cid.group(1) if cid else '-'}{'/' + err.group(1) if err else ''}]"
        out[key] = out.get(key, 0) + float(line.rsplit(" ", 2)[1])
    return out


w = e.Workspace(R / "target/docker-musl/x86_64-unknown-linux-musl/release", R / "tests/e2e/devices.yaml")
try:
    s = e.Stack(w)
    s.synth(LINES, repeat_percent=5)
    sent = s.send(rate=RATE)
    print("sent", sent["lines"], "seconds", round(sent["seconds"], 1), "MB/min", round(sent["megabytes_per_minute"]))
    began = time.time()
    last = None
    while time.time() - began < WAIT:
        now = s.delivered()
        print(f"t+{time.time() - began:5.0f}s delivered={now} queue={s.queue_totals()}", flush=True)
        if now >= sent["lines"] or (last is not None and now == last and s.queue_totals()["size"] == 0):
            break
        last = now
        time.sleep(15)
    print("--- rsyslog")
    for name, values in rsyslog_counters(s).items():
        print(name, values)
    print("--- vector")
    for key, value in sorted(vector_counters(s).items()):
        print(key, int(value))
    print("--- disk")
    print(e.shell(s.collector, "df -h /var/lib/rsyslog /archive | tail -2; ls /var/lib/rsyslog/isp-forward | wc -l")[1])
    print("--- rsyslog errors (synthetic run)")
    _, text = e.shell(s.collector, "grep -ciE 'error|disk|space|discard' /var/log/isp-forward/internal.log; "
                                   "grep -iE 'error|space|discard' /var/log/isp-forward/internal.log | cut -c1-190 | sort | uniq -c | sort -rn | head -6",
                      check=False)
    print(text)
    print("--- vector log warnings")
    c = e.UnixConnection(30)
    c.request("GET", "/v1.44/containers/isp-e2e-vector/logs?stdout=1&stderr=1&tail=400")
    lines = [re.sub(r"^\S+\s+", "", l)[:170] for l in e.demux(c.getresponse()).splitlines() if " WARN " in l or " ERROR " in l]
    c.close()
    for line in sorted(set(lines))[:8]:
        print(line)
    before = s.delivered()
    e.shell(s.collector, "kill -TERM $(cat /run/rsyslogd.pid); for i in $(seq 1 80); do [ -e /proc/$(cat /run/rsyslogd.pid 2>/dev/null || echo 0) ] || break; sleep 0.5; done; sleep 1", check=False)
    e.shell(s.collector, "rsyslogd -f /cfg/main.conf -i /run/rsyslogd.pid")
    time.sleep(30)
    print(f"--- after rsyslog restart: delivered {before} -> {s.delivered()}")
    print("internal:", e.shell(s.collector, "cat /var/log/isp-forward/internal.log 2>/dev/null | sed -E 's/^[A-Z][a-z]+ +[0-9]+ [0-9:]+ [^ ]+ //' | cut -c1-170 | sed -E 's/[0-9]+/N/g' | sort | uniq -c | sort -rn | head -10", check=False)[1])
    report = s.audit()
    print("--- audit", {k: report[k] for k in ("records", "missing_lines", "extra_lines", "invalid_envelope", "missing_runs", "largest_missing_runs")})
finally:
    e.clean_up()
    w.close()
