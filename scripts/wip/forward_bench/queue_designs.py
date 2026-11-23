#!/usr/bin/env python3
"""SCRATCH: measures archive rate and latency with the forward on and off. Fictional data only.

Only rsyslog, a controllable receiver and a sender run here, so each result isolates rsyslog.
"""
import json
import os
import re
import sys
import threading
import time
from pathlib import Path

R = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(R / "scripts"))
import e2e_forward as e  # noqa: E402

WATCH = r'''
import glob, json, os, sys, time
timeout = float(sys.argv[1])
MARK = b"ISP-E2E-PROBE "
off, rest, lat = {}, {}, []
lines = 0
first = last = None
expected = None
gap = 0.0
start = time.time()
while time.time() - start < timeout:
    if expected is None and os.path.exists("/var/log/isp-forward/watch.expected"):
        expected = int(open("/var/log/isp-forward/watch.expected").read())
    if expected is not None and lines >= expected:
        break
    moved = False
    for path in glob.glob("/archive/*/*/*/*/*.log"):
        pos = off.get(path, 0)
        with open(path, "rb") as h:
            h.seek(pos)
            data = h.read(1 << 23)
        if not data:
            continue
        moved = True
        off[path] = pos + len(data)
        data = rest.get(path, b"") + data
        cut = data.rfind(b"\n") + 1
        rest[path] = data[cut:]
        part = data[:cut]
        count = part.count(b"\n")
        now = time.time_ns()
        if count:
            if last is not None:
                gap = max(gap, (now - last) / 1e6)
            first = first or now
            last = now
            lines += count
        i = part.find(MARK)
        while i >= 0:
            j = end = i + len(MARK)
            while end < len(part) and 48 <= part[end] <= 57:
                end += 1
            lat.append((now - int(part[j:end])) / 1e6)
            i = part.find(MARK, end)
    if not moved:
        time.sleep(0.005)
lat.sort()
def p(q):
    return round(lat[min(len(lat) - 1, int(q * len(lat)))], 1) if lat else None
seconds = (last - first) / 1e9 if first and last else 0
print(json.dumps({"archive_lines": lines, "archive_seconds": round(seconds, 2),
                  "archive_lines_per_s": round(lines / seconds) if seconds else 0,
                  "archive_max_gap_ms": round(gap, 1), "probes": len(lat), "lat_p50_ms": p(0.5), "lat_p99_ms": p(0.99),
                  "lat_max_ms": round(lat[-1], 1) if lat else None}))
'''

PROBE = r'''
import os, socket, sys, time
s = socket.socket()
s.bind((sys.argv[1], 0))
s.connect((sys.argv[2], 514))
n = 0
while not os.path.exists("/work/probe.stop"):
    line = f"<134>Nov 19 00:30:00 EXAMPLE-RELAY EXAMPLE-R2: EXAMPLE-R2 forward: ISP-E2E-PROBE {time.time_ns()} seq {n}\n"
    s.sendall(line.encode())
    n += 1
    time.sleep(0.05)
s.close()
print(n)
'''

SINK = r'''
import os, socket, threading, json, time
PAUSE = "/var/log/isp-forward/sink.pause"
total = [0, 0]
lock = threading.Lock()
def serve(conn):
    with lock:
        total[1] += 1
    buf = bytearray()
    while True:
        while os.path.exists(PAUSE):
            time.sleep(0.05)
        chunk = conn.recv(1 << 20)
        if not chunk:
            return
        buf += chunk
        pos, frames, size = 0, 0, len(buf)
        while True:
            sp = buf.find(b" ", pos, pos + 8)
            if sp < 0:
                break
            n = int(buf[pos:sp])
            if sp + 1 + n > size:
                break
            pos = sp + 1 + n
            frames += 1
        del buf[:pos]
        with lock:
            total[0] += frames
def report():
    while True:
        with lock:
            data = list(total)
        with open("/var/log/isp-forward/sink.tmp", "w") as f:
            json.dump(data, f)
        os.replace("/var/log/isp-forward/sink.tmp", "/var/log/isp-forward/sink.json")
        time.sleep(0.25)
threading.Thread(target=report, daemon=True).start()
s = socket.socket()
s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
s.bind(("127.0.0.1", 5514))
s.listen(16)
while True:
    c, _ = s.accept()
    threading.Thread(target=serve, args=(c,), daemon=True).start()
'''

TEMPLATE = 'template(name="IspForwardEnvelope" type="string" string="v1 %fromhost-ip% %timegenerated:::date-utc,date-rfc3339% %TIMESTAMP% %HOSTNAME% %syslogtag%%msg:::sp-if-no-1st-sp%%msg:::drop-last-lf%")\n'
OMFWD = 'name="isp_forward" type="omfwd" target="127.0.0.1" port="5514" protocol="tcp" TCP_Framing="octet-counted" template="IspForwardEnvelope" action.resumeRetryCount="-1" action.resumeInterval="1"'
NO_DELAY = 'queue.timeoutEnqueue="0" queue.lightDelayMark="{size}" queue.fullDelayMark="{size}"'


def disk(limit):
    return (f'queue.filename="isp_forward" queue.spoolDirectory="/var/lib/rsyslog/isp-forward" queue.maxDiskSpace="{limit}" '
            'queue.maxFileSize="64m" queue.saveOnShutdown="on" queue.checkpointInterval="10000"')


def action_da(limit="400m"):
    no_delay = NO_DELAY.format(size=500000)
    return TEMPLATE + (f'action({OMFWD} queue.type="LinkedList" queue.size="500000" queue.highWatermark="400000" '
                       f'queue.lowWatermark="200000" queue.dequeueBatchSize="2048" queue.workerThreads="1" {no_delay} {disk(limit)})\n')


def action_da_default_marks():
    return TEMPLATE + (f'action({OMFWD} queue.type="LinkedList" queue.size="500000" queue.highWatermark="400000" '
                       f'queue.lowWatermark="200000" queue.dequeueBatchSize="2048" queue.workerThreads="1" queue.timeoutEnqueue="0" {disk("400m")})\n')


def action_mem():
    no_delay = NO_DELAY.format(size=500000)
    return TEMPLATE + f'action({OMFWD} queue.type="LinkedList" queue.size="500000" queue.dequeueBatchSize="2048" queue.workerThreads="1" {no_delay})\n'


def two_stage(limit="400m"):
    gate = NO_DELAY.format(size=200000)
    inner = NO_DELAY.format(size=500000)
    return TEMPLATE + (f'ruleset(name="isp_forward_gate" queue.type="LinkedList" queue.size="200000" queue.dequeueBatchSize="2048" '
                       f'queue.workerThreads="1" {gate}) {{\n'
                       f'  action({OMFWD} queue.type="LinkedList" queue.size="500000" queue.highWatermark="400000" '
                       f'queue.lowWatermark="200000" queue.dequeueBatchSize="2048" queue.workerThreads="1" {inner} {disk(limit)})\n'
                       '}\ncall isp_forward_gate\n')


def sharded(count, limit="1200m", gate_workers=2):
    """A memory gate, then several independent disk queues, because one disk queue has one writer."""
    gate = NO_DELAY.format(size=300000)
    inner = NO_DELAY.format(size=200000)
    out = TEMPLATE + (f'ruleset(name="isp_forward_gate" queue.type="LinkedList" queue.size="300000" queue.dequeueBatchSize="2048" '
                      f'queue.workerThreads="{gate_workers}" {gate}) {{\n  set $.isp_shard = random({count});\n')
    for i in range(count):
        one = OMFWD.replace('name="isp_forward"', f'name="isp_forward_{i}"')
        files = disk(f"{int(limit[:-1]) // count}m").replace('queue.filename="isp_forward"', f'queue.filename="isp_forward_{i}"')
        out += (f'  if $.isp_shard == {i} then {{\n    action({one} queue.type="LinkedList" queue.size="200000" queue.highWatermark="120000" '
                f'queue.lowWatermark="60000" queue.dequeueBatchSize="2048" queue.workerThreads="1" {inner} {files})\n  }}\n')
    return out + '}\ncall isp_forward_gate\n'


VARIANTS = {
    "none": lambda: "",
    "action_da": action_da,
    "action_da_default_marks": action_da_default_marks,
    "action_da_tiny_fs": lambda: action_da("50g"),
    "action_mem": action_mem,
    "two_stage": two_stage,
    "two_stage_big": lambda: two_stage("2400m"),
    "shards2": lambda: sharded(2, "2400m"),
    "shards4": lambda: sharded(4, "2400m"),
    "shards6": lambda: sharded(6, "2400m"),
}

MAIN = '''global(workDirectory="/var/lib/rsyslog" maxMessageSize="8k" processInternalMessages="on"
       internalmsg.ratelimit.interval="5" internalmsg.ratelimit.burst="200000")
module(load="imtcp")
module(load="impstats" interval="1" severity="7" format="json" resetCounters="off" log.syslog="off"
       log.file="/var/log/isp-forward/rsyslog-stats.log")
input(type="imtcp" port="514")
$RepeatedMsgReduction off
if $syslogfacility-text == 'syslog' then {
  action(type="omfile" file="/var/log/isp-forward/internal.log")
  stop
}
$IncludeConfig /cfg/rsyslog.d/90-*.conf
$template IspArchive,"/archive/%$YEAR%/%$MONTH%/%$DAY%/%$HOUR%/%$MINUTE%.log"
*.* ?IspArchive;RSYSLOG_TraditionalFileFormat
'''


class Lite:
    def __init__(self, workspace, lines):
        self.w = workspace
        e.clean_up()
        for name, text in (("watch.py", WATCH), ("probe.py", PROBE), ("sink.py", SINK), ("main.conf", MAIN)):
            (workspace.cfg / name).write_text(text)
            os.chmod(workspace.cfg / name, 0o644)
        for old in (workspace.cfg / "rsyslog.d").glob("*"):
            old.unlink()
        e.ensure_network()
        self.collector = e.create("isp-e2e-rsyslog", {
            "Image": e.IMAGE, "Cmd": ["sleep", "infinity"], "Hostname": "collector",
            "HostConfig": {"NetworkMode": e.NETWORK, "CapAdd": ["NET_ADMIN"], "Binds": [f"{workspace.cfg}:/cfg:ro"],
                           "Memory": 4 * 1024 ** 3,
                           "Tmpfs": {"/archive": "size=1500m", "/var/lib/rsyslog": "size=" + os.environ.get("BENCH_SPOOL", "512m"), "/var/log/isp-forward": "size=64m"}},
            "NetworkingConfig": {"EndpointsConfig": {e.NETWORK: {"IPAMConfig": {"IPv4Address": e.COLLECTOR_IP}}}},
        })
        e.start(self.collector)
        self.sender = e.create("isp-e2e-sender", {
            "Image": e.IMAGE, "Cmd": ["sleep", "infinity"],
            "HostConfig": {"NetworkMode": e.NETWORK, "CapAdd": ["NET_ADMIN"],
                           "Binds": [f"{workspace.bin_dir}:/isp:ro", f"{workspace.cfg}:/cfg:ro"],
                           "Memory": 2 * 1024 ** 3, "Tmpfs": {"/work": "size=1200m"}},
            "NetworkingConfig": {"EndpointsConfig": {e.NETWORK: {"IPAMConfig": {"IPv4Address": e.SENDER_IP}}}},
        })
        e.start(self.sender)
        e.shell(self.sender, "for a in " + " ".join(e.ROUTER_IPS + [e.UNKNOWN_IP]) + "; do ip addr add $a/32 dev eth0; done")
        e.execute(self.sender, ["/isp/isp-replay", "synth", "--out", "/work/synth", "--lines", str(lines), "--repeat-percent", "0"])

    def stats(self):
        _, text = e.shell(self.collector, "tail -n 200 /var/log/isp-forward/rsyslog-stats.log")
        out = {}
        for line in text.splitlines():
            at = line.find("{")
            if at >= 0:
                try:
                    item = json.loads(line[at:])
                except ValueError:
                    continue
                out[item.get("name", "")] = item
        return out

    def sink_frames(self):
        code, text = e.shell(self.collector, "cat /var/log/isp-forward/sink.json 2>/dev/null", check=False)
        return json.loads(text)[0] if code == 0 and text.strip() else 0

    def forward_totals(self):
        s = self.stats()
        queues = [v for k, v in s.items() if "isp_forward" in k and ("queue" in k.lower() or k == "isp_forward_gate")]
        return {"size": sum(q.get("size", 0) for q in queues),
                "discarded": sum(q.get("discarded.full", 0) + q.get("discarded.nf", 0) for q in queues)}

    def run(self, variant, condition, rate):
        c = self.collector
        e.shell(c, "pkill -x rsyslogd; pkill -f '[/]cfg/sink.py'; for i in $(seq 1 300); do pgrep -x rsyslogd >/dev/null || break; sleep 0.1; done; "
                   "rm -f /run/rsyslogd.pid; rm -rf /archive/* /var/lib/rsyslog/* /var/log/isp-forward/*; mkdir -p /var/lib/rsyslog/isp-forward", check=False)
        e.shell(self.sender, "rm -f /work/probe.stop")
        conf = self.w.cfg / "rsyslog.d/90-forward.conf"
        conf.write_text(VARIANTS[variant]())
        os.chmod(conf, 0o644)
        if condition in ("healthy", "stalled") and variant != "none":
            if condition == "stalled":
                e.shell(c, "touch /var/log/isp-forward/sink.pause")
            e.shell(c, "nohup python3 /cfg/sink.py >/dev/null 2>&1 &")
            time.sleep(0.4)
        e.shell(c, "rsyslogd -f /cfg/main.conf -i /run/rsyslogd.pid")
        for _ in range(100):
            if e.shell(c, "exec 3<>/dev/tcp/127.0.0.1/514", check=False)[0] == 0:
                break
            time.sleep(0.1)
        box = {}
        watcher = threading.Thread(target=lambda: box.update(watch=json.loads(e.execute(c, ["python3", "/cfg/watch.py", "240"])[1])))
        probe = threading.Thread(target=lambda: box.update(probes=int(e.execute(self.sender, ["python3", "/cfg/probe.py", e.ROUTER_IPS[1], e.COLLECTOR_IP])[1])))
        peak = [0]
        stop_sampler = threading.Event()
        def sampler():
            while not stop_sampler.is_set():
                got = e.shell(c, "df --output=used -BM /var/lib/rsyslog | tail -1", check=False)[1].strip().rstrip("M")
                if got.isdigit():
                    peak[0] = max(peak[0], int(got))
                time.sleep(0.4)
        sampling = threading.Thread(target=sampler)
        sampling.start()
        watcher.start()
        probe.start()
        time.sleep(0.5)
        sent = json.loads(e.execute(self.sender, ["/isp/isp-replay", "send", "--target", f"{e.COLLECTOR_IP}:514", "--rate", rate,
                                                  "--inventory", "/cfg/devices.yaml", "--default-source", e.UNKNOWN_IP,
                                                  "--input", "/work/synth"])[1])
        time.sleep(0.5)
        e.shell(self.sender, "touch /work/probe.stop")
        probe.join()
        expected = sent["lines"] + box["probes"]
        e.shell(c, f"echo {expected} > /var/log/isp-forward/watch.tmp; mv /var/log/isp-forward/watch.tmp /var/log/isp-forward/watch.expected")
        watcher.join()
        time.sleep(1.2)
        stats = self.stats()
        main = stats.get("main Q", {})
        row = {"variant": variant, "condition": condition, "rate": rate, "expected": expected,
               "send_s": round(sent["seconds"], 1), "send_mb_min": round(sent["megabytes_per_minute"]), **box["watch"],
               "archive_complete": box["watch"]["archive_lines"] == expected,
               "main_q_max": main.get("maxqsize"), "main_q_discarded": main.get("discarded.full", 0) + main.get("discarded.nf", 0)}
        if variant != "none":
            if condition == "down":
                e.shell(c, "nohup python3 /cfg/sink.py >/dev/null 2>&1 &")
            elif condition == "stalled":
                e.shell(c, "rm -f /var/log/isp-forward/sink.pause")
            last, same = -1, 0
            for _ in range(240):
                time.sleep(1)
                now = self.sink_frames()
                same = same + 1 if now == last else 0
                last = now
                if same >= 6:
                    break
            time.sleep(1.2)
            f = self.forward_totals()
            row.update(fwd_received=last, fwd_discarded=f["discarded"], fwd_queued=f["size"],
                       fwd_unexplained=expected - last - f["discarded"] - f["size"])
            row["spool_mb"] = int(e.shell(c, "du -sm /var/lib/rsyslog | cut -f1")[1].strip() or 0)
        stop_sampler.set()
        sampling.join()
        row["spool_peak_mb"] = peak[0]
        row["spool_fs"] = os.environ.get("BENCH_SPOOL", "512m")
        row["internal_lines"] = int(e.shell(c, "cat /var/log/isp-forward/internal.log 2>/dev/null | wc -l", check=False)[1].strip() or 0)
        errors = e.shell(c, "grep -viE 'origin software' /var/log/isp-forward/internal.log 2>/dev/null | sed -E 's/^[^ ]+ [^ ]+ //' "
                            "| sed -E 's/[0-9]+/N/g' | cut -c1-150 | sort | uniq -c | sort -rn | head -3", check=False)[1].strip()
        if errors:
            row["rsyslog_errors"] = errors[:520]
        return row


def main():
    lines = int(sys.argv[1])
    rate = sys.argv[2]
    plan = [item.split(":") for item in sys.argv[3].split(",")]
    w = e.Workspace(R / "target/docker-musl/x86_64-unknown-linux-musl/release", R / "tests/e2e/devices.yaml")
    try:
        bench = Lite(w, lines)
        for variant, condition in plan:
            print(json.dumps(bench.run(variant, condition, rate)), flush=True)
    finally:
        e.clean_up()
        w.close()


if __name__ == "__main__":
    main()
