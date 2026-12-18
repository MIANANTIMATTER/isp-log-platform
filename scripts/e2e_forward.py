#!/usr/bin/env python3
"""End-to-end test of the forward path: sender -> rsyslog -> isp-forward -> Kafka (ADR 0020).

Runs in throwaway containers on an internal Docker network with no route out. It uses only the
Python standard library and talks to the Docker Engine API on its Unix socket.

Nothing here touches a production system or a live router. With --real-log, real lines stay in
memory-only container filesystems that are destroyed afterwards, and this script prints counts
only, never log content.
"""

import argparse
import base64
import http.client
import io
import json
import os
import re
import shutil
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time
import urllib.parse
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

ROCKY = "rockylinux@sha256:a406c7ac6e6e07e390e3168ba5ec5a76de7c35e9c8ba23331a78ed684f6c6097"
KAFKA = "apache/kafka@sha256:852a0d49fc4e656b022e7f23785411802c9a088c78a7c5e39f33969de9c227a7"
VECTOR = "timberio/vector@sha256:f6c23b5a7e16fb2838d33619ef7acf4bad2289a7cf22bc90efc2371f520c4ea2"
PACKAGES = [
    "rsyslog-8.2604.0-4.el9_9.1",
    "nftables-1.0.9-9.el9_8",
    "firewalld-1.3.4-20.el9_8",
    "iproute-6.17.0-3.el9",
    "procps-ng-3.3.17-15.el9",
    "checkpolicy-3.6-1.el9",
    "policycoreutils-3.6-9.el9",
    # Step 1.12a: the units are checked with systemd-analyze, and the SELinux module against the targeted policy.
    "systemd-252-79.el9_9.1.rocky.0.1",
    "selinux-policy-targeted-38.1.86-1.el9",
    "policycoreutils-python-utils-3.6-9.el9",   # semanage, for the port label and the file contexts
    # Step 1.12b: the RPMs are built and installed in this image.
    "rpm-build-4.16.1.3-43.el9_9",
    "systemd-rpm-macros-252-79.el9_9.1.rocky.0.1",
    # Step 1.12c: deploy.sh runs the playbook on the server with Rocky's own ansible-core (owner, 29 Nov 2026).
    "ansible-core-2.14.18-5.el9",
    "chrony-4.8-1.el9",
]
IMAGE = "isp-e2e-forward:1.12c1"
LABEL = "isp-e2e-forward"
RUN_LABEL = "isp-e2e-run"
# Containers are named and removed per run, so a run never touches what an earlier run left behind.
RUN = f"{os.getpid()}-{int(time.time())}"
NETWORK = "isp-e2e-forward"
SUBNET = "192.0.2.0/24"
GATEWAY = "192.0.2.1"
COLLECTOR_IP = "192.0.2.10"
SENDER_IP = "192.0.2.30"
ROUTER_IPS = [f"192.0.2.{100 + i}" for i in range(1, 6)]
UNKNOWN_IP = "192.0.2.250"
KAFKA_LOCAL = "127.0.0.1:59092"
# 59092 is inside the kernel's ephemeral port range (32768-60999). While Kafka is down, a client reconnecting from the
# collector's network namespace can be given 59092 as its own port and so connect to itself; the restarted Kafka then
# cannot bind its listener and exits 1 (CI on 68a396c, 17 Dec 2026). A reserved port is never given out, and every
# container that reaches Kafka shares the collector's namespace.
RESERVED_PORTS = KAFKA_LOCAL.rsplit(":", 1)[1]
VECTOR_BUFFER_BYTES = 300 * 1024 * 1024


class Failure(Exception):
    """A scenario could not run."""


class UnixConnection(http.client.HTTPConnection):
    def __init__(self, timeout):
        super().__init__("localhost", timeout=timeout)

    def connect(self):
        self.sock = socket.socket(socket.AF_UNIX)
        if self.timeout:
            self.sock.settimeout(self.timeout)
        self.sock.connect("/var/run/docker.sock")


def api(method, path, body=None, timeout=180, allow=()):
    connection = UnixConnection(timeout)
    try:
        data = None if body is None else json.dumps(body).encode()
        connection.request(method, "/v1.44" + path, data, {"Content-Type": "application/json"} if data else {})
        response = connection.getresponse()
        raw = response.read()
    finally:
        connection.close()
    if response.status >= 400 and response.status not in allow:
        raise Failure(f"{method} {path.split('?')[0]}: HTTP {response.status} {raw[:200].decode(errors='replace')}")
    return json.loads(raw) if raw[:1] in (b"{", b"[") else raw


def demux(reader, streams=(1, 2)):
    """The exec stream's frames (1 stdout, 2 stderr), kept only for `streams`. stdout and stderr are separate pipes, so
    their frames may interleave mid-line (CI on 378bb04, 4 Dec 2026: an error line landed inside a JSON report)."""
    out = bytearray()
    while True:
        head = reader.read(8)
        if len(head) < 8:
            return out.decode(errors="replace")
        frame = reader.read(struct.unpack(">I", head[4:])[0])
        if head[0] in streams:
            out += frame


# Images whose own log may be quoted in a failure: they never log a test record's content.
SERVICE_IMAGES = ("postgres", "apache/kafka")
# Kafka's lines that say why it stopped. A failed start is logged before the orderly shutdown that fills the last
# lines (CI on 68a396c, 17 Dec 2026: the last 15 lines were all shutdown).
KAFKA_ERROR = re.compile(r"\b(ERROR|FATAL)\b|(Exception|Error): ")


def service_log(container, tail):
    raw = api("GET", f"/containers/{container}/logs?stdout=1&stderr=1&tail={tail}", allow=(404,))
    return demux(io.BytesIO(raw)).splitlines() if isinstance(raw, bytes) else []


def why_stopped(container):
    """Which container stopped and why (CI on effba0f, 3 Dec 2026: a container stopped during a scenario's set-up
    and the error could not say which). The log tail is quoted only for PostgreSQL and Kafka, and Kafka's last error
    lines as well."""
    info = api("GET", f"/containers/{container}/json", allow=(404,))
    if not isinstance(info, dict) or "State" not in info:
        return f"container {container[:12]} is gone"
    state, image = info["State"], info["Config"]["Image"]
    text = (f"{info['Name'].lstrip('/')} ({image.split('@')[0]}) stopped: exit {state.get('ExitCode')}, "
            f"OOM-killed {state.get('OOMKilled')}, error {state.get('Error') or 'none'!r}, "
            f"at {state.get('FinishedAt')}")
    if image.startswith("apache/kafka"):
        errors = [line for line in service_log(container, 5000) if KAFKA_ERROR.search(line)]
        text += "; errors: " + (" | ".join(line[:300] for line in errors[-8:]) or "none")
    if image.startswith(SERVICE_IMAGES):
        text += "; log: " + " | ".join(line[:200] for line in service_log(container, 15)[-15:])
    return text


def execute(container, command, user="root", check=True, timeout=900, streams=(1, 2)):
    try:
        created = api("POST", f"/containers/{container}/exec", {
            "AttachStdout": True, "AttachStderr": True, "Cmd": command, "User": user,
        })
    except Failure as error:
        if "is not running" in str(error):
            raise Failure(f"{why_stopped(container)}; while running {command[0]}") from error
        raise
    connection = UnixConnection(timeout)
    try:
        connection.request("POST", f"/v1.44/exec/{created['Id']}/start", json.dumps({"Detach": False, "Tty": False}),
                           {"Content-Type": "application/json"})
        output = demux(connection.getresponse(), streams)
    finally:
        connection.close()
    code = api("GET", f"/exec/{created['Id']}/json")["ExitCode"]
    if check and code != 0:
        # The command is ours. Its output is left out on purpose, as it could quote a log line.
        raise Failure(f"command failed with exit {code}: {command[0]} {command[1] if len(command) > 1 else ''}")
    return code, output


def shell(container, script, **options):
    return execute(container, ["bash", "-c", script], **options)


def have_image(reference):
    connection_result = api("GET", "/images/" + urllib.parse.quote(reference, safe="") + "/json", allow=(404,))
    return isinstance(connection_result, dict) and "Id" in connection_result


def pull(reference):
    if have_image(reference):
        return
    name, digest = reference.split("@")
    connection = UnixConnection(900)
    try:
        query = urllib.parse.urlencode({"fromImage": name, "tag": digest})
        connection.request("POST", "/v1.44/images/create?" + query)
        response = connection.getresponse()
        for line in response:
            message = json.loads(line)
            if "error" in message:
                raise Failure("pull failed: " + message["error"])
    finally:
        connection.close()


def create(name, spec):
    labels = spec.setdefault("Labels", {})
    labels[LABEL] = "1"
    labels[RUN_LABEL] = RUN
    # Investigation only (2 Dec 2026): ISP_E2E_CPUS limits every test container, like a smaller CI runner.
    if os.environ.get("ISP_E2E_CPUS"):
        spec.setdefault("HostConfig", {})["NanoCpus"] = int(float(os.environ["ISP_E2E_CPUS"]) * 1e9)
    return api("POST", f"/containers/create?name={name}-{RUN}", spec)["Id"]


def start(container):
    api("POST", f"/containers/{container}/start", allow=(304,))


def kill(container):
    api("POST", f"/containers/{container}/kill", allow=(409,))


def clean_up():
    """Removes only the containers this run created. The shared test network is kept."""
    filters = urllib.parse.quote(json.dumps({"label": [f"{RUN_LABEL}={RUN}"]}))
    containers = api("GET", f"/containers/json?all=1&filters={filters}")
    # Containers that share another's network must go first.
    for item in sorted(containers, key=lambda c: "rsyslog" in c["Names"][0]):
        api("DELETE", f"/containers/{item['Id']}?force=1&v=1", allow=(404, 409))


def ensure_network():
    """Creates the internal test network once. It has no route out and is never removed here."""
    names = urllib.parse.quote(json.dumps({"name": [NETWORK]}))
    if not any(item["Name"] == NETWORK for item in api("GET", f"/networks?filters={names}")):
        api("POST", "/networks/create", {
            "Name": NETWORK, "Driver": "bridge", "Internal": True, "Labels": {LABEL: "1"},
            "IPAM": {"Config": [{"Subnet": SUBNET, "Gateway": GATEWAY}]},
        })


def ensure_image():
    if have_image(IMAGE):
        return
    pull(ROCKY)
    install = ("microdnf install -y --nodocs --setopt=install_weak_deps=0 " + " ".join(PACKAGES)
               + " >/tmp/install.log 2>&1 || { tail -5 /tmp/install.log; exit 1; }; microdnf clean all >/dev/null 2>&1")
    builder = api("POST", "/containers/create", {"Image": ROCKY, "Cmd": ["sh", "-c", install],
                                                 "Labels": {LABEL: "1"}})["Id"]
    try:
        start(builder)
        code = api("POST", f"/containers/{builder}/wait", timeout=900)["StatusCode"]
        if code:
            raise Failure(f"image build failed with exit {code}")
        repository, tag = IMAGE.split(":")
        api("POST", "/commit?" + urllib.parse.urlencode({"container": builder, "repo": repository, "tag": tag}), {})
    finally:
        api("DELETE", f"/containers/{builder}?force=1&v=1", allow=(404,))


def put_text(container, path, text):
    """Writes a file inside a container, safe for any content."""
    encoded = base64.b64encode(text.encode()).decode()
    shell(container, f"mkdir -p \"$(dirname {path})\"; printf %s {encoded} | base64 -d > {path}")


def run_tool(command):
    done = subprocess.run(command, capture_output=True, text=True, check=False)
    if done.returncode:
        raise Failure(f"{Path(command[0]).name} failed: {done.stderr.strip()[:300]}")
    return done.stdout


DEFAULT_TEST_QUEUE = {"queue.maxDiskSpace": "1000m", "queue.maxFileSize": "64m"}
SMALL_QUEUE = {"queue.size": "2000", "queue.highWatermark": "1500", "queue.lowWatermark": "500",
               "queue.lightDelayMark": "2000", "queue.fullDelayMark": "2000",
               # A batch must stay well below the queue size, or the whole queue is "in flight"
               # and rsyslog never starts its disk queue.
               "queue.dequeueBatchSize": "128", "batch.maxsize": "128", "queue.workerThreads": "1",
               "queue.maxDiskSpace": "2m", "queue.maxFileSize": "1m", "action.resumeInterval": "1"}

# The hard acceptance limits for the archive under overload (ADR 0020).
IMPACT_MAX_P99_MS = 500
IMPACT_MIN_RATE_RATIO = 0.95
# rsyslog starts delaying TCP inputs at 70% of the 100,000-message main queue.
MAIN_QUEUE_DELAY_MARK = 70_000

WATCH = r'''
import glob, json, os, sys, time
timeout = float(sys.argv[1])
MARK = b"ISP-E2E-PROBE "
off, rest, lat, timeline = {}, {}, [], []
lines = 0
expected = bulk = None
start = time.time()
while time.time() - start < timeout:
    if expected is None and os.path.exists("/var/log/isp-forward/watch.expected"):
        expected, bulk = map(int, open("/var/log/isp-forward/watch.expected").read().split())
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
            lines += count
            timeline.append((now, lines))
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
first = timeline[0][0] if timeline else 0
done = next((t for t, n in timeline if bulk is not None and n >= bulk), timeline[-1][0] if timeline else 0)
seconds = (done - first) / 1e9
print(json.dumps({"archive_lines": lines, "archive_seconds": round(seconds, 2),
                  "archive_lines_per_s": round((bulk or lines) / seconds) if seconds > 0 else 0,
                  "probes": len(lat), "lat_p50_ms": p(0.5), "lat_p99_ms": p(0.99),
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


class Workspace:
    """Generated configuration. It lives in the system temp directory, never in the repository."""

    def __init__(self, bin_dir, inventory):
        self.bin_dir = bin_dir.resolve()
        self.inventory = inventory.resolve()
        self.dir = Path(tempfile.mkdtemp(prefix="isp-e2e-"))
        os.chmod(self.dir, 0o755)
        self.cfg = self.dir / "cfg"
        (self.cfg / "rsyslog.d").mkdir(parents=True)
        shutil.copy(self.inventory, self.cfg / "devices.yaml")
        out = self.dir / "generated"
        run_tool([str(self.bin_dir / "isp-inventory"), "generate", "--inventory", str(self.inventory), "--out", str(out)])
        self.generated = out
        shutil.copy(out / "vector/isp-devices.csv", self.cfg / "isp-devices.csv")
        shutil.copy(out / "rsyslog/05-isp-allowed-senders.conf", self.cfg / "rsyslog.d/05-isp-allowed-senders.conf")
        run_tool(["protoc", "-I", str(ROOT / "proto"), "--include_imports",
                  f"--descriptor_set_out={self.cfg / 'ingest-envelope.desc'}", "canonical/v1/event.proto"])
        vector = (ROOT / "deploy/vector/vector.yaml").read_text()
        for before, after in (("max_size: 10737418240", f"max_size: {VECTOR_BUFFER_BYTES}"),
                              ("/etc/vector/isp-devices.csv", "/cfg/isp-devices.csv"),
                              ("/etc/vector/ingest-envelope.desc", "/cfg/ingest-envelope.desc"),
                              ("bootstrap_servers: 127.0.0.1:9092", f"bootstrap_servers: {KAFKA_LOCAL}"),
                              ("scrape_interval_secs: 10", "scrape_interval_secs: 1"),
                              ('"collector-01"', '"collector-e2e-01"')):
            if before not in vector:
                raise Failure(f"vector.yaml no longer contains {before}")
            vector = vector.replace(before, after, 1)
        (self.cfg / "vector.yaml").write_text(vector)
        shutil.copy(ROOT / "deploy/firewall/isp-forward-5514.nft", self.cfg / "isp-forward-5514.nft")
        shutil.copy(ROOT / "deploy/rsyslog/preflight-forward.sh", self.cfg / "preflight-forward.sh")
        shutil.copy(ROOT / "deploy/rsyslog/pre-restart-check.sh", self.cfg / "pre-restart-check.sh")
        shutil.copy(ROOT / "tests/e2e/fixtures/empty-message.log", self.cfg / "empty-message.log")
        (self.cfg / "watch.py").write_text(WATCH)
        (self.cfg / "probe.py").write_text(PROBE)
        platform = (ROOT / "configs/platform.example.yaml").read_text()
        (self.cfg / "platform.yaml").write_text(platform.replace("- 127.0.0.1:9092", f"- {KAFKA_LOCAL}", 1))
        for path in self.cfg.rglob("*"):
            os.chmod(path, 0o755 if path.is_dir() else 0o644)

    def write_rsyslog(self, reduction, queue=None, forward=True):
        text = (ROOT / "deploy/rsyslog/90-forward-isp-platform.conf").read_text()
        if forward:
            for name, value in {**DEFAULT_TEST_QUEUE, **(queue or {})}.items():
                text, count = re.subn(rf'{re.escape(name)}="[^"]*"', f'{name}="{value}"', text)
                if count == 0:
                    raise Failure(f"queue option {name} not found")
        else:
            # The baseline keeps the same statistics module and has no forward at all.
            found = re.search(r'module\(load="impstats".*?\)\n', text, flags=re.S)
            if found is None:
                raise Failure("impstats block not found")
            text = found.group(0)
        text = text.replace('interval="10"', 'interval="1"', 1)
        (self.cfg / "rsyslog.d/90-forward-isp-platform.conf").write_text(text)
        (self.cfg / "main.conf").write_text(f'''global(workDirectory="/var/lib/rsyslog" maxMessageSize="8k" processInternalMessages="on"
       internalmsg.ratelimit.interval="5" internalmsg.ratelimit.burst="200000")
module(load="imtcp")
module(load="imudp")
input(type="imtcp" port="514")
input(type="imudp" port="514")
$RepeatedMsgReduction {"on" if reduction else "off"}
if $syslogfacility-text == 'syslog' then {{
  action(type="omfile" file="/var/log/isp-forward/internal.log")
  stop
}}
$IncludeConfig /cfg/rsyslog.d/*.conf
$template IspArchive,"/archive/%$YEAR%/%$MONTH%/%$DAY%/%$HOUR%/%$MINUTE%.log"
template(name="IspArchiveRfc5424" type="string" string="%rawmsg:::drop-last-lf%\\n")
if $protocol-version == "1" then ?IspArchive;IspArchiveRfc5424
if $protocol-version != "1" then ?IspArchive;RSYSLOG_TraditionalFileFormat
''')
        for path in (self.cfg / "main.conf", self.cfg / "rsyslog.d/90-forward-isp-platform.conf"):
            os.chmod(path, 0o644)

    def close(self):
        shutil.rmtree(self.dir, ignore_errors=True)


class Stack:
    """rsyslog, the receiver and Kafka share one network namespace, as they share one server."""

    def __init__(self, workspace, reduction=False, queue=None, kafka_persistent=False, sample=None,
                 receiver="rust", forward=True, spool_size="1200m", extra_tmpfs=None):
        self.work = workspace
        self.nudged = 0
        self.last_delivered = 0
        clean_up()
        workspace.write_rsyslog(reduction, queue, forward)
        ensure_network()
        binds = [f"{workspace.cfg}:/cfg:ro", f"{workspace.bin_dir}:/isp:ro"]
        self.collector = create("isp-e2e-rsyslog", {
            "Image": IMAGE, "Cmd": ["sleep", "infinity"], "Hostname": "collector",
            "HostConfig": {
                "NetworkMode": NETWORK, "CapAdd": ["NET_ADMIN"], "Binds": binds, "Memory": 9 * 1024 ** 3 // 2,
                "Sysctls": {"net.ipv4.ip_local_reserved_ports": RESERVED_PORTS},
                "Tmpfs": {"/archive": "size=1500m", "/var/lib/rsyslog": f"size={spool_size}",
                          "/var/log/isp-forward": "size=128m", **(extra_tmpfs or {})},
            },
            "NetworkingConfig": {"EndpointsConfig": {NETWORK: {"IPAMConfig": {"IPv4Address": COLLECTOR_IP}}}},
        })
        start(self.collector)
        shell(self.collector, "mkdir -p /var/lib/rsyslog/isp-forward")
        kafka_host = {
            "NetworkMode": f"container:{self.collector}", "Memory": 3 * 1024 ** 3,
        }
        if kafka_persistent:
            kafka_host["Mounts"] = [{"Type": "volume", "Target": "/var/lib/kafka/data"}]
        else:
            kafka_host["Tmpfs"] = {"/var/lib/kafka/data": "uid=1000,gid=1000,mode=0750,size=1500m"}
        self.kafka = create("isp-e2e-kafka", {
            "Image": KAFKA, "HostConfig": kafka_host,
            "Env": [f"{k}={v}" for k, v in {
                "CLUSTER_ID": "MkU3OEVBNTcwNTJENDM2Qk", "KAFKA_NODE_ID": 1,
                "KAFKA_PROCESS_ROLES": "broker,controller",
                "KAFKA_CONTROLLER_QUORUM_VOTERS": "1@127.0.0.1:9093",
                "KAFKA_LISTENERS": "PLAINTEXT://127.0.0.1:59092,CONTROLLER://127.0.0.1:9093",
                "KAFKA_ADVERTISED_LISTENERS": f"PLAINTEXT://{KAFKA_LOCAL}",
                "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP": "PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT",
                "KAFKA_CONTROLLER_LISTENER_NAMES": "CONTROLLER",
                "KAFKA_INTER_BROKER_LISTENER_NAME": "PLAINTEXT",
                "KAFKA_LOG_DIRS": "/var/lib/kafka/data", "KAFKA_AUTO_CREATE_TOPICS_ENABLE": "false",
                "KAFKA_DEFAULT_REPLICATION_FACTOR": 1, "KAFKA_MIN_INSYNC_REPLICAS": 1,
                "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR": 1, "KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR": 1,
                "KAFKA_TRANSACTION_STATE_LOG_MIN_ISR": 1, "KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS": 0,
                "KAFKA_LOG_FLUSH_SCHEDULER_INTERVAL_MS": 200,
                "KAFKA_LOG_FLUSH_INTERVAL_MS": "9223372036854775807",
                "KAFKA_HEAP_OPTS": "-Xms256m -Xmx768m",
            }.items()],
        })
        start(self.kafka)
        self.wait_for_kafka()
        execute(self.collector, ["/isp/isp-kafka", "topics", "--config", "/cfg/platform.yaml", "--apply"])
        shell(self.collector, "nft -f /cfg/isp-forward-5514.nft")
        if receiver == "vector":
            self.receiver = create("isp-e2e-vector", {
                "Image": VECTOR, "Cmd": ["--config", "/cfg/vector.yaml"],
                "HostConfig": {"NetworkMode": f"container:{self.collector}", "Binds": [f"{workspace.cfg}:/cfg:ro"],
                               "Memory": 1024 ** 3, "Mounts": [{"Type": "volume", "Target": "/var/lib/vector"}]
                               if sample is None else [],
                               "Tmpfs": {} if sample is None else {"/var/lib/vector": "size=512m"}},
            })
        else:
            self.receiver = create("isp-e2e-receiver", {
                "Image": IMAGE,
                "Cmd": ["/isp/isp-forward", "--config", "/cfg/platform.yaml", "--inventory", "/cfg/devices.yaml"],
                "HostConfig": {"NetworkMode": f"container:{self.collector}", "Binds": binds, "Memory": 2 * 1024 ** 3},
            })
        self.vector = self.receiver
        start(self.receiver)
        self.wait_for_port(5514)
        self.start_rsyslog()
        sender_binds = [f"{workspace.bin_dir}:/isp:ro", f"{workspace.cfg}:/cfg:ro"]
        if sample is not None:
            sender_binds.append(f"{sample}:/sample/input.log:ro")
        self.sender = create("isp-e2e-sender", {
            "Image": IMAGE, "Cmd": ["sleep", "infinity"],
            "HostConfig": {"NetworkMode": NETWORK, "CapAdd": ["NET_ADMIN"], "Binds": sender_binds,
                           "Memory": 2 * 1024 ** 3, "Tmpfs": {"/work": "size=1500m"}},
            "NetworkingConfig": {"EndpointsConfig": {NETWORK: {"IPAMConfig": {"IPv4Address": SENDER_IP}}}},
        })
        start(self.sender)
        addresses = " ".join(ROUTER_IPS + [UNKNOWN_IP])
        shell(self.sender, f"for a in {addresses}; do ip addr add $a/32 dev eth0; done")

    def start_rsyslog(self):
        shell(self.collector, "rsyslogd -f /cfg/main.conf -i /run/rsyslogd.pid")
        self.wait_for_port(514)

    def stop_rsyslog(self):
        code, _ = shell(self.collector, "kill -TERM $(cat /run/rsyslogd.pid); for i in $(seq 1 720); do "
                                        "ps -C rsyslogd -o stat= | grep -qv '^Z' || { rm -f /run/rsyslogd.pid; exit 0; }; "
                                        "sleep 0.25; done; exit 1",
                        check=False)
        if code != 0:
            raise Failure("rsyslog did not stop within 180 seconds")

    def pause_receiver(self):
        api("POST", f"/containers/{self.receiver}/pause")

    def resume_receiver(self):
        api("POST", f"/containers/{self.receiver}/unpause")

    def reset_connections(self, seconds=2):
        """Resets every packet to the receiver, so live connections die mid-stream."""
        shell(self.collector, "nft add table inet isp_reset; "
                              "nft add chain inet isp_reset output '{ type filter hook output priority -10; }'; "
                              "nft add rule inet isp_reset output tcp dport 5514 reject with tcp reset; "
                              f"sleep {seconds}; nft delete table inet isp_reset")

    def wait_for_kafka(self, seconds=120):
        deadline = time.time() + seconds
        while time.time() < deadline:
            code, _ = execute(self.kafka, ["/opt/kafka/bin/kafka-broker-api-versions.sh", "--bootstrap-server", KAFKA_LOCAL],
                              check=False)
            if code == 0:
                return
            time.sleep(1)
        raise Failure("Kafka did not start")

    def wait_for_port(self, port, seconds=90):
        deadline = time.time() + seconds
        while time.time() < deadline:
            code, _ = shell(self.collector, f"exec 3<>/dev/tcp/127.0.0.1/{port}", check=False)
            if code == 0:
                return
            time.sleep(0.25)
        raise Failure(f"port {port} did not open")

    def synth(self, lines, **options):
        arguments = ["/isp/isp-replay", "synth", "--out", "/work/synth", "--lines", str(lines)]
        for key, value in options.items():
            arguments += ["--" + key.replace("_", "-"), str(value)]
        shell(self.sender, "rm -rf /work/synth")
        return json.loads(execute(self.sender, arguments)[1])

    def pre_restart_check(self, timeout=60):
        """Exit code of the pre-restart check script. Zero means it is safe to restart rsyslog."""
        return shell(self.collector, f"bash /cfg/pre-restart-check.sh --timeout {timeout} --stats-max-age 5",
                     check=False, timeout=timeout + 30)[0]

    def send(self, inputs=("/work/synth",), rate="max", inventory="/cfg/devices.yaml", transport="tcp",
             source=UNKNOWN_IP):
        """With an inventory each router's lines come from its own address and the rest from `source`; with
        `inventory=None` every line comes from `source` (one device's whole file, Part B3)."""
        arguments = ["/isp/isp-replay", "send", "--target", f"{COLLECTOR_IP}:514", "--rate", rate,
                     "--transport", transport, "--default-source", source]
        if inventory:
            arguments += ["--inventory", inventory]
        for item in inputs:
            arguments += ["--input", item]
        return json.loads(execute(self.sender, arguments)[1])

    def archive_lines(self):
        return int(shell(self.collector, "find /archive -name '*.log' -exec cat {} + 2>/dev/null | wc -l")[1].strip())

    def wait_for_archive(self, expected, timeout=120):
        deadline = time.time() + timeout
        while time.time() < deadline and self.archive_lines() < expected:
            time.sleep(0.25)
        return self.archive_lines()

    def stats(self):
        """Latest impstats values: forward queues, the main queue and unknown senders."""
        _, text = shell(self.collector, "tail -n 800 /var/log/isp-forward/rsyslog-stats.log 2>/dev/null", check=False)
        queues, unknown, main = {}, {}, {}
        for line in text.splitlines():
            start_at = line.find("{")
            if start_at < 0:
                continue
            try:
                item = json.loads(line[start_at:])
            except ValueError:
                continue
            name = item.get("name", "")
            if item.get("origin") == "core.queue":
                if name.startswith("isp_forward"):
                    queues[name] = item
                elif name == "main Q":
                    main = item
            if name == "isp_unknown_senders" and "values" in item:
                unknown = item["values"]
            elif item.get("origin") == "dynstats.bucket" and name == "isp_unknown_senders":
                unknown = {k: v for k, v in item.items() if re.match(r"^[0-9a-f.:]+$", k)}
        return queues, unknown, main

    def queue_totals(self):
        queues, _, _ = self.stats()
        return {"size": sum(q.get("size", 0) for q in queues.values()),
                "discarded_full": sum(q.get("discarded.full", 0) for q in queues.values()),
                "discarded_nf": sum(q.get("discarded.nf", 0) for q in queues.values())}

    def audit(self, compare=True, missing_out=None):
        arguments = ["/isp/isp-kafka", "audit", "--config", "/cfg/platform.yaml", "--inventory", "/cfg/devices.yaml"]
        if compare:
            arguments += ["--input", "/archive", "--rsyslog-stats", "/var/log/isp-forward/rsyslog-stats.log"]
        if missing_out:
            arguments += ["--missing-out", missing_out]
        return json.loads(execute(self.collector, arguments)[1])

    def nudge(self):
        """rsyslog's disk queue can hold its last lines until another line arrives, so send some."""
        self.nudged += len(ROUTER_IPS)
        lines = "".join(f"Nov 19 00:59:59 EXAMPLE-RELAY EXAMPLE-R{i}: drain marker {self.nudged} {i}\n"
                        for i in range(1, len(ROUTER_IPS) + 1))
        put_text(self.sender, "/work/nudge/nudge.log", lines)
        self.send(inputs=("/work/nudge",))

    def settle(self, quiet_seconds=6, timeout=480, stuck_limit=150):
        """Waits until the forward has nothing left to do, then reconciles."""
        deadline = time.time() + timeout
        last, stable_since, last_nudge = None, time.time(), time.time()
        while time.time() < deadline:
            queued = self.queue_totals()["size"]
            state = (self.archive_lines(), queued, self.delivered())
            if state != last and state[1:] != (last or (0, None, None))[1:]:
                stable_since = time.time()
            last = state
            quiet = time.time() - stable_since
            if queued == 0 and quiet >= quiet_seconds:
                break
            if queued > 0 and quiet >= stuck_limit:
                break
            # rsyslog's disk queue can hold its last lines until another line arrives.
            if queued > 0 and quiet >= quiet_seconds and time.time() - last_nudge >= 15:
                self.nudge()
                last_nudge = time.time()
            time.sleep(0.5)
        time.sleep(2.2)
        return self.audit()

    def delivered(self):
        """Records the receiver has confirmed as written to Kafka. Keeps the last value if it is down."""
        text = self.metrics()
        if not text:
            return self.last_delivered
        total = 0.0
        for line in text.splitlines():
            if line.startswith("isp_forward_kafka_acknowledged_total ") or (
                    line.startswith("vector_component_sent_events_total{") and 'component_id="kafka_raw"' in line):
                total += float(line.split()[-2 if line.startswith("vector") else -1])
        self.last_delivered = int(total)
        return self.last_delivered

    def metrics(self):
        code, text = shell(self.collector, "timeout 3 bash -c \"exec 3<>/dev/tcp/127.0.0.1/9598; "
                                           "printf 'GET /metrics HTTP/1.0\\r\\n\\r\\n' >&3; cat <&3\"", check=False)
        return text if code == 0 else ""

    def measured_send(self, rate):
        """Sends the synthetic lines with timed probe lines, and measures the archive directly."""
        box = {}

        def watch():
            box["watch"] = json.loads(execute(self.collector, ["python3", "/cfg/watch.py", "420"])[1])

        def probe():
            box["probes"] = int(execute(self.sender, ["python3", "/cfg/probe.py", ROUTER_IPS[1], COLLECTOR_IP])[1])

        shell(self.sender, "rm -f /work/probe.stop")
        watcher, prober = threading.Thread(target=watch), threading.Thread(target=probe)
        watcher.start()
        prober.start()
        time.sleep(0.5)
        try:
            sent = self.send(rate=rate)
        finally:
            time.sleep(0.5)
            shell(self.sender, "touch /work/probe.stop")
            prober.join()
        total = sent["lines"] + box["probes"]
        shell(self.collector, f"echo '{total} {sent['lines']}' > /var/log/isp-forward/w.tmp; "
                              "mv /var/log/isp-forward/w.tmp /var/log/isp-forward/watch.expected")
        watcher.join()
        time.sleep(1.5)
        _, _, main = self.stats()
        forward = self.queue_totals()
        return {"expected": total, "send_seconds": round(sent["seconds"], 2),
                "send_mb_per_min": round(sent["megabytes_per_minute"]), **box["watch"],
                "archive_complete": box["watch"]["archive_lines"] == total,
                "main_queue_peak": main.get("maxqsize", 0),
                "main_queue_discarded": main.get("discarded.full", 0) + main.get("discarded.nf", 0),
                "forward_discarded": forward["discarded_full"] + forward["discarded_nf"]}


def result(name, passed, **values):
    return {"scenario": name, "passed": bool(passed), **values}


def accounted(stack, sent, report):
    return {"sent": sent, "archive": stack.archive_lines(), "kafka_records": report["records"],
            "unique_lines": report["unique_lines"], "retry_copies": report["retry_copies"],
            "missing": report["missing_lines"], "extra": report["extra_lines"],
            "rsyslog_discarded": report["rsyslog_discarded"], "rsyslog_queued": report["rsyslog_queued"],
            "unexplained": report["unexplained_lines"]}


def lossless(stack, sent, report):
    """Every line sent is archived, and exactly one copy per line reached Kafka's unique set."""
    return (stack.archive_lines() == sent + stack.nudged and report["reconciled"] and report["missing_lines"] == 0
            and report["extra_lines"] == 0 and report["invalid_envelope"] == 0)


# Step 1.12a1: every unit loads in systemd 252 with no warning, and stays hardened.
MAX_EXPOSURE = 2.0


def check_units(checker):
    """systemd-analyze verify and security --offline, in the Rocky 9 image. The binaries are stand-ins, because
    verify checks that each ExecStart path is executable."""
    shell(checker, "mkdir -p /opt/isp-log-platform/bin && for b in isp-forward isp-ingest-worker isp-segment-writer "
                   "isp-monitor isp-search; do printf '#!/bin/sh\\n' > /opt/isp-log-platform/bin/$b; "
                   "chmod 755 /opt/isp-log-platform/bin/$b; "
                   "done; cp /cfg/systemd/*.service /etc/systemd/system/ && cd /etc/systemd/system && "
                   "cp isp-segment-writer@.service isp-segment-writer@0.service")
    units = sorted(p.name.replace("@.service", "@0.service") for p in (ROOT / "deploy/systemd").glob("*.service"))
    code, text = shell(checker, f"cd /etc/systemd/system && systemd-analyze verify {' '.join(units)} 2>&1", check=False)
    exposure = {}
    for unit in units:
        _, out = shell(checker, f"systemd-analyze security --offline=yes /etc/systemd/system/{unit} 2>&1", check=False)
        found = re.search(r"Overall exposure level for \S+: ([0-9.]+)", out)
        exposure[unit] = float(found.group(1)) if found else None
    hardened = all(score is not None and score <= MAX_EXPOSURE for score in exposure.values())
    return {"systemd_units_verify": code == 0 and not text.strip(), "systemd_units_hardened": hardened}, exposure


def check_selinux(checker):
    """Step 1.12a2: both modules install into Rocky 9's targeted policy store (which validates every type and
    context against the full policy), the port and the file contexts appear, and remove.sh takes them away.
    The test container has no SELinux kernel, so install.sh must refuse to run without --offline."""
    refused = shell(checker, "bash /cfg/selinux/install.sh", check=False)[0] == 3
    installed = shell(checker, "bash /cfg/selinux/install.sh --offline", check=False)[0] == 0
    _, listed = shell(checker, "semodule -l; semanage port -l; semanage fcontext -l", check=False)
    present = all(item in listed for item in ("isp_forward", "isp_platform", "isp_data_t", "isp_secret_t")) \
        and re.search(r"isp_forward_port_t\s+tcp\s+5514", listed) is not None
    removed = shell(checker, "bash /cfg/selinux/remove.sh --offline", check=False)[0] == 0
    _, after = shell(checker, "semodule -l; semanage port -l", check=False)
    gone = "isp_platform" not in after and "isp_forward" not in after
    return {"selinux_refuses_when_disabled": refused, "selinux_modules_install": installed and present,
            "selinux_modules_remove": removed and gone}


def check_internal_ports(checker):
    """Step 1.12a2: the internal-port check passes on a clean host, and finds an opened port and a listener that
    is not on loopback. firewall-cmd is the offline shim; ss is replaced to show an exposed listener."""
    check = "export PATH=/tmp/shim:$PATH; bash /cfg/check-internal-ports.sh"
    clean = shell(checker, check, check=False)[0] == 0
    shell(checker, "firewall-offline-cmd --zone=public --add-port=9092/tcp >/dev/null")
    opened = shell(checker, check, check=False)
    shell(checker, "firewall-offline-cmd --zone=public --remove-port=9092/tcp >/dev/null")
    fake_ss = ("mkdir -p /tmp/ss-shim && printf '%s\\n' '#!/bin/bash' "
               "'[ \"$1\" = -Hltn ] && echo \"LISTEN 0 128 0.0.0.0:9599 0.0.0.0:*\"; exit 0' > /tmp/ss-shim/ss "
               "&& chmod +x /tmp/ss-shim/ss")
    shell(checker, fake_ss)
    exposed = shell(checker, "export PATH=/tmp/ss-shim:/tmp/shim:$PATH; bash /cfg/check-internal-ports.sh",
                    check=False)
    return {"internal_ports_clean": clean,
            "internal_ports_finds_opened_port": opened[0] == 1 and "9092" in opened[1],
            "internal_ports_finds_exposed_listener": exposed[0] == 1 and "0.0.0.0" in exposed[1]}


def scenario_config(workspace):
    """Every generated and deployable config is accepted by the pinned tools."""
    workspace.write_rsyslog(reduction=True)
    enforce_dir = workspace.dir / "enforce"
    real_inventory = workspace.dir / "enforce-devices.yaml"
    text = workspace.inventory.read_text()
    for address in ROUTER_IPS:
        text = text.replace(f"[{address}]", f"[10.200.0.{address.rsplit('.', 1)[1]}]")
    real_inventory.write_text(text)
    run_tool([str(workspace.bin_dir / "isp-inventory"), "generate", "--inventory", str(real_inventory),
              "--out", str(enforce_dir), "--enforce", "--owner-approval", "e2e-test-only"])
    (workspace.cfg / "enforce").mkdir()
    shutil.copy(enforce_dir / "rsyslog/05-isp-allowed-senders.conf", workspace.cfg / "enforce/05.conf")
    shutil.copytree(workspace.generated / "firewalld", workspace.cfg / "firewalld")
    shutil.copy(ROOT / "deploy/selinux/isp_forward.te", workspace.cfg / "isp_forward.te")
    shutil.copy(ROOT / "deploy/rsyslog/90-forward-isp-platform.conf", workspace.cfg / "production-forward.conf")
    shutil.copytree(ROOT / "deploy/systemd", workspace.cfg / "systemd")
    shutil.copytree(ROOT / "deploy/selinux", workspace.cfg / "selinux")
    shutil.copy(ROOT / "deploy/firewall/check-internal-ports.sh", workspace.cfg / "check-internal-ports.sh")
    for path in workspace.cfg.rglob("*"):
        os.chmod(path, 0o755 if path.is_dir() else 0o644)
    checker = create("isp-e2e-config", {
        "Image": IMAGE, "Cmd": ["sleep", "infinity"],
        "HostConfig": {"NetworkMode": "none", "CapAdd": ["NET_ADMIN"], "Binds": [f"{workspace.cfg}:/cfg:ro"]},
    })
    checks = {}
    try:
        start(checker)
        shell(checker, "mkdir -p /var/lib/rsyslog/isp-forward /var/log/isp-forward /archive")
        checks["rsyslog_forward_and_monitor_allowlist"] = shell(checker, "rsyslogd -N1 -f /cfg/main.conf", check=False)[0] == 0
        shell(checker, "mkdir -p /tmp/prod.d; cp /cfg/rsyslog.d/05-isp-allowed-senders.conf /tmp/prod.d/; "
                       "cp /cfg/production-forward.conf /tmp/prod.d/90-forward-isp-platform.conf; "
                       "sed 's#/cfg/rsyslog.d/\\*.conf#/tmp/prod.d/*.conf#' /cfg/main.conf > /tmp/prod.conf")
        checks["rsyslog_unmodified_forward_file"] = shell(checker, "rsyslogd -N1 -f /tmp/prod.conf", check=False)[0] == 0
        shell(checker, "sed 's#/cfg/rsyslog.d/\\*.conf#/tmp/enforce.d/*.conf#' /cfg/main.conf > /tmp/enforce.conf; "
                       "mkdir -p /tmp/enforce.d; cp /cfg/enforce/05.conf /cfg/rsyslog.d/90-forward-isp-platform.conf /tmp/enforce.d/")
        checks["rsyslog_enforce_allowlist"] = shell(checker, "rsyslogd -N1 -f /tmp/enforce.conf", check=False)[0] == 0
        checks["nftables_rule"] = shell(checker, "nft -c -f /cfg/isp-forward-5514.nft", check=False)[0] == 0
        checks["preflight_script_syntax"] = shell(checker, "bash -n /cfg/preflight-forward.sh", check=False)[0] == 0
        unit_checks, exposure = check_units(checker)
        checks.update(unit_checks)
        checks.update(check_selinux(checker))
        checks["selinux_module"] = shell(
            checker, "cd /tmp && checkmodule -M -m -o isp_forward.mod /cfg/isp_forward.te && semodule_package -o isp_forward.pp -m isp_forward.mod",
            check=False)[0] == 0
        shim = r'''mkdir -p /tmp/shim; cat > /tmp/shim/firewall-cmd <<'EOF'
#!/bin/bash
args=()
for a in "$@"; do
  case "$a" in --permanent) ;; --reload) exit 0 ;; *) args+=("$a") ;; esac
done
exec firewall-offline-cmd "${args[@]}"
EOF
chmod +x /tmp/shim/firewall-cmd; cp -r /cfg/firewalld /tmp/fw; chmod +x /tmp/fw/*.sh'''
        shell(checker, shim)
        rules = "firewall-offline-cmd --zone=public --list-rich-rules | grep -c '^rule' || true"
        applied = shell(checker, f"export PATH=/tmp/shim:$PATH; bash /tmp/fw/l1-apply.sh public >/dev/null 2>&1 && firewall-offline-cmd --check-config >/dev/null 2>&1 && {rules}", check=False)
        checks["firewalld_apply_valid"] = applied[0] == 0 and applied[1].strip() == "4"
        rolled = shell(checker, f"export PATH=/tmp/shim:$PATH; bash /tmp/fw/l1-rollback.sh public >/dev/null 2>&1; firewall-offline-cmd --check-config >/dev/null 2>&1 && {rules}", check=False)
        checks["firewalld_rollback_clean"] = rolled[0] == 0 and rolled[1].strip() == "0"
        checks.update(check_internal_ports(checker))
    finally:
        api("DELETE", f"/containers/{checker}?force=1&v=1", allow=(404,))
    shutil.rmtree(workspace.cfg / "enforce")
    shutil.rmtree(workspace.cfg / "firewalld")
    os.unlink(workspace.cfg / "isp_forward.te")
    os.unlink(workspace.cfg / "production-forward.conf")
    shutil.rmtree(workspace.cfg / "systemd")
    shutil.rmtree(workspace.cfg / "selinux")
    os.unlink(workspace.cfg / "check-internal-ports.sh")
    return result("config", all(checks.values()), **checks, unit_exposure=exposure)


def scenario_exact(workspace, lines):
    stack = Stack(workspace)
    stack.synth(lines, repeat_percent=10)
    sent = stack.send()
    report = stack.settle()
    metrics = stack.metrics()
    routers_seen = sum(f'isp_forward_source_lines_total{{source_address="{ip}"' in metrics for ip in ROUTER_IPS)
    last_seen = sum(f'isp_forward_source_last_seen_seconds{{source_address="{ip}"' in metrics for ip in ROUTER_IPS)
    return result("exact counts", lossless(stack, sent["lines"], report) and report["retry_copies"] == 0
                  and report["records_without_id"] == 0 and routers_seen == last_seen == 5,
                  **accounted(stack, sent["lines"], report), per_source_counters=routers_seen, last_seen_gauges=last_seen)


def scenario_byte_identical(workspace):
    """An empty message: rsyslog's archive format adds a space that a normal template does not."""
    stack = Stack(workspace)
    sent = stack.send(inputs=("/cfg/empty-message.log",))
    report = stack.settle(quiet_seconds=3)
    return result("empty message stays byte-identical", lossless(stack, sent["lines"], report)
                  and report["unique_lines"] == sent["lines"], **accounted(stack, sent["lines"], report))


# Only 2 GB/min is a pass requirement on the test laptop. Higher rates are measured, never claimed:
# the real capacity must be measured on the pilot server.
RATE_RUNS = (("2gb-min", 2000, True), ("4gb-min", 4000, False), ("3x-peak", 12000, False))
RATE_LADDER_MB_PER_MIN = (2000, 2200, 2400, 2600, 2800, 3000, 3200, 3600, 4000)


def scenario_rates(workspace, lines):
    """2 and 4 GB/min must lose nothing. Above capacity, every missing line must be counted."""
    rows = []
    for rate, target, must_be_lossless in RATE_RUNS:
        stack = Stack(workspace)
        stack.synth(lines, repeat_percent=5)
        began = time.time()
        sent = stack.send(rate=rate)
        wait_until = time.time() + 240
        done_at = None
        while time.time() < wait_until:
            if stack.delivered() >= sent["lines"]:
                done_at = time.time()
                break
            if stack.queue_totals()["size"] == 0 and time.time() - began > sent["seconds"] + 12:
                break
            time.sleep(0.25)
        seconds = (done_at or time.time()) - began
        report = stack.settle()
        achieved = round(sent["megabytes_per_minute"])
        reached = achieved >= target * 0.95
        passed = report["reconciled"] and stack.archive_lines() == sent["lines"] + stack.nudged
        if must_be_lossless:
            passed = passed and reached and report["missing_lines"] == 0 and done_at is not None
        rows.append(result(f"rate {rate}", passed, **accounted(stack, sent["lines"], report),
                           target_mb_per_min=target, achieved_mb_per_min=achieved, target_reached=reached,
                           send_seconds=round(sent["seconds"], 1), end_to_end_seconds=round(seconds, 1),
                           end_to_end_mb_per_min=round(sent["bytes"] * 60 / max(seconds, 0.001) / 1_000_000)))
    return rows


def scenario_rate_ladder(workspace, lines):
    """Raises the rate until the first discard. The last clean step is this machine's figure."""
    rows, highest = [], 0
    for rate in RATE_LADDER_MB_PER_MIN:
        stack = Stack(workspace)
        stack.synth(lines, repeat_percent=5)
        sent = stack.send(rate=f"{rate}mb-min")
        report = stack.settle()
        achieved = round(sent["megabytes_per_minute"])
        clean = (report["reconciled"] and report["missing_lines"] == 0 and report["retry_copies"] == 0
                 and achieved >= rate * 0.97)
        print(f"[{time.strftime('%H:%M:%S')}] ladder {rate} MB/min: achieved {achieved}, "
              f"discarded {report['rsyslog_discarded']}, unexplained {report['unexplained_lines']}", file=sys.stderr, flush=True)
        rows.append(result(f"ladder {rate} MB/min", report["reconciled"], **accounted(stack, sent["lines"], report),
                           target_mb_per_min=rate, achieved_mb_per_min=achieved, zero_discards=clean,
                           send_seconds=round(sent["seconds"], 1)))
        if not clean:
            break
        highest = rate
    rows.append(result("highest rate with 0 discards", highest >= 2000, highest_mb_per_min=highest, lines_per_step=lines))
    return rows


def flush_repeats(stack):
    """A held repeat is only written when a different line follows from the same input."""
    lines = "".join(f"Nov 19 00:59:59 EXAMPLE-RELAY EXAMPLE-R{i}: flush marker {i}\n" for i in range(1, 6))
    put_text(stack.sender, "/work/flush/flush.log", lines)
    return stack.send(inputs=("/work/flush",))["lines"]


def scenario_repeat(workspace, lines):
    stack = Stack(workspace, reduction=True)
    stack.synth(lines, repeat_percent=25)
    sent = stack.send()
    markers = flush_repeats(stack)
    time.sleep(2)
    report = stack.settle()
    total = sent["lines"] + markers + stack.nudged
    return result(
        "repeat reduction on", report["reconciled"] and report["missing_lines"] == 0 and report["extra_lines"] == 0
        and report["expanded_events"] == total and report["repeat_lines"] > 0,
        sent=total, archive=stack.archive_lines(), unique_lines=report["unique_lines"],
        repeat_lines=report["repeat_lines"], repeat_events=report["repeat_events"],
        expanded=report["expanded_events"], missing=report["missing_lines"], extra=report["extra_lines"],
        unexplained=report["unexplained_lines"])


def background_send(stack, rate):
    holder = {}

    def run():
        try:
            holder["report"] = stack.send(rate=rate)
        except Failure as error:
            holder["error"] = str(error)

    thread = threading.Thread(target=run)
    thread.start()
    return thread, holder


def interruption_rate(lines):
    """A rate at which the run lasts about 20 seconds, so the failure lands mid-stream."""
    return f"{max(1, lines * 750 // 1_000_000)}mb-min"


def interrupted(workspace, lines, name, interrupt, **stack_options):
    stack = Stack(workspace, **stack_options)
    stack.synth(lines, repeat_percent=0)
    thread, holder = background_send(stack, interruption_rate(lines))
    time.sleep(6)
    interrupt(stack)
    thread.join()
    if "report" not in holder:
        raise Failure("sender failed")
    sent = holder["report"]["lines"]
    report = stack.settle(quiet_seconds=8)
    metrics = stack.metrics()
    suppressed = re.search(r"^isp_forward_retries_suppressed_total (\d+)", metrics, flags=re.M)
    recovered = re.search(r"^isp_forward_ids_recovered_total (\d+)", metrics, flags=re.M)
    return result(name, lossless(stack, sent, report),
                  **accounted(stack, sent, report),
                  retries_suppressed=int(suppressed.group(1)) if suppressed else None,
                  ids_recovered=int(recovered.group(1)) if recovered else None)


def counter(text, name):
    found = re.search(rf"^{name} (\d+)", text, flags=re.M)
    return int(found.group(1)) if found else 0


def scenario_crash_under_load(workspace, lines, crashes=4):
    """Repeated SIGKILL while batches are in flight: nothing lost, and no line written twice."""
    stack = Stack(workspace)
    stack.synth(lines, repeat_percent=0)
    thread, holder = background_send(stack, interruption_rate(lines))
    suppressed = 0
    for _ in range(crashes):
        time.sleep(3)
        suppressed += counter(stack.metrics(), "isp_forward_retries_suppressed_total")
        kill(stack.receiver)
        time.sleep(0.5)
        start(stack.receiver)
        stack.wait_for_port(5514)
    thread.join()
    if "report" not in holder:
        raise Failure("sender failed")
    sent = holder["report"]["lines"]
    report = stack.settle(quiet_seconds=8)
    suppressed += counter(stack.metrics(), "isp_forward_retries_suppressed_total")
    # This is overload plus crashes, so counted discards are allowed. Unexplained lines and copies are not.
    # A record the broker was still writing when the receiver died can reach Kafka twice. It carries
    # the same ingest id, so it is identified exactly, counted, and left out (ADR 0020).
    return result("receiver crash under load", report["reconciled"] and report["extra_lines"] == 0
                  and report["invalid_envelope"] == 0 and stack.archive_lines() == sent + stack.nudged,
                  **accounted(stack, sent, report), crashes=crashes, retries_suppressed=suppressed,
                  offered_mb_per_min=round(holder["report"]["megabytes_per_minute"]))


def crash_receiver(stack):
    kill(stack.receiver)
    time.sleep(3)
    start(stack.receiver)


def restart_receiver(stack):
    api("POST", f"/containers/{stack.receiver}/stop?t=10", allow=(304,), timeout=40)
    time.sleep(1)
    start(stack.receiver)


def crash_kafka(stack):
    kill(stack.kafka)
    time.sleep(5)
    start(stack.kafka)
    stack.wait_for_kafka()


def scenario_rsyslog_restart(workspace, lines):
    """The documented procedure: the pre-restart check passes, then rsyslog restarts under live UDP."""
    stack = Stack(workspace)
    stack.synth(lines, repeat_percent=0)
    holder = {}

    def run():
        holder["report"] = stack.send(rate=interruption_rate(lines), transport="udp")

    thread = threading.Thread(target=run)
    thread.start()
    time.sleep(5)
    check = stack.pre_restart_check()
    stack.stop_rsyslog()
    stack.start_rsyslog()
    thread.join()
    report = stack.settle(quiet_seconds=8)
    # UDP lines that arrive while rsyslog is down reach neither the archive nor Kafka.
    return result("rsyslog restart after the check", check == 0 and report["reconciled"] and report["missing_lines"] == 0
                  and report["extra_lines"] == 0 and report["retry_copies"] == 0,
                  pre_restart_check_passed=check == 0, udp_refused=holder["report"]["udp_refused"],
                  **accounted(stack, holder["report"]["lines"], report))


def scenario_rsyslog_restart_undrained(workspace, lines):
    """Known limitation: the check refuses, and if rsyslog restarts anyway the gap is found exactly."""
    stack = Stack(workspace)
    stack.synth(lines, repeat_percent=0)
    kill(stack.receiver)
    sent = stack.send()["lines"]
    stack.wait_for_archive(sent)
    time.sleep(2)
    check = stack.pre_restart_check(timeout=4)
    stack.stop_rsyslog()
    stack.start_rsyslog()
    start(stack.receiver)
    stack.settle(quiet_seconds=8)
    report = stack.audit(missing_out="/var/log/isp-forward/missing.jsonl")
    _, listed = shell(stack.collector, "cat /var/log/isp-forward/missing.jsonl")
    ranges = [json.loads(line) for line in listed.splitlines()]
    listed_lines = sum(item["lines"] for item in ranges)
    detected = report["missing_lines"] == listed_lines and (report["missing_lines"] == 0 or not report["reconciled"])
    return result("rsyslog restart without the check", check != 0 and detected and stack.archive_lines() == sent + stack.nudged,
                  pre_restart_check_refused=check != 0, loss_detected=report["missing_lines"] > 0,
                  missing_ranges=len(ranges), lines_in_ranges=listed_lines, **accounted(stack, sent, report))


def scenario_queue_full(workspace, lines):
    stack = Stack(workspace, queue=SMALL_QUEUE)
    stack.synth(lines, repeat_percent=0)
    stack.pause_receiver()
    sent = stack.send()
    archive = stack.wait_for_archive(sent["lines"])
    time.sleep(2)
    stack.resume_receiver()
    report = stack.settle(quiet_seconds=8)
    return result("buffer full", archive == sent["lines"] and report["reconciled"]
                  and (report["rsyslog_discarded"] or 0) > 0, **accounted(stack, sent["lines"], report))


def scenario_queue_filesystem(workspace, lines):
    """A queue limit above the filesystem size: pre-flight refuses it, and reconciliation detects it."""
    small = {**SMALL_QUEUE, "queue.maxDiskSpace": "50g", "queue.maxFileSize": "8m"}
    stack = Stack(workspace, queue=small, spool_size="16m")
    refused, _ = shell(stack.collector, "bash /cfg/preflight-forward.sh --spool /var/lib/rsyslog/isp-forward "
                                        "--limit-bytes 53687091200 --archive /archive", check=False)
    accepted, _ = shell(stack.collector, "bash /cfg/preflight-forward.sh --spool /var/lib/rsyslog/isp-forward "
                                         "--limit-bytes 8388608 --archive /archive", check=False)
    stack.synth(lines, repeat_percent=0)
    stack.pause_receiver()
    # Slow enough that the disk queue, not the memory queue, takes the overflow and fills the disk.
    sent = stack.send(rate=interruption_rate(lines))
    archive = stack.wait_for_archive(sent["lines"])
    spool_peak = shell(stack.collector, "df --output=pcent /var/lib/rsyslog | tail -1")[1].strip()
    time.sleep(2)
    stack.resume_receiver()
    report = stack.settle(quiet_seconds=8)
    errors = shell(stack.collector, "grep -ciE 'no space|write error|error.*queue|queue.*error' "
                                    "/var/log/isp-forward/internal.log || true", check=False)[1].strip()
    # This misconfiguration must be refused up front. If it is forced, it must never look healthy.
    detected = report["unexplained_lines"] != 0 or (report["rsyslog_discarded"] or 0) > 0
    return result("queue filesystem too small", refused != 0 and accepted == 0 and archive == sent["lines"] and detected,
                  preflight_refused=refused != 0, preflight_accepts_valid_limit=accepted == 0,
                  **accounted(stack, sent["lines"], report), rsyslog_error_lines=int(errors or 0), spool_used_at_peak=spool_peak)


def scenario_unknown(workspace, lines):
    stack = Stack(workspace)
    unknown = max(lines // 20, 10)
    made = stack.synth(lines, repeat_percent=0, unknown_lines=unknown)
    expected = made["per_router"].get("EXAMPLE-UNKNOWN", 0)
    sent = stack.send()
    report = stack.settle()
    time.sleep(1.5)
    _, counted, _ = stack.stats()
    return result(
        "unknown sender", lossless(stack, sent["lines"], report) and report["unknown_sender"] == expected
        and counted.get(UNKNOWN_IP, 0) == expected,
        **accounted(stack, sent["lines"], report), unknown_generated=expected, unknown_in_kafka=report["unknown_sender"],
        unknown_counted_by_rsyslog=counted.get(UNKNOWN_IP, 0))


POST_FRAMES = """
import http.client
body = open("/tmp/frames", "rb").read()
connection = http.client.HTTPConnection("127.0.0.1", 5514, timeout=20)
connection.request("POST", "/ingest", body)
print(connection.getresponse().status)
"""


def post_frames(stack, frames):
    put_text(stack.collector, "/tmp/frames", "".join(frame + "\n" for frame in frames))
    put_text(stack.collector, "/tmp/post.py", POST_FRAMES)
    code, out = execute(stack.collector, ["python3", "/tmp/post.py"], check=False)
    return out.strip() if code == 0 else "failed"


def scenario_forged(workspace):
    stack = Stack(workspace)
    good_time = "2026-11-19T00:00:00.000000+00:00"
    ids = [f"{i:032x}" for i in range(1, 9)]
    line = "Nov 19 00:00:00 EXAMPLE-RELAY EXAMPLE-R2: EXAMPLE-R2 forward: forged"
    malformed = ["not an envelope", f"v2 {ids[0]} {ROUTER_IPS[0]} {good_time} {line}",
                 f"v1 {ids[1]} not-an-ip {good_time} {line}", f"v1 {ids[2]} {ROUTER_IPS[0]} not-a-time {line}",
                 f"v1 short-id {ROUTER_IPS[0]} {good_time} {line}"]
    wrong_router = f"v1 {ids[3]} {ROUTER_IPS[0]} {good_time} {line}"
    identical_a = f"v1 {ids[4]} {ROUTER_IPS[1]} {good_time} {line}"
    identical_b = f"v1 {ids[5]} {ROUTER_IPS[1]} {good_time} {line}"
    connect_user = shell(stack.collector, "timeout 3 bash -c 'exec 3<>/dev/tcp/127.0.0.1/5514'", user="65534",
                         check=False)[0]
    remote = shell(stack.sender, f"timeout 3 bash -c 'exec 3<>/dev/tcp/{COLLECTOR_IP}/5514'", check=False)[0]
    first = post_frames(stack, [*malformed, wrong_router, identical_a, identical_b])
    # The same ids again are a transport retry. They must not create new records.
    retry = post_frames(stack, [wrong_router, identical_a, identical_b])
    time.sleep(1)
    report = stack.audit(compare=False)
    counters = shell(stack.collector, "nft list counter inet isp_forward denied_local")[1]
    denied = int((re.search(r"packets (\d+)", counters) or [0, 0])[1])
    passed = (connect_user != 0 and remote != 0 and denied > 0 and first == "200" and retry == "200"
              and report["invalid_envelope"] == len(malformed) and report["reported_name_mismatch"] == 1
              and report["unique_lines"] == 3 and report["records"] == len(malformed) + 3)
    return result(
        "forged envelope", passed, other_user_blocked=connect_user != 0, firewall_denied_packets=denied,
        remote_connection_blocked=remote != 0, malformed_frames=len(malformed),
        quarantined_as_invalid=report["invalid_envelope"], wrong_router_detected=report["reported_name_mismatch"],
        identical_lines_kept=report["unique_lines"] - 1, retried_ids_written_again=report["records"] - len(malformed) - 3)


IMPACT_CONDITIONS = ("forward healthy", "receiver stalled", "receiver down", "Kafka down", "queue full")


def impact_run(workspace, condition, lines, rate):
    options = {"forward": condition != "forward off"}
    if condition == "queue full":
        options["queue"] = SMALL_QUEUE
    stack = Stack(workspace, **options)
    stack.synth(lines, repeat_percent=0)
    if condition in ("receiver stalled", "queue full"):
        stack.pause_receiver()
    elif condition == "receiver down":
        kill(stack.receiver)
    elif condition == "Kafka down":
        kill(stack.kafka)
    row = stack.measured_send(rate)
    if condition in ("receiver stalled", "queue full"):
        stack.resume_receiver()
    return {"condition": condition, **row}


def scenario_archive_impact(workspace, lines, rate):
    """Hard acceptance: under every overload the archive loses nothing and does not slow down."""
    baseline = impact_run(workspace, "forward off", lines, rate)
    rows = [result("archive impact: forward off", baseline["archive_complete"]
                   and baseline["main_queue_discarded"] == 0, **baseline)]
    floor = baseline["archive_lines_per_s"] * IMPACT_MIN_RATE_RATIO
    for condition in IMPACT_CONDITIONS:
        row = impact_run(workspace, condition, lines, rate)
        checks = {
            "no_archive_loss": row["archive_complete"],
            "no_main_queue_discards": row["main_queue_discarded"] == 0,
            "input_never_delayed": row["main_queue_peak"] < MAIN_QUEUE_DELAY_MARK,
            "rate_kept": row["archive_lines_per_s"] >= floor,
            "latency_within_budget": row["lat_p99_ms"] is not None and row["lat_p99_ms"] <= IMPACT_MAX_P99_MS,
        }
        rows.append(result(f"archive impact: {condition}", all(checks.values()), **row, **checks))
    return rows


def scenario_real(workspace, sample, reduction):
    stack = Stack(workspace, reduction=reduction, sample=sample)
    sent = stack.send(inputs=("/sample/input.log",))
    if reduction:
        flush_repeats(stack)
        time.sleep(2)
    report = stack.settle(quiet_seconds=10, timeout=900)
    archive = stack.archive_lines()
    exact = report["reconciled"] and report["missing_lines"] == 0 and report["extra_lines"] == 0 and report["invalid_envelope"] == 0
    if not reduction:
        exact = exact and archive == sent["lines"] + stack.nudged
    return result(
        f"real sample, reduction {'on' if reduction else 'off'}", exact,
        sent=sent["lines"], archive=archive, kafka_records=report["records"], unique_lines=report["unique_lines"],
        retry_copies=report["retry_copies"], missing=report["missing_lines"], extra=report["extra_lines"],
        repeat_lines=report["repeat_lines"], repeat_events=report["repeat_events"],
        known=report["known_sender"], unknown=report["unknown_sender"], invalid=report["invalid_envelope"],
        rsyslog_discarded=report["rsyslog_discarded"], unexplained=report["unexplained_lines"],
        achieved_mb_per_min=round(sent["megabytes_per_minute"]))


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--bin-dir", type=Path, default=ROOT / "target/x86_64-unknown-linux-musl/release")
    parser.add_argument("--inventory", type=Path, default=ROOT / "tests/e2e/devices.yaml")
    parser.add_argument("--lines", type=int, default=200_000, help="lines per synthetic scenario")
    parser.add_argument("--rate-lines", type=int, help="lines per rate run [default: --lines]")
    parser.add_argument("--impact-lines", type=int, help="lines per archive-impact run [default: --lines]")
    parser.add_argument("--impact-rate", default="2gb-min", help="offered load for the archive-impact runs")
    parser.add_argument("--only", action="append", default=[], help="run only these scenarios")
    parser.add_argument("--report", type=Path, help="write the results as JSON")
    parser.add_argument("--real-log", type=Path, help="real sample, sent only into memory-only containers")
    parser.add_argument("--real-inventory", type=Path, help="inventory for the real sample (never in the repo)")
    args = parser.parse_args()

    if args.real_log and not args.real_inventory:
        parser.error("--real-log needs --real-inventory")
    for path in (args.real_log, args.real_inventory):
        if path and path.resolve().is_relative_to(ROOT):
            parser.error("real data must stay outside the repository")

    runners = {
        "config": lambda: scenario_config(workspace),
        "exact": lambda: scenario_exact(workspace, args.lines),
        "byte-identical": lambda: scenario_byte_identical(workspace),
        "repeat": lambda: scenario_repeat(workspace, args.lines),
        "receiver-crash": lambda: interrupted(workspace, args.lines, "receiver crash", crash_receiver),
        "crash-under-load": lambda: scenario_crash_under_load(workspace, args.rate_lines or args.lines),
        "connection-reset": lambda: interrupted(workspace, args.lines, "connection reset", lambda s: s.reset_connections()),
        "receiver-restart": lambda: interrupted(workspace, args.lines, "receiver planned restart", restart_receiver),
        "kafka-down": lambda: interrupted(workspace, args.lines, "Kafka down", crash_kafka, kafka_persistent=True),
        "rsyslog-restart": lambda: scenario_rsyslog_restart(workspace, args.lines),
        "rsyslog-restart-undrained": lambda: scenario_rsyslog_restart_undrained(workspace, args.lines),
        "buffer-full": lambda: scenario_queue_full(workspace, args.lines),
        "queue-filesystem": lambda: scenario_queue_filesystem(workspace, args.lines),
        "unknown": lambda: scenario_unknown(workspace, args.lines),
        "forged": lambda: scenario_forged(workspace),
        "archive-impact": lambda: scenario_archive_impact(workspace, args.impact_lines or args.lines, args.impact_rate),
        "rates": lambda: scenario_rates(workspace, args.rate_lines or args.lines),
        "rate-ladder": lambda: scenario_rate_ladder(workspace, args.rate_lines or args.lines),
    }
    # The ladder is a long measurement on a real machine, so it only runs when asked for.
    selected = args.only or [name for name in runners if name != "rate-ladder"]
    unknown_names = [name for name in selected if name not in runners]
    if unknown_names:
        parser.error(f"unknown scenarios {unknown_names}")
    results = []
    workspace = Workspace(args.bin_dir, args.inventory)
    try:
        ensure_image()
        pull(KAFKA)
        for name in selected:
            started = time.time()
            print(f"[{time.strftime('%H:%M:%S')}] running {name}", file=sys.stderr, flush=True)
            try:
                outcome = runners[name]()
            except Failure as error:
                outcome = result(name, False, error=str(error))
            for row in outcome if isinstance(outcome, list) else [outcome]:
                row["elapsed_seconds"] = round(time.time() - started)
                results.append(row)
                print(json.dumps(row), flush=True)
        if args.real_log:
            real = Workspace(args.bin_dir, args.real_inventory)
            try:
                for reduction in (False, True):
                    try:
                        row = scenario_real(real, args.real_log.resolve(), reduction)
                    except Failure as error:
                        row = result(f"real sample, reduction {'on' if reduction else 'off'}", False, error=str(error))
                    results.append(row)
                    print(json.dumps(row), flush=True)
            finally:
                clean_up()
                real.close()
    finally:
        clean_up()
        workspace.close()
    if args.report:
        args.report.write_text(json.dumps(results, indent=2) + "\n")
    failed = [row["scenario"] for row in results if not row["passed"]]
    print(f"{len(results) - len(failed)} of {len(results)} scenarios passed" + (f"; failed: {failed}" if failed else ""))
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
