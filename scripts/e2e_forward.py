#!/usr/bin/env python3
"""End-to-end test of the forward path: sender -> rsyslog -> Vector -> Kafka (ADR 0020).

Runs in throwaway containers on an internal Docker network with no route out. It uses only the
Python standard library and talks to the Docker Engine API on its Unix socket.

Nothing here touches a production system or a live router. With --real-log, real lines stay in
memory-only container filesystems that are destroyed afterwards, and this script prints counts
only, never log content.
"""

import argparse
import http.client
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
    "iproute",
    "procps-ng",
    "checkpolicy",
    "policycoreutils",
]
IMAGE = "isp-e2e-forward:1.8"
LABEL = "isp-e2e-forward"
NETWORK = "isp-e2e-forward"
SUBNET = "192.0.2.0/24"
GATEWAY = "192.0.2.1"
COLLECTOR_IP = "192.0.2.10"
SENDER_IP = "192.0.2.30"
ROUTER_IPS = [f"192.0.2.{100 + i}" for i in range(1, 6)]
UNKNOWN_IP = "192.0.2.250"
KAFKA_LOCAL = "127.0.0.1:59092"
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


def demux(reader):
    out = bytearray()
    while True:
        head = reader.read(8)
        if len(head) < 8:
            return out.decode(errors="replace")
        out += reader.read(struct.unpack(">I", head[4:])[0])


def execute(container, command, user="root", check=True, timeout=900):
    created = api("POST", f"/containers/{container}/exec", {
        "AttachStdout": True, "AttachStderr": True, "Cmd": command, "User": user,
    })
    connection = UnixConnection(timeout)
    try:
        connection.request("POST", f"/v1.44/exec/{created['Id']}/start", json.dumps({"Detach": False, "Tty": False}),
                           {"Content-Type": "application/json"})
        output = demux(connection.getresponse())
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
    spec.setdefault("Labels", {})[LABEL] = "1"
    return api("POST", "/containers/create?name=" + name, spec)["Id"]


def start(container):
    api("POST", f"/containers/{container}/start", allow=(304,))


def kill(container):
    api("POST", f"/containers/{container}/kill", allow=(409,))


def clean_up():
    filters = urllib.parse.quote(json.dumps({"label": [LABEL]}))
    containers = api("GET", f"/containers/json?all=1&filters={filters}")
    # Containers that share another's network must go first.
    for item in sorted(containers, key=lambda c: "rsyslog" in c["Names"][0]):
        api("DELETE", f"/containers/{item['Id']}?force=1&v=1", allow=(404, 409))
    for network in api("GET", f"/networks?filters={filters}"):
        api("DELETE", f"/networks/{network['Id']}", allow=(404,))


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


def run_tool(command):
    done = subprocess.run(command, capture_output=True, text=True, check=False)
    if done.returncode:
        raise Failure(f"{Path(command[0]).name} failed: {done.stderr.strip()[:300]}")
    return done.stdout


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
        os.chmod(self.cfg / "devices.yaml", 0o644)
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
        platform = (ROOT / "configs/platform.example.yaml").read_text()
        (self.cfg / "platform.yaml").write_text(platform.replace("- 127.0.0.1:9092", f"- {KAFKA_LOCAL}", 1))
        for path in self.cfg.rglob("*"):
            os.chmod(path, 0o755 if path.is_dir() else 0o644)

    def write_rsyslog(self, reduction, queue=None):
        forward = (ROOT / "deploy/rsyslog/90-forward-isp-platform.conf").read_text()
        forward = forward.replace('interval="10"', 'interval="1"', 1)
        for name, value in (queue or {}).items():
            forward, count = re.subn(rf'{re.escape(name)}="[^"]*"', f'{name}="{value}"', forward, count=1)
            if count != 1:
                raise Failure(f"queue option {name} not found")
        (self.cfg / "rsyslog.d/90-forward-isp-platform.conf").write_text(forward)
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
*.* ?IspArchive;RSYSLOG_TraditionalFileFormat
''')
        for path in (self.cfg / "main.conf", self.cfg / "rsyslog.d/90-forward-isp-platform.conf"):
            os.chmod(path, 0o644)

    def close(self):
        shutil.rmtree(self.dir, ignore_errors=True)


class Stack:
    """rsyslog, Vector and Kafka share one network namespace, as they share one server."""

    def __init__(self, workspace, reduction=False, queue=None, kafka_persistent=False, sample=None):
        self.work = workspace
        clean_up()
        workspace.write_rsyslog(reduction, queue)
        api("POST", "/networks/create", {
            "Name": NETWORK, "Driver": "bridge", "Internal": True, "Labels": {LABEL: "1"},
            "IPAM": {"Config": [{"Subnet": SUBNET, "Gateway": GATEWAY}]},
        })
        binds = [f"{workspace.cfg}:/cfg:ro", f"{workspace.bin_dir}:/isp:ro"]
        self.collector = create("isp-e2e-rsyslog", {
            "Image": IMAGE, "Cmd": ["sleep", "infinity"], "Hostname": "collector",
            "HostConfig": {
                "NetworkMode": NETWORK, "CapAdd": ["NET_ADMIN"], "Binds": binds, "Memory": 3 * 1024 ** 3,
                "Tmpfs": {"/archive": "size=1500m", "/var/lib/rsyslog": "size=512m",
                          "/var/log/isp-forward": "size=64m"},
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
        self.vector = create("isp-e2e-vector", {
            "Image": VECTOR, "Cmd": ["--config", "/cfg/vector.yaml"],
            "HostConfig": {"NetworkMode": f"container:{self.collector}", "Binds": [f"{workspace.cfg}:/cfg:ro"],
                           "Memory": 1024 ** 3, "Mounts": [{"Type": "volume", "Target": "/var/lib/vector"}]
                           if sample is None else [],
                           "Tmpfs": {} if sample is None else {"/var/lib/vector": "size=512m"}},
        })
        start(self.vector)
        self.wait_for_port(5514)
        shell(self.collector, "rsyslogd -f /cfg/main.conf -i /run/rsyslogd.pid")
        self.wait_for_port(514)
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

    def wait_for_kafka(self, seconds=120):
        deadline = time.time() + seconds
        while time.time() < deadline:
            code, _ = execute(self.kafka, ["/opt/kafka/bin/kafka-broker-api-versions.sh", "--bootstrap-server", KAFKA_LOCAL],
                              check=False)
            if code == 0:
                return
            time.sleep(1)
        raise Failure("Kafka did not start")

    def wait_for_port(self, port, seconds=60):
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

    def send(self, inputs=("/work/synth",), rate="max", inventory="/cfg/devices.yaml"):
        arguments = ["/isp/isp-replay", "send", "--target", f"{COLLECTOR_IP}:514", "--rate", rate,
                     "--inventory", inventory, "--default-source", UNKNOWN_IP]
        for item in inputs:
            arguments += ["--input", item]
        return json.loads(execute(self.sender, arguments)[1])

    def archive_lines(self):
        return int(shell(self.collector, "find /archive -name '*.log' -exec cat {} + 2>/dev/null | wc -l")[1].strip())

    def stats(self):
        """Latest impstats values for the forward queue and the unknown-sender counters."""
        _, text = shell(self.collector, "tail -n 400 /var/log/isp-forward/rsyslog-stats.log 2>/dev/null")
        queue, unknown = {}, {}
        for line in text.splitlines():
            start_at = line.find("{")
            if start_at < 0:
                continue
            try:
                item = json.loads(line[start_at:])
            except ValueError:
                continue
            if item.get("name") == "isp_forward queue" or item.get("name") == "isp_forward queue[DA]":
                key = "disk" if "[DA]" in item["name"] else "memory"
                queue[key] = item
            if item.get("origin") == "dynstats.bucket" and item.get("name") == "isp_unknown_senders":
                unknown = {k: v for k, v in item.get("values", item).items() if re.match(r"^[0-9a-f.:]+$", k)}
            if item.get("name") == "isp_unknown_senders" and "values" in item:
                unknown = item["values"]
        return queue, unknown

    def queue_totals(self):
        queue, _ = self.stats()
        memory, disk = queue.get("memory", {}), queue.get("disk", {})
        return {
            "size": memory.get("size", 0) + disk.get("size", 0),
            "discarded_full": memory.get("discarded.full", 0) + disk.get("discarded.full", 0),
            "discarded_nf": memory.get("discarded.nf", 0) + disk.get("discarded.nf", 0),
        }

    def audit(self, compare=True):
        arguments = ["/isp/isp-kafka", "audit", "--config", "/cfg/platform.yaml", "--inventory", "/cfg/devices.yaml"]
        if compare:
            arguments += ["--input", "/archive"]
        return json.loads(execute(self.collector, arguments)[1])

    def settle(self, expected=None, quiet_seconds=8, timeout=420):
        """Waits until the archive and the topic stop growing."""
        deadline = time.time() + timeout
        last, stable_since = None, time.time()
        report = None
        while time.time() < deadline:
            archive = self.archive_lines()
            queued = self.queue_totals()["size"]
            report = self.audit(compare=False)
            state = (archive, report["records"])
            if state != last:
                last, stable_since = state, time.time()
            reached = report["records"] >= (expected if expected is not None else archive)
            if queued == 0 and reached and time.time() - stable_since >= 2:
                break
            if queued == 0 and time.time() - stable_since >= quiet_seconds:
                break
            time.sleep(1)
        return self.audit()

    def delivered(self):
        """Events Vector has confirmed as written to Kafka."""
        total = 0.0
        for line in self.metrics().splitlines():
            if line.startswith("vector_component_sent_events_total{") and 'component_id="kafka_raw"' in line:
                total += float(line.rsplit(" ", 2)[1])
        return int(total)

    def wait_delivered(self, expected, timeout=600):
        """Seconds until Vector has delivered `expected` events, or None."""
        started = time.time()
        while time.time() - started < timeout:
            if self.delivered() >= expected:
                return time.time() - started
            time.sleep(0.5)
        return None

    def metrics(self):
        _, text = shell(self.collector, "exec 3<>/dev/tcp/127.0.0.1/9598; printf 'GET /metrics HTTP/1.0\\r\\n\\r\\n' >&3; cat <&3")
        return text


def result(name, passed, **values):
    return {"scenario": name, "passed": bool(passed), **values}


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
        shell(checker, "sed 's#/cfg/rsyslog.d/\\*.conf#/tmp/enforce.d/*.conf#' /cfg/main.conf > /tmp/enforce.conf; "
                       "mkdir -p /tmp/enforce.d; cp /cfg/enforce/05.conf /cfg/rsyslog.d/90-forward-isp-platform.conf /tmp/enforce.d/")
        checks["rsyslog_enforce_allowlist"] = shell(checker, "rsyslogd -N1 -f /tmp/enforce.conf", check=False)[0] == 0
        checks["nftables_rule"] = shell(checker, "nft -c -f /cfg/isp-forward-5514.nft", check=False)[0] == 0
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
    finally:
        api("DELETE", f"/containers/{checker}?force=1&v=1", allow=(404,))
    pull(VECTOR)
    validator = create("isp-e2e-vector-check", {
        "Image": VECTOR, "Cmd": ["validate", "--no-environment", "/cfg/vector.yaml"],
                "HostConfig": {"NetworkMode": "none", "Binds": [f"{workspace.cfg}:/cfg:ro"]},
    })
    try:
        start(validator)
        checks["vector_config"] = api("POST", f"/containers/{validator}/wait", timeout=120)["StatusCode"] == 0
        if not checks["vector_config"]:
            connection = UnixConnection(30)
            connection.request("GET", f"/v1.44/containers/{validator}/logs?stdout=1&stderr=1&tail=15")
            print(demux(connection.getresponse())[-1500:], file=sys.stderr)
            connection.close()
    finally:
        api("DELETE", f"/containers/{validator}?force=1&v=1", allow=(404,))
    shutil.rmtree(workspace.cfg / "enforce")
    shutil.rmtree(workspace.cfg / "firewalld")
    os.unlink(workspace.cfg / "isp_forward.te")
    return result("config", all(checks.values()), **checks)


def scenario_exact(workspace, lines):
    stack = Stack(workspace)
    stack.synth(lines, repeat_percent=10)
    sent = stack.send()
    report = stack.settle(sent["lines"])
    archive = stack.archive_lines()
    metrics = stack.metrics()
    routers_seen = sum(f'source_address="{ip}"' in metrics for ip in ROUTER_IPS)
    return result(
        "exact counts", sent["lines"] == archive == report["records"] and report["missing_lines"] == 0
        and report["extra_lines"] == 0 and report["invalid_envelope"] == 0 and routers_seen == 5,
        sent=sent["lines"], archive=archive, kafka=report["records"], missing=report["missing_lines"],
        extra=report["extra_lines"], per_source_metrics=routers_seen)


RATE_TARGETS = {"2gb-min": 2000, "4gb-min": 4000, "3x-peak": 12000}


def scenario_rates(workspace, lines):
    """A rate counts as reached only if the sender held it for the whole run."""
    rows = []
    for rate, target in RATE_TARGETS.items():
        stack = Stack(workspace)
        stack.synth(lines, repeat_percent=5)
        sent = stack.send(rate=rate)
        wait = stack.wait_delivered(sent["lines"])
        end_to_end = sent["seconds"] + (wait if wait is not None else 0)
        report = stack.settle(sent["lines"])
        queue = stack.queue_totals()
        archive = stack.archive_lines()
        achieved = round(sent["megabytes_per_minute"])
        rows.append(result(
            f"rate {rate}", sent["lines"] == archive == report["records"] and report["missing_lines"] == 0
            and report["extra_lines"] == 0 and queue["discarded_full"] == 0,
            sent=sent["lines"], archive=archive, kafka=report["records"], missing=report["missing_lines"],
            extra=report["extra_lines"], target_mb_per_min=target, achieved_mb_per_min=achieved,
            target_reached=achieved >= target * 0.95, send_seconds=round(sent["seconds"], 1),
            end_to_end_seconds=round(end_to_end, 1),
            end_to_end_mb_per_min=round(sent["bytes"] * 60 / max(end_to_end, 0.001) / 1_000_000),
            discarded=queue["discarded_full"]))
    return rows


def flush_repeats(stack):
    """A held repeat is only written when a different line follows from the same input."""
    lines = "".join(f"Nov 19 00:59:59 EXAMPLE-RELAY EXAMPLE-R{i}: flush marker {i}\n" for i in range(1, 6))
    shell(stack.sender, f"mkdir -p /work/flush; printf '%s' {json.dumps(lines)} > /work/flush/flush.log")
    return stack.send(inputs=("/work/flush",))["lines"]


def scenario_repeat(workspace, lines):
    stack = Stack(workspace, reduction=True)
    stack.synth(lines, repeat_percent=25)
    sent = stack.send()
    markers = flush_repeats(stack)
    time.sleep(2)
    report = stack.settle()
    archive = stack.archive_lines()
    total = sent["lines"] + markers
    return result(
        "repeat reduction on", archive == report["records"] and report["missing_lines"] == 0
        and report["extra_lines"] == 0 and report["expanded_events"] == total and report["repeat_lines"] > 0,
        sent=total, archive=archive, kafka=report["records"], repeat_lines=report["repeat_lines"],
        repeat_events=report["repeat_events"], expanded=report["expanded_events"],
        missing=report["missing_lines"], extra=report["extra_lines"])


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


def scenario_vector_down(workspace, lines):
    stack = Stack(workspace)
    stack.synth(lines, repeat_percent=0)
    thread, holder = background_send(stack, "60mb-min")
    time.sleep(6)
    kill(stack.vector)
    time.sleep(6)
    queued_during_outage = stack.queue_totals()["size"]
    start(stack.vector)
    thread.join()
    if "report" not in holder:
        raise Failure("sender failed")
    sent = holder["report"]
    report = stack.settle(sent["lines"], quiet_seconds=20)
    archive = stack.archive_lines()
    return result(
        "Vector down", sent["lines"] == archive and report["records"] > 0,
        sent=sent["lines"], archive=archive, kafka=report["records"], queued_during_outage=queued_during_outage,
        missing=report["missing_lines"], extra=report["extra_lines"], discarded=stack.queue_totals()["discarded_full"])


def scenario_vector_restart(workspace, lines):
    """A planned restart: Vector is stopped cleanly while traffic flows."""
    stack = Stack(workspace)
    stack.synth(lines, repeat_percent=0)
    thread, holder = background_send(stack, "60mb-min")
    time.sleep(6)
    api("POST", f"/containers/{stack.vector}/stop?t=30", allow=(304,), timeout=60)
    time.sleep(3)
    start(stack.vector)
    thread.join()
    if "report" not in holder:
        raise Failure("sender failed")
    sent = holder["report"]
    report = stack.settle(sent["lines"], quiet_seconds=20)
    archive = stack.archive_lines()
    return result(
        "Vector planned restart", sent["lines"] == archive and report["records"] > 0,
        sent=sent["lines"], archive=archive, kafka=report["records"], missing=report["missing_lines"],
        extra=report["extra_lines"], discarded=stack.queue_totals()["discarded_full"])


def scenario_kafka_down(workspace, lines):
    stack = Stack(workspace, kafka_persistent=True)
    stack.synth(lines, repeat_percent=0)
    kill(stack.kafka)
    time.sleep(2)
    sent = stack.send(rate="120mb-min")
    archive_during_outage = stack.archive_lines()
    time.sleep(3)
    start(stack.kafka)
    stack.wait_for_kafka()
    report = stack.settle(sent["lines"], quiet_seconds=25)
    archive = stack.archive_lines()
    return result(
        "Kafka down", sent["lines"] == archive == archive_during_outage and report["missing_lines"] == 0,
        sent=sent["lines"], archive=archive, kafka=report["records"], missing=report["missing_lines"],
        extra=report["extra_lines"])


def scenario_queue_full(workspace, lines):
    # A very small queue, so a Vector outage overflows it quickly.
    small = {"queue.size": "2000", "queue.highWatermark": "1500", "queue.lowWatermark": "500",
             "queue.lightDelayMark": "2000", "queue.fullDelayMark": "2000",
             "queue.maxDiskSpace": "2m", "queue.maxFileSize": "1m", "action.resumeInterval": "1"}
    baseline = Stack(workspace)
    baseline.synth(lines, repeat_percent=0)
    base_sent = baseline.send()
    stack = Stack(workspace, queue=small)
    stack.synth(lines, repeat_percent=0)
    kill(stack.vector)
    time.sleep(1)
    sent = stack.send()
    deadline = time.time() + 30
    while time.time() < deadline and stack.archive_lines() < sent["lines"]:
        time.sleep(0.5)
    archive = stack.archive_lines()
    time.sleep(3)
    full = stack.queue_totals()
    start(stack.vector)
    stack.wait_for_port(5514)
    report = stack.settle(quiet_seconds=15)
    final = stack.queue_totals()
    accounted = report["records"] + final["discarded_full"] + final["discarded_nf"]
    return result(
        "queue full", sent["lines"] == archive and final["discarded_full"] > 0
        and report["missing_lines"] == final["discarded_full"] + final["discarded_nf"],
        sent=sent["lines"], archive=archive, kafka=report["records"], discarded_full=final["discarded_full"],
        discarded_nf=final["discarded_nf"], missing=report["missing_lines"], retry_duplicates=report["extra_lines"],
        forwarded_plus_discarded=accounted,
        queue_at_full=full["size"], send_seconds=round(sent["seconds"], 2),
        baseline_send_seconds=round(base_sent["seconds"], 2))


def scenario_unknown(workspace, lines):
    stack = Stack(workspace)
    unknown = max(lines // 20, 10)
    made = stack.synth(lines, repeat_percent=0, unknown_lines=unknown)
    expected = made["per_router"].get("EXAMPLE-UNKNOWN", 0)
    sent = stack.send()
    report = stack.settle(sent["lines"])
    time.sleep(3)
    _, counted = stack.stats()
    return result(
        "unknown sender", report["unknown_sender"] == expected and stack.archive_lines() == sent["lines"]
        and report["missing_lines"] == 0 and counted.get(UNKNOWN_IP, 0) == expected,
        sent=sent["lines"], unknown_generated=expected, unknown_in_kafka=report["unknown_sender"],
        unknown_counted_by_rsyslog=counted.get(UNKNOWN_IP, 0), archive=stack.archive_lines())


def octet(frames):
    return "".join(f"{len(frame.encode())} {frame}" for frame in frames)


def scenario_forged(workspace):
    stack = Stack(workspace)
    good_time = "2026-11-19T00:00:00.000000+00:00"
    line = "Nov 19 00:00:00 EXAMPLE-RELAY EXAMPLE-R2: EXAMPLE-R2 forward: forged"
    malformed = ["not an envelope", f"v2 {ROUTER_IPS[0]} {good_time} {line}", f"v1 not-an-ip {good_time} {line}",
                 f"v1 {ROUTER_IPS[0]} not-a-time {line}"]
    wrong_router = [f"v1 {ROUTER_IPS[0]} {good_time} {line}"]
    payload = octet(malformed + wrong_router)
    script = ("exec 3<>/dev/tcp/127.0.0.1/5514; printf '%s' " + json.dumps(payload) + " >&3; sleep 1; exec 3>&-")
    # Without the firewall rule's permission: an ordinary account must not reach the port.
    connect_user = shell(stack.collector, "timeout 3 bash -c 'exec 3<>/dev/tcp/127.0.0.1/5514'", user="65534",
                         check=False)[0]
    remote = shell(stack.sender, f"timeout 3 bash -c 'exec 3<>/dev/tcp/{COLLECTOR_IP}/5514'", check=False)[0]
    shell(stack.collector, script)
    time.sleep(3)
    report = stack.audit(compare=False)
    counters = shell(stack.collector, "nft list counter inet isp_forward denied_local")[1]
    denied = int((re.search(r"packets (\d+)", counters) or [0, 0])[1])
    passed = (connect_user != 0 and remote != 0 and denied > 0
              and report["invalid_envelope"] == len(malformed) and report["reported_name_mismatch"] == 1)
    return result(
        "forged envelope", passed, other_user_blocked=connect_user != 0, firewall_denied_packets=denied,
        remote_connection_blocked=remote != 0, malformed_frames=len(malformed),
        quarantined_as_invalid=report["invalid_envelope"], wrong_router_detected=report["reported_name_mismatch"])


def scenario_real(workspace, sample, reduction):
    stack = Stack(workspace, reduction=reduction, sample=sample)
    sent = stack.send(inputs=("/sample/input.log",))
    if reduction:
        flush_repeats(stack)
        time.sleep(2)
    report = stack.settle(None if reduction else sent["lines"], quiet_seconds=30, timeout=900)
    archive = stack.archive_lines()
    queue = stack.queue_totals()
    exact = archive == report["records"] and report["missing_lines"] == 0 and report["extra_lines"] == 0
    if not reduction:
        exact = exact and archive == sent["lines"]
    return result(
        f"real sample, reduction {'on' if reduction else 'off'}", exact and report["invalid_envelope"] == 0,
        sent=sent["lines"], archive=archive, kafka=report["records"], missing=report["missing_lines"],
        extra=report["extra_lines"], repeat_lines=report["repeat_lines"], repeat_events=report["repeat_events"],
        known=report["known_sender"], unknown=report["unknown_sender"], invalid=report["invalid_envelope"],
        discarded=queue["discarded_full"], achieved_mb_per_min=round(sent["megabytes_per_minute"]))


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--bin-dir", type=Path, default=ROOT / "target/x86_64-unknown-linux-musl/release")
    parser.add_argument("--inventory", type=Path, default=ROOT / "tests/e2e/devices.yaml")
    parser.add_argument("--lines", type=int, default=200_000, help="lines per synthetic scenario")
    parser.add_argument("--rate-lines", type=int, help="lines per rate run [default: --lines]")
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

    names = ["config", "exact", "rates", "repeat", "vector-down", "vector-restart", "kafka-down", "queue-full", "unknown", "forged"]
    selected = args.only or names
    results = []
    workspace = Workspace(args.bin_dir, args.inventory)
    try:
        ensure_image()
        for image in (KAFKA, VECTOR):
            pull(image)
        runners = {
            "config": lambda: scenario_config(workspace),
            "exact": lambda: scenario_exact(workspace, args.lines),
            "rates": lambda: scenario_rates(workspace, args.rate_lines or args.lines),
            "repeat": lambda: scenario_repeat(workspace, args.lines),
            "vector-down": lambda: scenario_vector_down(workspace, args.lines),
            "vector-restart": lambda: scenario_vector_restart(workspace, args.lines),
            "kafka-down": lambda: scenario_kafka_down(workspace, args.lines),
            "queue-full": lambda: scenario_queue_full(workspace, args.lines),
            "unknown": lambda: scenario_unknown(workspace, args.lines),
            "forged": lambda: scenario_forged(workspace),
        }
        for name in selected:
            if name not in runners:
                parser.error(f"unknown scenario {name}")
            started = time.time()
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
