#!/usr/bin/env python3
"""SCRATCH: compares forward mechanisms on capacity and receiver-crash loss. Fictional data only."""
import collections
import json
import os
import re
import sys
import time
import urllib.parse
from pathlib import Path

R = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(R / "scripts"))
import e2e_forward as e  # noqa: E402

BASE_IMAGE = e.IMAGE
OPTIONS_IMAGE = "isp-e2e-options:1.8"
EXTRA = ["rsyslog-kafka-8.2604.0-4.el9_9.1", "rsyslog-relp-8.2604.0-4.el9_9.1"]

_create = e.create


def create(name, spec):
    if name == "isp-e2e-rsyslog":
        spec["HostConfig"]["Memory"] = 5 * 1024 ** 3
    return _create(name, spec)


e.create = create

TPL = ('template(name="IspForwardEnvelope" type="string" string="v1 %fromhost-ip% %timegenerated:::date-utc,date-rfc3339% '
       '%TIMESTAMP% %HOSTNAME% %syslogtag%%msg:::sp-if-no-1st-sp%%msg:::drop-last-lf%")\n')
IMPSTATS = ('module(load="impstats" interval="1" severity="7" format="json" resetCounters="off" log.syslog="off" '
            'log.file="/var/log/isp-forward/rsyslog-stats.log")\n')
Q = ('queue.type="LinkedList" queue.size="2500000" queue.dequeueBatchSize="4096" queue.timeoutEnqueue="0" '
     'queue.lightDelayMark="2500000" queue.fullDelayMark="2500000"')
RETRY = 'action.resumeRetryCount="-1" action.resumeInterval="1"'

OMFWD = (f'action(name="isp_forward" type="omfwd" target="127.0.0.1" port="5514" protocol="tcp" TCP_Framing="octet-counted" '
         f'template="IspForwardEnvelope" {Q} queue.workerThreads="1" {RETRY})\n')
OMHTTP = ('module(load="omhttp")\n'
          f'action(name="isp_forward" type="omhttp" server="127.0.0.1" serverport="5514" restpath="ingest" usehttps="off" '
          f'template="IspForwardEnvelope" batch="on" batch.format="newline" batch.maxsize="4096" batch.maxbytes="16777216" '
          f'{Q} queue.workerThreads="4" {RETRY})\n')
OMKAFKA = ('module(load="omkafka")\n'
           f'action(name="isp_forward" type="omkafka" broker=["{e.KAFKA_LOCAL}"] topic="raw.syslog" template="IspForwardEnvelope" '
           'confParam=["compression.codec=zstd", "enable.idempotence=true", "queue.buffering.max.messages=1000000", '
           '"queue.buffering.max.kbytes=1048576", "linger.ms=20"] '
           'topicConfParam=["acks=all", "partitioner=murmur2_random", "message.timeout.ms=0"] '
           'resubmitOnFailure="on" keepFailedMessages="on" failedMsgFile="/var/lib/rsyslog/isp-failed.log" '
           f'{Q} queue.workerThreads="2" {RETRY})\n')
OMRELP = ('module(load="omrelp")\n'
          f'action(name="isp_forward" type="omrelp" target="127.0.0.1" port="2514" template="IspForwardEnvelope" '
          f'{Q} queue.workerThreads="1" {RETRY})\n')
RELAY = '''global(workDirectory="/var/lib/rsyslog/relay" maxMessageSize="16k")
main_queue(queue.type="Direct")
module(load="imrelp")
input(type="imrelp" port="2514")
template(name="Raw" type="string" string="%rawmsg%\\n")
action(type="omfile" file="/var/lib/rsyslog/relay/out.log" template="Raw")
'''

HTTP_SOURCE = '''  rsyslog_forward:
    type: http_server
    address: 127.0.0.1:5514
    path: /ingest
    strict_path: true
    method: POST
    decoding:
      codec: bytes
    framing:
      method: newline_delimited
      newline_delimited:
        max_length: 9216
'''
MEMORY_BUFFER = '''    buffer:
      type: memory
      max_events: 100000
      when_full: block
'''

OPTIONS = {
    "omfwd_socket_disk": (OMFWD, "socket", "disk"),
    "omfwd_socket_memory": (OMFWD, "socket", "memory"),
    "omhttp_rust_receiver": (None, "http", "memory"),
    "omhttp_acks_memory": (OMHTTP, "http", "memory"),
    "omhttp_acks_disk": (OMHTTP, "http", "disk"),
    "omkafka_direct": (OMKAFKA, "socket", "memory"),
    "omrelp_relay_hop": (OMRELP, "socket", "memory"),
    "omrelp_relay_async": (OMRELP, "socket", "memory"),
    "http_nometrics": (OMHTTP, "http", "memory", "nometrics"),
    "http_nometrics_noenrich": (OMHTTP, "http", "memory", "nometrics,noenrich"),
    "http_nometrics_noenrich_json": (OMHTTP, "http", "memory", "nometrics,noenrich,json"),
    "http_nometrics_json": (OMHTTP, "http", "memory", "nometrics,json"),
    "http_blackhole": (OMHTTP, "http", "memory", "blackhole"),
    "http_blackhole_nometrics": (OMHTTP, "http", "memory", "nometrics,blackhole"),
    "http_linger": (OMHTTP, "http", "memory", "linger"),
    "http_linger_nometrics": (OMHTTP, "http", "memory", "nometrics,linger"),
    "http_s6_nometrics": (OMHTTP, "http", "memory", "nometrics,sinks6"),
    "http_s8_nometrics": (OMHTTP, "http", "memory", "nometrics,sinks8"),
    "http_s6_reduce": (OMHTTP, "http", "memory", "sinks6,reduce"),
    "http_s8_reduce": (OMHTTP, "http", "memory", "sinks8,reduce"),
    "http_blackhole_reduce": (OMHTTP, "http", "memory", "blackhole,reduce"),
}


def ensure_image():
    if e.have_image(OPTIONS_IMAGE):
        return
    e.ensure_image()
    command = ("microdnf install -y --nodocs --setopt=install_weak_deps=0 " + " ".join(EXTRA)
               + " >/tmp/i.log 2>&1 || { tail -5 /tmp/i.log; exit 1; }; microdnf clean all >/dev/null 2>&1; "
               "rpm -q rsyslog-kafka rsyslog-relp librdkafka librelp")
    builder = e.api("POST", "/containers/create", {"Image": BASE_IMAGE, "Cmd": ["sh", "-c", command], "Labels": {e.LABEL: "1"}})["Id"]
    try:
        e.start(builder)
        code = e.api("POST", f"/containers/{builder}/wait", timeout=600)["StatusCode"]
        connection = e.UnixConnection(30)
        connection.request("GET", f"/v1.44/containers/{builder}/logs?stdout=1&stderr=1")
        print(e.demux(connection.getresponse())[-400:], flush=True)
        connection.close()
        if code:
            raise SystemExit(f"install failed {code}")
        repository, tag = OPTIONS_IMAGE.split(":")
        e.api("POST", "/commit?" + urllib.parse.urlencode({"container": builder, "repo": repository, "tag": tag}), {})
    finally:
        e.api("DELETE", f"/containers/{builder}?force=1&v=1", allow=(404,))


def vector_yaml(base, source, buffer, mods=""):
    text = base
    if "nometrics" in mods:
        text = re.sub(r"  per_source_fields:\n.*?(?=\nsinks:)", "", text, flags=re.S)
        text = text.replace("inputs: [per_source_limit, vector_internal]", "inputs: [vector_internal]")
    if "noenrich" in mods:
        text, n = re.subn(r'      device_id = ""\n      tenant_id = ""\n      buckets = 1\n      if source != "" \{.*?\n      \}\n\n      # The same key',
                          '      device_id = "dev-e2e-r1"\n      tenant_id = "tenant-e2e"\n      buckets = 96\n\n      # The same key', text, flags=re.S)
        assert n == 1
        text = text.replace("random_int(0, buckets) ?? 0", "random_int(0, buckets)")
    if "json" in mods:
        text, n = re.subn(r"      codec: protobuf\n      protobuf:\n.*?message_type: canonical.v1.IngestEnvelope\n", "      codec: json\n", text, flags=re.S)
        assert n == 1
    if source == "http":
        text = re.sub(r"  rsyslog_forward:\n.*?(?=\n  vector_internal:)", HTTP_SOURCE.rstrip("\n"), text, flags=re.S)
        text = text.replace("    # The TCP source cannot acknowledge end to end", "    acknowledgements:\n      enabled: true\n    # The TCP source cannot acknowledge end to end", 1)
    if buffer == "memory":
        text = re.sub(r"    buffer:\n.*?when_full: block\n", MEMORY_BUFFER, text, flags=re.S)
    if "linger" in mods:
        text = text.replace("      message.max.bytes: \"1048576\"\n", "      message.max.bytes: \"1048576\"\n      queue.buffering.max.ms: \"20\"\n      batch.num.messages: \"10000\"\n      batch.size: \"1000000\"\n      queue.buffering.max.messages: \"500000\"\n      queue.buffering.max.kbytes: \"524288\"\n", 1)
    extra = []
    if "reduce" in mods:
        extra.append('"one": 1')
        reduced = '''  per_source_reduce:
    type: reduce
    inputs: [envelope]
    group_by: [source_address, device_id]
    expire_after_ms: 1000
    flush_period_ms: 500
    merge_strategies:
      one: sum

  per_source_fields:
    type: remap
    inputs: [per_source_reduce]
    source: |
      source = string(.source_address) ?? ""
      device = string(.device_id) ?? ""
      lines = int(.one) ?? 0
      if source == "" {
        source = "invalid"
      }
      if device == "" {
        device = "unknown"
      }
      . = {
        "source_address": source,
        "device_id": device,
        "lines": lines,
        "last_seen": to_float(to_unix_timestamp(now()))
      }

'''
        text, n = re.subn(r"  per_source_fields:\n.*?(?=  per_source_metrics:)", reduced, text, flags=re.S)
        assert n == 1
        text = text.replace("        field: source_address\n", "        field: lines\n        increment_by_value: true\n", 1)
    shards = re.search(r"sinks(\d+)", mods)
    if shards:
        count = int(shards.group(1))
        extra.append(f'"shard": random_int(0, {count})')
        block = re.search(r"  kafka_raw:\n.*?(?=\n  metrics:)", text, flags=re.S).group(0)
        copies = [block.replace("kafka_raw:", f"kafka_raw_{i}:", 1).replace("inputs: [envelope]", f"inputs: [shard.s{i}]", 1) for i in range(count)]
        text = text.replace(block, "\n".join(copies), 1)
        routes = "\n".join(f"      s{i}: '.shard == {i}'" for i in range(count))
        text = text.replace("\nsinks:", f"\n  shard:\n    type: route\n    inputs: [envelope]\n    reroute_unmatched: false\n    route:\n{routes}\n\nsinks:", 1)
    if extra:
        text = text.replace('"partition_key": key\n', '"partition_key": key,\n        ' + ",\n        ".join(extra) + "\n", 1)
        names = ", ".join(x.split(":")[0].strip('"') for x in extra)
        text = text.replace("except_fields: [partition_key]", f"except_fields: [partition_key, {names}]")
    if "blackhole" in mods:
        text, n = re.subn(r"  kafka_raw:\n    type: kafka\n.*?(?=\n  metrics:)",
                          "  kafka_raw:\n    type: blackhole\n    inputs: [envelope]\n    print_interval_secs: 0\n    acknowledgements:\n      enabled: true\n", text, flags=re.S)
        assert n == 1
    return text


class Run:
    def __init__(self, workspace, base_vector, name, persistent=False):
        self.name = name
        forward, source, buffer, *mods = OPTIONS[name]
        original = workspace.write_rsyslog

        def write(reduction, queue=None, forward=True):
            original(reduction, queue, forward)
            path = workspace.cfg / "rsyslog.d/90-forward-isp-platform.conf"
            if forward is not None:
                path.write_text(IMPSTATS + TPL + forward)
            os.chmod(path, 0o644)

        workspace.write_rsyslog = write
        (workspace.cfg / "vector.yaml").write_text(vector_yaml(base_vector, source, buffer, mods[0] if mods else ""))
        (workspace.cfg / "relay.conf").write_text(RELAY if name == "omrelp_relay_hop" else RELAY.replace('main_queue(queue.type="Direct")\n', ""))
        os.chmod(workspace.cfg / "vector.yaml", 0o644)
        os.chmod(workspace.cfg / "relay.conf", 0o644)
        try:
            self.stack = e.Stack(workspace, kafka_persistent=persistent, receiver="rust" if name == "omhttp_rust_receiver" else "vector")
        finally:
            workspace.write_rsyslog = original
        if name.startswith("omrelp"):
            self.start_relay()

    def start_relay(self):
        e.shell(self.stack.collector, "mkdir -p /var/lib/rsyslog/relay; rsyslogd -f /cfg/relay.conf -i /run/relay.pid")

    def count(self):
        s = self.stack
        if "blackhole" in self.name:
            return s.delivered()
        if self.name.startswith("omrelp"):
            return int(e.shell(s.collector, "cat /var/lib/rsyslog/relay/out.log 2>/dev/null | wc -l")[1].strip() or 0)
        code, out = e.execute(s.kafka, ["/opt/kafka/bin/kafka-get-offsets.sh", "--bootstrap-server", e.KAFKA_LOCAL, "--topic", "raw.syslog"], check=False)
        return sum(int(x.rsplit(":", 1)[1]) for x in out.splitlines() if x.startswith("raw.syslog:")) if code == 0 else -1

    def kill_receiver(self):
        s = self.stack
        if self.name.startswith("omrelp"):
            e.shell(s.collector, "kill -9 $(cat /run/relay.pid)", check=False)
            e.shell(s.collector, "rm -f /run/relay.pid")
        elif self.name == "omkafka_direct":
            e.kill(s.kafka)
        else:
            e.kill(s.vector)

    def restart_receiver(self):
        s = self.stack
        if self.name.startswith("omrelp"):
            self.start_relay()
        elif self.name == "omkafka_direct":
            e.start(s.kafka)
            s.wait_for_kafka()
        else:
            e.start(s.vector)

    def compare(self):
        s = self.stack
        if self.name == "omkafka_direct" or self.name.startswith("omrelp"):
            _, archive = e.shell(s.collector, "find /archive -name '*.log' -exec cat {} +")
            if self.name == "omkafka_direct":
                _, got = e.execute(s.kafka, ["/opt/kafka/bin/kafka-console-consumer.sh", "--bootstrap-server", e.KAFKA_LOCAL,
                                             "--topic", "raw.syslog", "--from-beginning", "--timeout-ms", "12000"], check=False)
            else:
                _, got = e.shell(s.collector, "cat /var/lib/rsyslog/relay/out.log")
            want = collections.Counter(archive.splitlines())
            have = collections.Counter(line.split(" ", 3)[3] for line in got.splitlines() if line.startswith("v1 ") and line.count(" ") >= 3)
            missing = sum((want - have).values())
            extra = sum((have - want).values())
            return {"records": sum(have.values()), "missing_lines": missing, "extra_lines": extra}
        report = s.audit()
        return {k: report[k] for k in ("records", "missing_lines", "extra_lines")}


def cpu_ns(container):
    return e.api("GET", f"/containers/{container}/stats?stream=false&one-shot=true")["cpu_stats"]["cpu_usage"]["total_usage"]


def wait_for(run, target, stall=25, limit=240):
    began, last, moved = time.time(), -1, time.time()
    done_at = None
    while time.time() - began < limit:
        now = run.count()
        if now != last:
            last, moved = now, time.time()
        if now >= target:
            done_at = time.time()
            break
        if time.time() - moved > stall:
            break
        time.sleep(0.4)
    return last, done_at


def capacity(workspace, base, name, lines, rate):
    run = Run(workspace, base, name)
    s = run.stack
    s.synth(lines, repeat_percent=0)
    ids = {"rsyslog": s.collector, "vector": s.vector, "kafka": s.kafka, "sender": s.sender}
    began = time.time()
    before = {k: cpu_ns(v) for k, v in ids.items()}
    thread, holder = e.background_send(s, rate)
    got, done_at = wait_for(run, lines)
    after = {k: cpu_ns(v) for k, v in ids.items()}
    wall = time.time() - began
    thread.join()
    if "report" not in holder:
        raise e.Failure("sender failed")
    sent = holder["report"]
    seconds = (done_at or time.time()) - began
    q = s.stats()[0]
    disc = sum(v.get("discarded.full", 0) + v.get("discarded.nf", 0) for v in q.values())
    return {"option": name, "test": f"capacity {rate}", "lines": lines, "delivered": got, "seconds": round(seconds, 1),
            "lines_per_s": round(got / seconds), "mb_per_min": round(sent["bytes"] * (got / lines) * 60 / seconds / 1e6),
            "offered_mb_min": round(sent["megabytes_per_minute"]), "discarded": disc, "complete": got >= lines,
            "cpu_cores": {k: round((after[k] - before[k]) / 1e9 / wall, 2) for k in ids}}


def crash(workspace, base, name, lines):
    run = Run(workspace, base, name, persistent=name == "omkafka_direct")
    s = run.stack
    s.synth(lines, repeat_percent=0)
    thread, holder = e.background_send(s, "300mb-min")
    time.sleep(7)
    run.kill_receiver()
    time.sleep(4)
    run.restart_receiver()
    thread.join()
    if "report" not in holder:
        raise e.Failure("sender failed")
    wait_for(run, lines, stall=20, limit=150)
    time.sleep(4)
    report = run.compare()
    return {"option": name, "test": "receiver crash", "sent": holder["report"]["lines"], "archive": s.archive_lines(), **report}


def main():
    names = sys.argv[1].split(",")
    tests = sys.argv[2].split(",")
    lines = int(sys.argv[3]) if len(sys.argv) > 3 else 1_500_000
    rate = sys.argv[4] if len(sys.argv) > 4 else "4gb-min"
    ensure_image()
    e.IMAGE = OPTIONS_IMAGE
    w = e.Workspace(R / "target/docker-musl/x86_64-unknown-linux-musl/release", R / "tests/e2e/devices.yaml")
    base = (w.cfg / "vector.yaml").read_text()
    try:
        for name in names:
            for test in tests:
                try:
                    row = capacity(w, base, name, lines, rate) if test == "capacity" else crash(w, base, name, 400_000)
                except e.Failure as error:
                    row = {"option": name, "test": test, "error": str(error)}
                print(json.dumps(row), flush=True)
    finally:
        e.clean_up()
        w.close()


if __name__ == "__main__":
    main()
