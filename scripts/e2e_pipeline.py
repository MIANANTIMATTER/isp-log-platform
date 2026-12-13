#!/usr/bin/env python3
"""End-to-end test of the ingest worker and segment writer (Step 1.9, ADR 0021).

Runs rsyslog, isp-forward, Kafka, PostgreSQL, the worker and the writer in throwaway containers on an
internal network, with fictional data unless --real-log is given. A real sample stays in memory-only
containers, and only counts are printed or saved. No production system or live router is touched.

Every scenario ends with the same check: each record has exactly one output, each parsed record is in
exactly one searchable row, and archive lines = parsed + quarantined + counted discards + still queued.
"""

import argparse
import base64
import datetime
import json
import os
import re
import secrets
import signal
import sys
import threading
import time
import zoneinfo
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import e2e_forward as e  # noqa: E402

POSTGRES = "postgres@sha256:eb63372c1e05c755f55fa30cbd07aecc443676fc6c0fa90b9002d01537841e1a"
ADMIN = "isp_e2e_admin"
DATABASE = "isp_log_catalog"
CONFIG = "/cfg/pipeline.yaml"
SECOND_CONFIG = "/cfg/pipeline-2.yaml"
REPLAY_CONFIG = "/cfg/pipeline-replay.yaml"
PASSWORD_FILE = "/run/catalog-password"
LOG_DIR = "/var/log/isp-forward"
WORKER_PORT = 9599
SECOND_WORKER_PORT = 9597
WRITER_PORT = 9610
FORWARD_PORT = 9598
MONITOR_PORT = 9620
SEARCH_PORT = 9640
SEARCH_SOCKET = "/run/isp-search.sock"
MONITOR_TARGETS = ["isp-forward", "isp-ingest-worker", "isp-segment-writer@0", "isp-segment-writer@1", "isp-search"]
SHARDS = 2
PARTITIONS = 12   # kafka.partitions in configs/platform.example.yaml
# Step 1.10a: every service must expose these on /metrics.
REQUIRED_METRICS = {
    FORWARD_PORT: ("isp_forward_lines_received_total", "isp_forward_kafka_acknowledged_total",
                   "isp_forward_bytes_received_total", "isp_forward_bytes_produced_total",
                   "isp_forward_invalid_frames_total", "isp_forward_source_lines_total", "isp_forward_build_info"),
    WORKER_PORT: ("isp_worker_records_received_total", "isp_worker_records_total", "isp_worker_events_total",
                  "isp_worker_quarantined_total", "isp_worker_quarantine_reason_total", "isp_worker_batches_total",
                  "isp_worker_bytes_received_total", "isp_worker_bytes_produced_total",
                  "isp_worker_consumer_lag_records", "isp_worker_ready", "isp_device_lines_total",
                  "isp_device_last_seen_timestamp_seconds", "isp_worker_committed_offsets_failing_seconds",
                  "isp_worker_vendor_records_total"),
    WRITER_PORT: ("isp_writer_rows_received_total", "isp_writer_rows_committed_total",
                  "isp_writer_segments_published_total", "isp_writer_segments_committed_total",
                  "isp_writer_bytes_consumed_total", "isp_writer_bytes_committed_total",
                  "isp_writer_consumer_lag_records", "isp_writer_disk_free_bytes", "isp_writer_disk_free_percent",
                  "isp_writer_ready"),
    # Part 2.3b3: isp-search's loopback port.
    SEARCH_PORT: ("isp_search_requests_total", "isp_search_busy_total", "isp_search_slots_in_use",
                  "isp_search_ready", "isp_search_searches_total", "isp_search_answers_total",
                  "isp_search_incomplete_answers_total", "isp_search_answer_seconds_bucket",
                  "isp_search_segments_changed", "isp_search_scrub_passes_total",
                  "isp_search_scrub_segments_confirmed_total", "isp_search_scrub_failures_total",
                  "isp_search_build_info"),
}


# Sums the per-column sizes in the published manifests. Counts only, never content.
COLUMN_COSTS = r"""
import glob, json
rows, columns = 0, {}
for path in glob.glob("/data/parquet/tenant=*/**/*.manifest.json", recursive=True):
    manifest = json.load(open(path))
    rows += manifest["row_count"]
    for name, size in manifest["column_bytes"].items():
        columns[name] = columns.get(name, 0) + size
print(json.dumps({"rows": rows, "parquet_bytes": sum(columns.values()),
                  "raw_message_bytes": columns.get("raw_message", 0),
                  "raw_archive_ref_bytes": columns.get("raw_archive_ref", 0)}))
"""


# The running scenario's pipeline and its last progress line, for diagnostics after a failure.
LAST = {"pipeline": None, "phase": "", "since": 0.0}


def progress(text):
    LAST["phase"], LAST["since"] = text, time.time()
    print(f"[{time.strftime('%H:%M:%S')}] {text}", file=sys.stderr, flush=True)


def diagnose():
    """What the pipeline was doing when a synthetic scenario failed. Counts and service log tails only."""
    p = LAST["pipeline"]
    out = {"phase": LAST["phase"], "seconds_in_phase": round(time.time() - LAST["since"])}
    if p is None:
        return out
    steps = {
        "rsyslog_forward_queue": lambda: p.stack.queue_totals(),
        "forward_delivered": lambda: p.stack.delivered(),
        "ready": lambda: {port: p.http(port, "/ready")[0]
                          for port in [FORWARD_PORT, WORKER_PORT] + [WRITER_PORT + s for s in range(SHARDS)]},
        "reconcile": lambda: {k: v for k, v in p.reconcile().items()
                              if k in ("raw_records", "parsed", "quarantined", "without_output",
                                       "parsed_not_in_segment", "with_multiple_outputs", "unexplained")},
        "session_failures": lambda: {"worker": p.worker_counter("session_failures"),
                                     "writers": p.writer_counter("session_failures")},
        "log_tails": lambda: {name: e.shell(p.collector, f"tail -n 4 {LOG_DIR}/{name}.log 2>/dev/null | cut -c1-200",
                                            check=False, timeout=20)[1].strip().splitlines()
                              for name in ("worker", "writer0", "writer1", "search")},
        # Step 1.12c (the kafka-restart stall): each thread's current Kafka call and how long it has run.
        "worker_calls": lambda: [line for line in p.http(WORKER_PORT, "/metrics")[1].splitlines()
                                 if line.startswith("isp_worker_call_seconds{")],
        # The kafka-restart stall (2 Dec 2026): the worker's committed-offset fetch, which asks for stable offsets,
        # times out while the coordinators answer. Transactions Kafka still holds open, or no longer tracks, would
        # explain it.
        "kafka_transactions": lambda: kafka_transactions(p),
        "worker_group_offsets": lambda: group_offsets(p),
        # Every worker line written since the marked moment, such as Kafka answering again after a restart.
        "worker_log_since_mark": lambda: e.shell(
            p.collector, f"tail -n +{LAST.get('worker_log_mark', 0) + 1} {LOG_DIR}/worker.log 2>/dev/null | "
                         "tail -n 40 | cut -c1-220", check=False, timeout=20)[1].strip().splitlines(),
    }
    for key, step in steps.items():
        try:
            out[key] = step()
        except Exception as error:  # noqa: BLE001 - diagnostics must never hide the real failure
            out[key] = f"unavailable: {error}"
    return out


# A tiny SMTP catcher for the monitor's email (Step 1.10b4a). It keeps each message as a file. No mail leaves
# the container.
SMTP_CATCHER = r'''
import os, socket, sys, threading
out = sys.argv[1]
os.makedirs(out, exist_ok=True)
server = socket.socket()
server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
server.bind(("127.0.0.1", 2525))
server.listen(16)
lock, count = threading.Lock(), [0]
def serve(conn):
    reader, writer = conn.makefile("rb"), conn.makefile("wb")
    def say(text):
        writer.write(text.encode() + b"\r\n")
        writer.flush()
    say("220 catcher")
    data, rcpt = None, []
    while True:
        line = reader.readline(65536)
        if not line:
            break
        if data is not None:
            if line == b".\r\n":
                with lock:
                    count[0] += 1
                    name = os.path.join(out, "%05d.eml" % count[0])
                with open(name + ".tmp", "wb") as f:
                    f.write(b"X-Rcpt: " + ",".join(rcpt).encode() + b"\r\n" + b"".join(data))
                os.rename(name + ".tmp", name)
                data, rcpt = None, []
                say("250 queued")
            else:
                data.append(line)
            continue
        command = line.decode("latin-1").strip()
        if command.upper().startswith("EHLO"):
            say("250-catcher")
            say("250 8BITMIME")
        elif command.upper().startswith("RCPT TO:"):
            rcpt.append(command[8:])
            say("250 ok")
        elif command.upper() == "DATA":
            data = []
            say("354 go on")
        elif command.upper() == "QUIT":
            say("221 bye")
            break
        else:
            say("250 ok")
    conn.close()
while True:
    conn, _ = server.accept()
    threading.Thread(target=serve, args=(conn,), daemon=True).start()
'''
MAIL_DIR = f"{LOG_DIR}/mail"
STORE_PORT = 9630


def write_configs(workspace, changes=()):
    base = (workspace.cfg / "platform.yaml").read_text()
    # Part 2.4a2a: isp-api does not run in this suite (its own tests are in services/api-go), so its section and
    # its rule are left out. Otherwise isp-monitor would poll it, and api_down would have no data or fire.
    base, removed = re.subn(r"^api:.*?\n(?=[a-z])", "", base, count=1, flags=re.M | re.S)
    if removed != 1:
        raise e.Failure("platform example no longer contains an api section")
    for old, new in (("checkpoint_seconds: 60", "checkpoint_seconds: 3"),
                     ("writer_shards: 4", f"writer_shards: {SHARDS}"),
                     ("min_free_space_percent: 15", "min_free_space_percent: 3"),
                     ("password_file: /etc/isp-log-platform/secrets/catalog-password", f"password_file: {PASSWORD_FILE}"),
                     ("password_file: /etc/isp-log-platform/secrets/monitor-password", f"password_file: {PASSWORD_FILE}"),
                     ("archive_timezone: Asia/Karachi", "archive_timezone: UTC"),
                     ("max_buffered_bytes: 1073741824", "max_buffered_bytes: 268435456"),
                     ("poll_seconds: 15", "poll_seconds: 2"),
                     ("scrape_timeout_ms: 2000", "scrape_timeout_ms: 1000"),
                     ("checkpoint_seconds: 30 ", "checkpoint_seconds: 3 "),
                     ("smtp: 127.0.0.1:25 ", "smtp: 127.0.0.1:2525 "),
                     ("control_socket: /run/isp-monitor/control.sock", "control_socket: /run/isp-monitor.sock"),
                     # Part 2.3b3: isp-search, as root in the test stack, with a short pause between scrub passes.
                     ("password_file: /etc/isp-log-platform/secrets/search-password", f"password_file: {PASSWORD_FILE}"),
                     ("socket_path: /run/isp-search/search.sock", f"socket_path: {SEARCH_SOCKET}"),
                     ("pause_seconds: 600 ", "pause_seconds: 2 "),
                     *changes):
        if old not in base:
            raise e.Failure(f"platform example no longer contains {old}")
        base = base.replace(old, new, 1)
    second = base.replace("instance_id: worker-1", "instance_id: worker-2", 1).replace(
        f"metrics_listen: 127.0.0.1:{WORKER_PORT}", f"metrics_listen: 127.0.0.1:{SECOND_WORKER_PORT}", 1)
    # A separate group with no memory of accepted ids: it re-reads the whole raw topic.
    replay = second.replace("group_id: parser-workers", "group_id: parser-workers-replay", 1).replace(
        "instance_id: worker-2", "instance_id: worker-replay", 1).replace(
        "seed_records_per_partition: 200000", "seed_records_per_partition: 0", 1)
    # Short waits, so that a scenario sees PipelineDown fire and resolve (Step 1.10b2b1).
    (workspace.cfg / "smtp_catcher.py").write_text(SMTP_CATCHER)
    (workspace.cfg / "status.sh").write_text((e.ROOT / "deploy/status.sh").read_text())
    # The monitor's own copy of the inventory, with a 1-minute silence threshold for the device-silent test.
    inventory = (workspace.cfg / "devices.yaml").read_text()
    (workspace.cfg / "devices-monitor.yaml").write_text(
        inventory.replace("silence_alert_minutes: 5", "silence_alert_minutes: 1"))
    rules = (e.ROOT / "configs/alert-rules.example.yaml").read_text()
    rules, removed = re.subn(r"^  - id: api_down\n(?:    .*\n)+", "", rules, count=1, flags=re.M)
    if removed != 1:
        raise e.Failure("alert rules example no longer contains api_down")
    for old, new in (("resolve_after_seconds: 60", "resolve_after_seconds: 6"),
                     ("condition: {for_seconds: 60}", "condition: {for_seconds: 4}")):
        if old not in rules:
            raise e.Failure(f"alert rules example no longer contains {old}")
        rules = rules.replace(old, new, 1)
    for name, text in (("pipeline.yaml", base), ("pipeline-2.yaml", second), ("pipeline-replay.yaml", replay),
                       ("alert-rules.yaml", rules)):
        path = workspace.cfg / name
        path.write_text(text)
        path.chmod(0o644)


class Pipeline:
    def __init__(self, workspace, data_size="1200m", pg_persistent=False, config_changes=(), **stack_options):
        write_configs(workspace, config_changes)
        self.cfg = workspace.cfg
        LAST["pipeline"] = None
        LAST["worker_log_mark"] = 0
        self.stack = e.Stack(workspace, extra_tmpfs={"/data": f"size={data_size}"}, **stack_options)
        LAST["pipeline"] = self
        self.collector = self.stack.collector
        password = secrets.token_hex(24)
        e.put_text(self.collector, PASSWORD_FILE, password + "\n")
        e.shell(self.collector, f"chmod 600 {PASSWORD_FILE}")
        host = {"NetworkMode": f"container:{self.collector}", "Memory": 1024 ** 3}
        if pg_persistent:
            host["Mounts"] = [{"Type": "volume", "Target": "/var/lib/postgresql"}]
        else:
            host["Tmpfs"] = {"/var/lib/postgresql": "uid=999,gid=999,mode=0700,size=512m"}
        self.postgres = e.create("isp-e2e-postgres", {
            "Image": POSTGRES, "HostConfig": host,
            "Env": [f"POSTGRES_USER={ADMIN}", f"POSTGRES_PASSWORD={password}", f"POSTGRES_DB={DATABASE}"],
        })
        e.start(self.postgres)
        self.wait_for_postgres()
        admin = ["--config", CONFIG, "--user", ADMIN, "--password-file", PASSWORD_FILE]
        e.execute(self.collector, ["/isp/isp-catalog", "migrate", *admin])
        e.execute(self.postgres, ["psql", "-U", ADMIN, "-d", DATABASE, "-v", "ON_ERROR_STOP=1", "-c",
                                  f"CREATE ROLE isp_log_writer LOGIN PASSWORD '{password}'; "
                                  "GRANT catalog_writer TO isp_log_writer; "
                                  f"CREATE ROLE isp_log_monitor LOGIN PASSWORD '{password}'; "
                                  "GRANT monitor_writer TO isp_log_monitor; "
                                  f"CREATE ROLE isp_search LOGIN PASSWORD '{password}'; "
                                  "GRANT search_reader TO isp_search;"])
        e.execute(self.collector, ["/isp/isp-catalog", "load-inventory", "--inventory", "/cfg/devices.yaml",
                                   "--actor", "e2e", *admin])

    def wait_for_postgres(self, seconds=90):
        deadline = time.time() + seconds
        while time.time() < deadline:
            # TCP opens only after initialization has finished.
            code, _ = e.execute(self.postgres, ["pg_isready", "-h", "127.0.0.1", "-U", ADMIN, "-d", DATABASE],
                                check=False)
            if code == 0:
                return
            time.sleep(0.5)
        raise e.Failure("PostgreSQL did not start")

    def spawn(self, name, command):
        """Runs `command` under a restart loop, as systemd's Restart=always does in production. The loop
        writes the current process id to /run/<name>.pid and ends when /run/<name>.stop exists."""
        loop = (f"while [ ! -e /run/{name}.stop ]; do {command} >>{LOG_DIR}/{name}.log 2>&1 </dev/null & "
                f"echo $! > /run/{name}.pid; wait $!; echo \"supervisor: {name} exited with $?\" >>{LOG_DIR}/{name}.log; "
                "sleep 1; done")
        e.shell(self.collector, f"rm -f /run/{name}.stop; setsid nohup bash -c '{loop}' >/dev/null 2>&1 </dev/null &")
        deadline = time.time() + 10
        while time.time() < deadline:
            if e.shell(self.collector, f"test -s /run/{name}.pid", check=False)[0] == 0:
                return
            time.sleep(0.1)
        raise e.Failure(f"{name} did not start")

    def restarts(self, name):
        """How often the restart loop had to start `name` again."""
        return int(e.shell(self.collector, f"grep -c '^supervisor: {name} exited' {LOG_DIR}/{name}.log", check=False)[1]
                   .strip() or 0)

    def start_worker(self, config=CONFIG, name="worker"):
        self.spawn(name, f"/isp/isp-ingest-worker run --config {config} --inventory /cfg/devices.yaml")

    def start_writers(self):
        for shard in range(SHARDS):
            self.spawn(f"writer{shard}", f"/isp/isp-segment-writer run --config {CONFIG} --shard {shard}")

    def start_monitor(self, inventory="/cfg/devices.yaml"):
        self.spawn("smtp", f"python3 -I /cfg/smtp_catcher.py {MAIL_DIR}")
        self.spawn("monitor", f"/isp/isp-monitor run --config {CONFIG} --rules /cfg/alert-rules.yaml "
                              f"--inventory {inventory}")

    def mails(self):
        """Every email the catcher received: recipients, decoded subject and body (Step 1.10b4a)."""
        script = ("import email, email.header, glob, json\n"
                  "out = []\n"
                  f"for name in sorted(glob.glob('{MAIL_DIR}/*.eml')):\n"
                  "    m = email.message_from_bytes(open(name, 'rb').read())\n"
                  "    subject = str(email.header.make_header(email.header.decode_header(m['Subject'])))\n"
                  "    body = m.get_payload(decode=True).decode('utf-8', 'replace')\n"
                  "    out.append({'to': m['X-Rcpt'], 'subject': subject, 'body': body})\n"
                  "print(json.dumps(out))\n")
        code, text = e.execute(self.collector, ["python3", "-I", "-c", script], check=False)
        return json.loads(text) if code == 0 and text.strip() else []

    def wait_mail(self, test, timeout):
        deadline = time.time() + timeout
        while time.time() < deadline:
            found = [m for m in self.mails() if test(m)]
            if found:
                return found
            time.sleep(2)
        return []

    def start_store(self):
        """The durable quarantine store (Step 1.10c2, ADR 0023)."""
        self.spawn("qstore", f"/isp/isp-segment-writer quarantine-store --config {CONFIG}")

    def stored(self):
        """Quarantined records in the durable store's catalog."""
        return int(self.sql("SELECT count(*) FROM isp_catalog.quarantined_records") or 0)

    def wait_stored(self, want, timeout=90):
        deadline = time.time() + timeout
        while time.time() < deadline and self.stored() != want:
            time.sleep(1)
        return self.stored() == want

    def store_counter(self, name):
        return gauge_sum(self.http(STORE_PORT, "/metrics")[1], f"isp_quarantine_store_{name}_total")

    def start_search(self):
        """isp-search (part 2.3b3): read-only, with its scrub. Its data root must exist before it starts."""
        e.shell(self.collector, "mkdir -p /data/parquet")
        self.spawn("search", f"/isp/isp-search run --config {CONFIG}")

    def start_services(self):
        self.start_worker()
        self.start_writers()
        self.start_store()
        self.start_search()
        self.start_monitor()

    def monitor_value(self, name, target):
        return gauge_sum(self.http(MONITOR_PORT, "/metrics")[1], name, f'target="{target}"')

    def rule_matches(self, rule):
        """Subjects matching one alert rule after the monitor's latest poll (Step 1.10b2a)."""
        return gauge_sum(self.http(MONITOR_PORT, "/metrics")[1], "isp_monitor_rule_matches", f'rule="{rule}"')

    def wait_rule(self, rule, test, timeout=30):
        deadline = time.time() + timeout
        while time.time() < deadline:
            if test(self.rule_matches(rule)):
                return True
            time.sleep(1)
        return False

    def firing(self, rule):
        """Firing alerts of one rule (Step 1.10b2b1)."""
        return gauge_sum(self.http(MONITOR_PORT, "/metrics")[1], "isp_monitor_alerts",
                         f'rule="{rule}",state="firing"')

    def wait_firing(self, rule, test, timeout=30):
        deadline = time.time() + timeout
        while time.time() < deadline:
            if test(self.firing(rule)):
                return True
            time.sleep(1)
        return False

    def history(self, rule):
        """Rows per kind in isp_monitor.alert_events for one rule (Step 1.10b3a)."""
        code, text = e.execute(self.postgres, ["psql", "-U", ADMIN, "-d", DATABASE, "-At", "-c",
                                               "SELECT kind, count(*) FROM isp_monitor.alert_events "
                                               f"WHERE rule_id = '{rule}' GROUP BY kind"], check=False)
        rows = dict(line.split("|") for line in text.split() if "|" in line) if code == 0 else {}
        return {kind: int(count) for kind, count in rows.items()}

    def sql(self, query):
        """One value from the catalog database, as the admin."""
        code, text = e.execute(self.postgres, ["psql", "-U", ADMIN, "-d", DATABASE, "-At", "-c", query], check=False)
        return text.strip() if code == 0 else ""

    def wait_history(self, rule, test, timeout=60):
        deadline = time.time() + timeout
        while time.time() < deadline:
            if test(self.history(rule)):
                return True
            time.sleep(1)
        return False

    def wait_monitor(self, name, target, want, timeout=30):
        """Waits until the monitor reports `want` for one target, after at least one fresh poll."""
        deadline = time.time() + timeout
        while time.time() < deadline:
            if self.monitor_value(name, target) == want:
                return True
            time.sleep(1)
        return False

    def signal(self, name, number):
        e.shell(self.collector, f"kill -{number} $(cat /run/{name}.pid)", check=False)

    def kill9(self, name):
        """SIGKILL, and fail the test unless the process was running and is now gone."""
        code, _ = e.shell(self.collector, f"p=$(cat /run/{name}.pid); s=$(ps -o stat= -p $p); "
                                          "case \"$s\" in ''|Z*) exit 3;; esac; kill -9 $p; "
                                          "for i in $(seq 1 40); do s=$(ps -o stat= -p $p); "
                                          "case \"$s\" in ''|Z*) exit 0;; esac; sleep 0.05; done; exit 4", check=False)
        if code != 0:
            raise e.Failure(f"{name} was not running when it should have been killed (code {code})")

    def stop(self, name, seconds=60):
        e.shell(self.collector, f"touch /run/{name}.stop")
        self.signal(name, 15)
        code, _ = e.shell(self.collector, f"p=$(cat /run/{name}.pid); for i in $(seq 1 {seconds * 4}); do "
                                          "s=$(ps -o stat= -p $p); case \"$s\" in ''|Z*) exit 0;; esac; sleep 0.25; "
                                          "done; exit 1", check=False)
        if code != 0:
            raise e.Failure(f"{name} did not stop within {seconds} seconds")

    def http(self, port, path):
        """Status code and body of one GET, from inside the collector's network namespace."""
        code, text = e.shell(self.collector, f"timeout 5 bash -c \"exec 3<>/dev/tcp/127.0.0.1/{port}; "
                                             f"printf 'GET {path} HTTP/1.0\\r\\n\\r\\n' >&3; cat <&3\"",
                             check=False)
        if code != 0 or not text.startswith("HTTP/1.1 "):
            return 0, ""
        head, _, body = text.partition("\r\n\r\n")
        return int(head.split(" ")[1]), body

    def wait_status(self, port, path, want, timeout=60):
        deadline = time.time() + timeout
        status = 0
        while time.time() < deadline:
            status = self.http(port, path)[0]
            if status == want:
                return True
            time.sleep(1)
        return False

    def scrape(self, port):
        code, text = e.shell(self.collector, f"timeout 3 bash -c \"exec 3<>/dev/tcp/127.0.0.1/{port}; "
                                             "printf 'GET /metrics HTTP/1.0\\r\\n\\r\\n' >&3; cat <&3\"", check=False)
        return text if code == 0 else ""

    def worker_counter(self, name, port=WORKER_PORT):
        return e.counter(self.scrape(port), f"isp_worker_{name}_total")

    def writer_counter(self, name):
        return sum(e.counter(self.scrape(WRITER_PORT + shard), f"isp_writer_{name}_total") for shard in range(SHARDS))

    def reconcile(self, archive=False):
        arguments = ["/isp/isp-segment-writer", "reconcile", "--config", CONFIG]
        if archive:
            arguments += ["--inventory", "/cfg/devices.yaml", "--input", "/archive",
                          "--rsyslog-stats", f"{LOG_DIR}/rsyslog-stats.log"]
        return json.loads(e.execute(self.collector, arguments)[1])

    def drain(self, timeout=420):
        """Waits until every raw record has an output and every parsed record is in a segment."""
        deadline = time.time() + timeout
        report = {}
        while time.time() < deadline:
            report = self.reconcile()
            if report["raw_records"] > 0 and report["without_output"] == 0 and report["parsed_not_in_segment"] == 0:
                return report
            time.sleep(3)
        raise e.Failure("the pipeline did not drain: " + json.dumps(
            {k: report.get(k) for k in ("raw_records", "parsed", "quarantined", "without_output",
                                        "parsed_not_in_segment")}))

    def column_costs(self):
        costs = json.loads(e.execute(self.collector, ["python3", "-c", COLUMN_COSTS])[1])
        rows = max(costs["rows"], 1)
        return {"parquet_bytes_per_row": round(costs["parquet_bytes"] / rows, 1),
                "raw_message_bytes_per_row": round(costs["raw_message_bytes"] / rows, 1),
                "raw_archive_ref_bytes_per_row": round(costs["raw_archive_ref_bytes"] / rows, 1)}

    def verify_raw(self, sample=2000, event_type=None):
        only = ["--event-type", event_type] if event_type else []
        return json.loads(e.execute(self.collector, ["/isp/isp-segment-writer", "verify-raw", "--config", CONFIG,
                                                     "--archive-root", "/archive", "--sample", str(sample)] + only)[1])

    def finish(self, sample=2000):
        progress("finish: waiting for the forward to settle")
        self.stack.settle(quiet_seconds=8, timeout=600)
        progress("finish: waiting for every record to be searchable")
        self.drain()
        progress("finish: reconciling against the archive")
        report = self.reconcile(archive=True)
        verify = self.verify_raw(sample)
        return report, verify


def summary(report, verify=None):
    out = {key: report.get(key) for key in (
        "raw_records", "repeated_id_copies", "logical_records", "parsed", "quarantined", "archive_lines",
        "counted_discards", "still_queued", "archive_unexplained", "extra_lines", "with_multiple_outputs",
        "parsed_in_multiple_rows", "parsed_not_in_segment", "segment_rows", "segments", "unexplained")}
    out["quarantine_by_reason"] = report.get("quarantine_by_reason")
    if verify:
        out["raw_sampled"] = verify["sampled"]
        out["raw_exact"] = verify["exact_matches"]
    return out


def clean(report, verify=None):
    good = report["reconciled"] and report["unexplained"] == 0 and report["with_multiple_outputs"] == 0 \
        and report["parsed_in_multiple_rows"] == 0 and report["parsed_not_in_segment"] == 0
    return good and (verify is None or verify["passed"])


def interrupted(workspace, lines, name, interrupt, check=None, fresh=False, **options):
    p = Pipeline(workspace, **options)
    p.start_services()
    p.stack.synth(lines, repeat_percent=0)
    if fresh:
        fresh_synth(p)
    thread, holder = e.background_send(p.stack, e.interruption_rate(lines))
    time.sleep(6)
    progress(f"{name}: injecting the failure")
    extra = interrupt(p) or {}
    thread.join()
    if "report" not in holder:
        raise e.Failure("sender failed")
    progress(f"{name}: waiting for the pipeline to drain")
    report, verify = p.finish()
    proved = True
    if check:
        proved, more = check(p, report, extra)
        extra = {**extra, **more}
    return e.result(name, clean(report, verify) and proved, failure_proved=proved,
                    sent=holder["report"]["lines"], **summary(report, verify), **extra)


def gauge_sum(text, name, label=None):
    """Sum of one metric's series, optionally only those carrying `label`."""
    total = 0
    for line in text.splitlines():
        if line.startswith(name) and not line.startswith("#") and (label is None or label in line):
            if line[len(name)] in " {":
                total += float(line.rsplit(" ", 1)[1])
    return total


def check_samples(p):
    """Step 1.10b3b1: the monitor writes samples, removes expired ones in batches, and the table's size is
    measured. Laptop numbers, not server numbers."""
    problems = []
    deadline = time.time() + 30
    while time.time() < deadline and not int(p.sql("SELECT count(*) FROM isp_monitor.samples") or 0):
        time.sleep(1)
    # A sample older than the 48 hours kept: the next poll must remove it.
    p.sql("INSERT INTO isp_monitor.samples (series_id, at, value) "
          "SELECT min(series_id), now() - interval '49 hours', 0 FROM isp_monitor.series")
    deadline = time.time() + 20
    old = "1"
    while time.time() < deadline and old != "0":
        time.sleep(1)
        old = p.sql("SELECT count(*) FROM isp_monitor.samples WHERE at < now() - interval '48 hours'")
    if old != "0":
        problems.append(f"monitor kept {old} expired samples")
    row = p.sql("SELECT count(*), count(DISTINCT series_id), count(DISTINCT at), "
                "pg_total_relation_size('isp_monitor.samples'), pg_total_relation_size('isp_monitor.series') "
                "FROM isp_monitor.samples").split("|")
    rows, series, polls, table_bytes, series_bytes = (int(x) for x in row) if len(row) == 5 else (0,) * 5
    if rows == 0:
        problems.append("monitor wrote no samples")
    metrics = p.http(MONITOR_PORT, "/metrics")[1]
    measured = {"rows": rows, "series": series, "polls": polls, "samples_table_bytes": table_bytes,
                "series_table_bytes": series_bytes,
                "bytes_per_row": round(table_bytes / rows, 1) if rows else None,
                "skipped": gauge_sum(metrics, "isp_monitor_history_samples_skipped_total"),
                "deleted": gauge_sum(metrics, "isp_monitor_history_samples_deleted_total")}
    if measured["deleted"] < 1:
        problems.append("monitor deleted no expired sample")
    # Step 1.10b3b2: a minute closes, its summary is written, and a summary older than 30 days is removed.
    deadline = time.time() + 75
    while time.time() < deadline and not int(p.sql("SELECT count(*) FROM isp_monitor.minute_summaries") or 0):
        time.sleep(2)
    p.sql("INSERT INTO isp_monitor.minute_summaries (series_id, minute, min_value, max_value, last_value, samples) "
          "SELECT min(series_id), date_trunc('minute', now()) - interval '31 days', 0, 0, 0, 1 FROM isp_monitor.series")
    deadline = time.time() + 20
    old = "1"
    while time.time() < deadline and old != "0":
        time.sleep(1)
        old = p.sql("SELECT count(*) FROM isp_monitor.minute_summaries WHERE minute < now() - interval '30 days'")
    if old != "0":
        problems.append(f"monitor kept {old} expired summaries")
    row = p.sql("SELECT count(*), count(DISTINCT series_id), count(DISTINCT minute), "
                "pg_total_relation_size('isp_monitor.minute_summaries'), coalesce(max(samples), 0) "
                "FROM isp_monitor.minute_summaries").split("|")
    rows, series, minutes, table_bytes, most = (int(x) for x in row) if len(row) == 5 else (0,) * 5
    if rows == 0:
        problems.append("monitor wrote no summaries")
    metrics = p.http(MONITOR_PORT, "/metrics")[1]
    measured["summaries"] = {"rows": rows, "series": series, "minutes": minutes, "table_bytes": table_bytes,
                             "most_samples_in_a_minute": most,
                             "bytes_per_row": round(table_bytes / rows, 1) if rows else None,
                             "deleted": gauge_sum(metrics, "isp_monitor_history_summaries_deleted_total")}
    if measured["summaries"]["deleted"] < 1:
        problems.append("monitor deleted no expired summary")
    return problems, measured


def check_operator_commands(p):
    """Step 1.10b4b1: an operator acknowledges an alert through the CLI. The history records who, from the
    kernel's view of the caller, and the JSON API shows it."""
    problems = []
    if not p.wait_firing("unknown_sender_seen", lambda n: n >= 1, timeout=10):
        return ["no UnknownSenderSeen alert to acknowledge"]
    code, text = e.execute(p.collector, ["/isp/isp-monitor", "alerts", "--config", CONFIG], check=False)
    listed = json.loads(text) if code == 0 else {}
    firing = [a for a in listed.get("alerts", []) if a["rule"] == "unknown_sender_seen" and a["state"] == "firing"]
    if not firing:
        return [f"isp-monitor alerts listed no firing UnknownSenderSeen: {text[:200]}"]
    subject = firing[0]["subject"]
    code, text = e.execute(p.collector, ["/isp/isp-monitor", "acknowledge", "--config", CONFIG, "--rule",
                                         "unknown_sender_seen", "--subject", subject, "--comment", "e2e check"],
                           check=False)
    if code != 0 or '"ok": true' not in text:
        problems.append(f"acknowledge failed ({code}): {text[:200]}")
    refused = e.execute(p.collector, ["/isp/isp-monitor", "silence", "--config", CONFIG, "--rule",
                                      "unknown_sender_seen", "--subject", "no such subject", "--hours", "1"],
                        check=False)[0]
    if refused != 1:
        problems.append(f"silencing an unknown alert exited {refused}, not 1")
    api = json.loads(p.http(MONITOR_PORT, "/api/alerts")[1].split("\r\n\r\n", 1)[-1] or "{}")
    shown = [a for a in api.get("alerts", []) if a["subject"] == subject and a.get("acknowledged")]
    if not shown or "uid 0" not in shown[0]["acknowledged"]["by"]:
        problems.append(f"/api/alerts does not show the acknowledgement: {shown}")
    if not p.wait_history("unknown_sender_seen", lambda rows: rows.get("acknowledged", 0) >= 1, timeout=20):
        problems.append("the acknowledgement is not in the history")
    actor = p.sql("SELECT actor FROM isp_monitor.alert_events WHERE kind = 'acknowledged' LIMIT 1")
    if "uid 0" not in actor:
        problems.append(f"the history records {actor!r} as the actor")
    return problems


def check_reload(p):
    """Step 1.10b4b2: a bad rules file is refused and the running rules stay; a good one is applied; SIGHUP
    reloads without a restart; every reload is in the audit table."""
    problems = []
    rules_file = p.cfg / "alert-rules.yaml"
    original = rules_file.read_text()
    reload = ["/isp/isp-monitor", "reload", "--config", CONFIG]
    reloads = lambda result: gauge_sum(p.http(MONITOR_PORT, "/metrics")[1], "isp_monitor_rules_reloads_total",
                                       f'result="{result}"')
    restarts = p.restarts("monitor")
    try:
        rules_file.write_text(original.replace("check: disk_used_percent", "check: free_form_query", 1))
        code, text = e.execute(p.collector, reload, check=False)
        if code != 1 or "unknown check" not in text:
            problems.append(f"a bad rules file was not refused ({code}): {text[:200]}")
        if 'rule="pipeline_down"' not in p.http(MONITOR_PORT, "/metrics")[1]:
            problems.append("the running rules did not stay after a refused reload")
        rules_file.write_text(original + "  - {id: disk_e2e, check: disk_used_percent, condition: {above: 0}, "
                                         "severity: warning, notify: [noc]}\n")
        code, text = e.execute(p.collector, reload, check=False)
        if code != 0 or '"ok": true' not in text:
            problems.append(f"a good rules file was not applied ({code}): {text[:200]}")
        deadline = time.time() + 10
        while time.time() < deadline and 'rule="disk_e2e"' not in p.http(MONITOR_PORT, "/metrics")[1]:
            time.sleep(1)
        if 'rule="disk_e2e"' not in p.http(MONITOR_PORT, "/metrics")[1]:
            problems.append("the new rule is not evaluated after the reload")
        rules_file.write_text(original)
        p.signal("monitor", 1)
        deadline = time.time() + 10
        while time.time() < deadline and reloads("applied") < 2:
            time.sleep(1)
        if reloads("applied") < 2 or reloads("refused") < 1:
            problems.append(f"reloads applied={reloads('applied')} refused={reloads('refused')}")
        if p.restarts("monitor") != restarts:
            problems.append("SIGHUP restarted the monitor instead of reloading it")
    finally:
        rules_file.write_text(original)
    deadline = time.time() + 30
    rows = ""
    while time.time() < deadline:
        rows = p.sql("SELECT string_agg(result || ' ' || actor, '; ' ORDER BY reload_id) FROM isp_monitor.rules_reloads")
        if rows.count("applied") >= 2 and "refused" in rows:
            break
        time.sleep(1)
    if not ("refused root (uid 0)" in rows and "applied root (uid 0)" in rows and "applied SIGHUP" in rows):
        problems.append(f"the reload audit holds {rows!r}")
    return problems


def check_monitor_restart(p):
    """Step 1.10b3a: a killed monitor takes its firing alerts back from the history, and announces nothing
    twice."""
    problems = []
    if not p.wait_history("unknown_sender_seen", lambda rows: rows.get("fired", 0) >= 1, timeout=30):
        return [f"history unknown_sender_seen={p.history('unknown_sender_seen')}"]
    fired = p.history("unknown_sender_seen")["fired"]
    # Step 1.10b4c: deploy/status.sh sees a healthy platform, and fails when the monitor does not answer.
    status = ["bash", "/cfg/status.sh", "--no-systemd", "--writer-shards", str(SHARDS), "--poll-seconds", "2"]
    code, text = e.execute(p.collector, status, check=False)
    if code != 0 or "status: healthy" not in text:
        problems.append(f"status.sh on a healthy platform exited {code}: {text[-300:]}")
    code, text = e.execute(p.collector, status + ["--monitor-port", "9"], check=False)
    if code != 1 or "isp-monitor alive" not in text:
        problems.append(f"status.sh did not notice a missing monitor ({code}): {text[-300:]}")
    started = lambda: len([m for m in p.mails() if m["subject"] == "[INFO] isp-monitor started"])
    starts_before = started()
    restarts = p.restarts("monitor")
    p.kill9("monitor")
    deadline = time.time() + 30
    while time.time() < deadline and p.restarts("monitor") == restarts:
        time.sleep(0.5)
    if not p.wait_status(MONITOR_PORT, "/ready", 200, timeout=30):
        problems.append("monitor not ready after a restart")
    restored = gauge_sum(p.http(MONITOR_PORT, "/metrics")[1], "isp_monitor_history_restored_alerts")
    if restored < 1:
        problems.append(f"monitor restored {restored} alerts")
    # The restart is announced (spec section 3.2).
    if not p.wait_mail(lambda m: started() > starts_before, timeout=30):
        problems.append(f"no 'isp-monitor started' email after the restart ({starts_before} before)")
    time.sleep(6)
    again = p.history("unknown_sender_seen").get("fired", 0)
    if again != fired:
        problems.append(f"monitor announced again after a restart: fired {fired} -> {again}")
    return problems


def check_endpoints(p, report):
    """Step 1.10a: /metrics, /health and /ready answer on every service, and the counters moved."""
    problems = []
    ports = [FORWARD_PORT, WORKER_PORT] + [WRITER_PORT + shard for shard in range(SHARDS)] + [SEARCH_PORT]
    for port in ports:
        for path, want in (("/health", 200), ("/ready", 200), ("/metrics", 200), ("/nope", 404)):
            status, _ = p.http(port, path)
            if status != want:
                problems.append(f"{port}{path}={status}")
        text = p.http(port, "/metrics")[1]
        for name in REQUIRED_METRICS[port if port in REQUIRED_METRICS else WRITER_PORT]:
            if name not in text:
                problems.append(f"{port} lacks {name}")
    # Step 1.10b1: isp-monitor answers, and sees every service up and ready.
    for path in ("/health", "/ready", "/metrics"):
        status, _ = p.http(MONITOR_PORT, path)
        if status != 200:
            problems.append(f"monitor{path}={status}")
    for target in MONITOR_TARGETS:
        for name in ("isp_monitor_target_up", "isp_monitor_target_ready"):
            if not p.wait_monitor(name, target, 1, timeout=10):
                problems.append(f"monitor {name} {target}={p.monitor_value(name, target)}")
    if "isp_monitor_disk_used_percent{mount=\"/data/parquet\"}" not in p.http(MONITOR_PORT, "/metrics")[1]:
        problems.append("monitor lacks the /data/parquet disk")
    # Step 1.10b2a: the rules run. The unknown sender's lines match UnknownSenderSeen; every service is ready,
    # so PipelineDown matches nothing; and no rule lacks its data.
    if not p.wait_rule("unknown_sender_seen", lambda n: n >= 1, timeout=10):
        problems.append(f"monitor unknown_sender_seen={p.rule_matches('unknown_sender_seen')}")
    if p.rule_matches("pipeline_down") != 0:
        problems.append(f"monitor pipeline_down={p.rule_matches('pipeline_down')}")
    missing = gauge_sum(p.http(MONITOR_PORT, "/metrics")[1], "isp_monitor_rule_data_missing")
    if missing:
        problems.append(f"monitor rules without data={missing}")
    # Step 1.10b2b1: UnknownSenderSeen waits 0 s, so it fires; no PipelineDown alert is left firing.
    if not p.wait_firing("unknown_sender_seen", lambda n: n >= 1, timeout=10):
        problems.append(f"monitor firing unknown_sender_seen={p.firing('unknown_sender_seen')}")
    if not p.wait_firing("pipeline_down", lambda n: n == 0, timeout=15):
        problems.append(f"monitor firing pipeline_down={p.firing('pipeline_down')}")
    forward = p.http(FORWARD_PORT, "/metrics")[1]
    worker = p.http(WORKER_PORT, "/metrics")[1]
    # Part B2 (ADR 0033): every record is counted under one vendor, so the per-vendor counts add up to the totals.
    # The run is finished, so no commit moves the counters between the two readings.
    for outcome, total in (("event", "isp_worker_events_total"), ("quarantined", "isp_worker_quarantined_total")):
        per_vendor = gauge_sum(worker, "isp_worker_vendor_records_total", f'outcome="{outcome}"')
        if per_vendor != gauge_sum(worker, total) or (outcome == "event" and not per_vendor):
            problems.append(f"worker {outcome} per vendor {per_vendor} != {total} {gauge_sum(worker, total)}")
    writers = [p.http(WRITER_PORT + shard, "/metrics")[1] for shard in range(SHARDS)]
    raw = report["raw_records"]
    moved = {
        "forward_lines_received": gauge_sum(forward, "isp_forward_lines_received_total"),
        "forward_bytes_produced": gauge_sum(forward, "isp_forward_bytes_produced_total"),
        "worker_records": gauge_sum(worker, "isp_worker_records_total"),
        "worker_bytes_produced": gauge_sum(worker, "isp_worker_bytes_produced_total"),
        "device_lines_received": gauge_sum(worker, "isp_device_lines_total", 'stage="received"'),
        "writer_rows_committed": sum(gauge_sum(w, "isp_writer_rows_committed_total") for w in writers),
        "writer_segments_published": sum(gauge_sum(w, "isp_writer_segments_published_total") for w in writers),
        "writer_disk_free_bytes": min(gauge_sum(w, "isp_writer_disk_free_bytes") for w in writers),
    }
    expected = {"forward_lines_received": moved["forward_lines_received"] >= raw,
                "forward_bytes_produced": moved["forward_bytes_produced"] > 0,
                "worker_records": moved["worker_records"] == raw,
                "worker_bytes_produced": moved["worker_bytes_produced"] > 0,
                "device_lines_received": moved["device_lines_received"] == raw,
                "writer_rows_committed": moved["writer_rows_committed"] == report["parsed"],
                "writer_segments_published": moved["writer_segments_published"] >= report["segments"],
                "writer_disk_free_bytes": moved["writer_disk_free_bytes"] > 0}
    problems += [f"{name}={moved[name]}" for name, good in expected.items() if not good]
    # Lag comes from librdkafka statistics every 5 seconds, so allow it to catch up. normalized.events is
    # written in transactions: each partition ends in a commit marker that no reader receives, so a
    # caught-up writer shows at most 1 per partition it owns. raw.syslog has no markers.
    owned = PARTITIONS // SHARDS
    deadline = time.time() + 20
    lags = None
    while time.time() < deadline:
        lags = [gauge_sum(p.http(port, "/metrics")[1], name) for port, name in
                [(WORKER_PORT, "isp_worker_consumer_lag_records")]
                + [(WRITER_PORT + s, "isp_writer_consumer_lag_records") for s in range(SHARDS)]]
        if lags[0] == 0 and all(lag <= owned for lag in lags[1:]):
            break
        time.sleep(1)
    if lags is None or lags[0] != 0 or any(lag > owned for lag in lags[1:]):
        problems.append(f"lag after drain={lags}")
    return problems, {k: int(v) for k, v in moved.items()}


def check_search(p):
    """Part 2.3b3: isp-search runs beside the pipeline. Once the data is final, two whole scrub cycles confirm every
    searchable segment the writers published, against the catalog's SHA-256, with no failure of any kind; nothing
    is marked changed; and no lookup ran, so no answer is counted."""
    problems = []
    searchable = int(p.sql("SELECT count(*) FROM isp_catalog.searchable_segments") or 0)
    start = p.http(SEARCH_PORT, "/metrics")[1]
    cycles_before = gauge_sum(start, "isp_search_scrub_cycles_total")
    confirmed_before = gauge_sum(start, "isp_search_scrub_segments_confirmed_total")
    text = start
    deadline = time.time() + 120
    while time.time() < deadline:
        text = p.http(SEARCH_PORT, "/metrics")[1]
        if gauge_sum(text, "isp_search_scrub_cycles_total") >= cycles_before + 2:
            break
        time.sleep(1)
    seen = {"searchable_segments": searchable,
            "scrub_cycles": int(gauge_sum(text, "isp_search_scrub_cycles_total") - cycles_before),
            "scrub_confirmed": int(gauge_sum(text, "isp_search_scrub_segments_confirmed_total") - confirmed_before),
            "scrub_failures": int(gauge_sum(text, "isp_search_scrub_failures_total")),
            "segments_changed": int(gauge_sum(text, "isp_search_segments_changed")),
            "answers": int(gauge_sum(text, "isp_search_answers_total"))}
    if seen["scrub_cycles"] < 2:
        problems.append(f"search scrub cycles={seen['scrub_cycles']}")
    # A whole cycle confirms each searchable segment once; two cycles' worth includes at least one whole one.
    if searchable == 0 or seen["scrub_confirmed"] < searchable:
        problems.append(f"search scrub confirmed {seen['scrub_confirmed']} of {searchable}")
    for name in ("scrub_failures", "segments_changed", "answers"):
        if seen[name]:
            problems.append(f"search {name}={seen[name]}")
    return problems, seen


# Part 2.3c2: isp-search-oracle. The catalog goes to the collector's memory-only /data, so a real sample's never
# leaves memory. The client runs as search.allowed_uids' uid with root's group, which owns the socket in this stack
# (isp-search-clients in production); isp-search never allows root.
ORACLE_CATALOG = "/data/oracle/catalog.tsv"
ORACLE_UID = 985


# isp-replay synth stamps every line with this RFC 3164 date and hour (no year).
SYNTH_STAMP = "Nov 19 00:"


def fresh_synth(p):
    """Part 2.3c2: the synth's fixed date is now weeks behind the receive time, beyond the 1-day late window, so
    monitor-mode admission flags every row (ADMISSION_WOULD_QUARANTINE) and search rightly returns none of them.
    For the scenarios that check search, the lines are moved to the hour two hours before now in the routers' own
    zone, as the BNG fixtures are moved to the run's clock: late arrivals, not admission failures."""
    zones = set(re.findall(r"^\s+timezone: (\S+)", (p.cfg / "devices.yaml").read_text(), re.M))
    if len(zones) != 1:
        raise e.Failure(f"fresh_synth needs one router time zone, found {sorted(zones)}")
    base = datetime.datetime.now(zoneinfo.ZoneInfo(zones.pop())) - datetime.timedelta(hours=2)
    months = "Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec".split()
    stamp = f"{months[base.month - 1]} {base.day:>2} {base.hour:02}:"
    e.shell(p.stack.sender, f"find /work/synth -name '*.log' -exec sed -i 's/^{SYNTH_STAMP}/{stamp}/' {{}} +")
    left = int(e.shell(p.stack.sender, f"cat $(find /work/synth -name '*.log') | grep -c '^{SYNTH_STAMP}' || true")[1]
               .strip() or 0)
    if left:
        raise e.Failure(f"fresh_synth left {left} lines with the old date")


def put_large_text(container, path, text, piece=48 * 1024):
    """put_text in pieces: one shell argument may hold at most 128 KiB."""
    e.shell(container, f"mkdir -p \"$(dirname {path})\"; : > {path}")
    for start in range(0, len(text), piece):
        encoded = base64.b64encode(text[start:start + piece].encode()).decode()
        e.shell(container, f"printf %s {encoded} | base64 -d >> {path}")


def unmet(report, need):
    """The checks in `need` (group/outcome) that no lookup of the oracle's report passed."""
    checks = report.get("checks", {})
    return [f"oracle: no lookup met {name}" for name in need
            if not checks.get(name.split("/")[0], {}).get(name.split("/")[1], {}).get("passed")]


def check_oracle(p, need=(), lookups=200, seed=1, counts_only=False):
    """Part 2.3c2: isp-search over its socket against a brute-force scan of the same files. Every answer must equal
    the oracle's; each sampled row and session record must be found by its own lookup unless search must leave it out;
    a row on a window bound is found and one nanosecond outside it is not; repeated identical lines come back as
    separate rows; a lookup naming the self-test tenant is refused. `need` names checks this scenario must have met
    (group/outcome, from the report's "checks"). With counts_only, nothing but counts leaves the containers."""
    code, catalog = e.execute(p.postgres, ["psql", "-U", ADMIN, "-d", DATABASE, "-At", "-F", "\t", "-c",
                                           "SELECT relative_path, status, tenant_id, is_late FROM isp_catalog.segments"],
                              streams=(1,), check=False)
    if code != 0:
        return ["oracle: the catalog could not be read"], {}
    put_large_text(p.collector, ORACLE_CATALOG, catalog)
    config = (p.cfg / "pipeline.yaml").read_text()
    section = config[config.index("\nsearch:"):]

    def setting(name):
        """One of isp-search's own settings, so the oracle assumes exactly what the service runs with."""
        return re.search(rf"^  {name}: (\d+)", section, re.M).group(1)

    before = gauge_sum(p.http(SEARCH_PORT, "/metrics")[1], "isp_search_answers_total")
    command = ["/isp/isp-search-oracle", "check", "--data", "/data/parquet", "--catalog", ORACLE_CATALOG,
               "--socket", SEARCH_SOCKET, "--client-uid", str(ORACLE_UID), "--client-gid", "0",
               "--lookups", str(lookups), "--seed", str(seed),
               "--default-tolerance-seconds", setting("default_tolerance_seconds"),
               "--max-tolerance-seconds", setting("max_tolerance_seconds"),
               "--max-session-hours", setting("max_session_hours")] + (["--counts-only"] if counts_only else [])
    code, output = e.execute(p.collector, command, check=False, timeout=1800)
    lines = output.strip().splitlines()
    report = next((json.loads(line) for line in reversed(lines) if line.startswith("{")), None)
    if report is None:
        return [f"oracle: no report (exit {code})"], {}
    problems = []
    if code != 0 or not report.get("passed"):
        problems.append("oracle: " + json.dumps({k: report.get(k) for k in (
            "error", "lookups", "answers_equal", "differences", "statuses_other_than_200", "undecodable_answers",
            "oracle_disagrees_with_plan", "self_test_tenant_refused")}))
        if not counts_only:
            problems.append("oracle details: " + "\n".join(line for line in lines if not line.startswith("{"))[:4000])
    problems += unmet(report, need)
    answers = gauge_sum(p.http(SEARCH_PORT, "/metrics")[1], "isp_search_answers_total") - before
    if report.get("passed") and answers != report.get("lookups"):
        problems.append(f"oracle: isp_search_answers_total rose by {answers}, not {report.get('lookups')}")
    return problems, report


def kill_worker(p, kills=3):
    """Repeated SIGKILL while transactions are running."""
    committed = 0
    for _ in range(kills):
        committed += p.worker_counter("records")
        p.kill9("worker")
        time.sleep(3)   # the restart loop starts it again, as systemd does
    return {"kills": kills, "committed_before_kills": committed}


def check_worker(p, report, extra):
    # The last process must resume after what was committed, and must not start again from zero.
    last = p.worker_counter("records")
    total = report["raw_records"]
    # The monitor must read the restarted worker's lower counters as restarts, not as anything else.
    restarts = gauge_sum(p.http(MONITOR_PORT, "/metrics")[1], "isp_monitor_counter_restarts_total")
    good = 0 < extra["committed_before_kills"] < total and 0 < last <= total - extra["committed_before_kills"]
    return good and restarts > 0, {"records_after_last_restart": last, "monitor_counter_restarts": int(restarts)}


WRITER_KILL_CONFIG = (("max_batch_events: 50000", "max_batch_events: 1000"),
                      ("checkpoint_seconds: 3", "checkpoint_seconds: 20"))


def kill_writer(p):
    """Row groups are written often and checkpoints are rare, so a Parquet file is open at the kill."""
    open_files = int(e.shell(p.collector, "ls /data/parquet/.inprogress 2>/dev/null | grep -c parquet.tmp")[1].strip() or 0)
    p.kill9("writer0")
    p.kill9("writer1")
    time.sleep(4)   # the restart loop starts them again, as systemd does
    return {"open_files_at_kill": open_files, "temp_files_moved_aside": p.writer_counter("superseded_temp_files")}


def check_writer(p, _report, extra):
    # Part 2.3c2: after the crash and the replay, every answer still equals the scan (the moved-aside files included),
    # so each replayed row is returned once.
    oracle_problems, oracle = check_oracle(p, need=("own_rows/found",))
    moved = extra["open_files_at_kill"] > 0 and extra["temp_files_moved_aside"] >= extra["open_files_at_kill"]
    return moved and not oracle_problems, {"oracle_problems": oracle_problems, "oracle": oracle}


def receiver_kill(p):
    e.crash_receiver(p.stack)
    p.stack.wait_for_port(5514)


def check_receiver(p, _report, _extra):
    text = p.stack.metrics()
    return True, {"ids_recovered_by_receiver": e.counter(text, "isp_forward_ids_recovered_total"),
                  "retries_suppressed": e.counter(text, "isp_forward_retries_suppressed_total")}


# Step 1.12c: a broker that answers is not yet a broker whose coordinators have loaded. The worker needs both the
# group coordinator (its committed offsets) and the transaction coordinator (init_transactions).
COORDINATOR_PROBES = {
    "group": ["/opt/kafka/bin/kafka-consumer-groups.sh", "--bootstrap-server", e.KAFKA_LOCAL, "--describe",
              "--group", "parser-workers"],
    "transaction": ["/opt/kafka/bin/kafka-transactions.sh", "--bootstrap-server", e.KAFKA_LOCAL, "describe",
                    "--transactional-id", "isp-worker-worker-1"],
}


def kafka_tool(p, tool, *args):
    return e.execute(p.stack.kafka, [f"/opt/kafka/bin/{tool}", "--bootstrap-server", e.KAFKA_LOCAL, *args],
                     check=False, timeout=90)[1].strip().splitlines()


def kafka_transactions(p):
    """The transactions Kafka holds open, the worker's own, and any it no longer tracks (hanging)."""
    return {"list": kafka_tool(p, "kafka-transactions.sh", "list")[-12:],
            "worker": kafka_tool(p, "kafka-transactions.sh", "describe", "--transactional-id", "isp-worker-worker-1"),
            "hanging": kafka_tool(p, "kafka-transactions.sh", "find-hanging", "--broker-id", "1")[-12:]}


def group_offsets(p):
    return kafka_tool(p, "kafka-consumer-groups.sh", "--describe", "--group", "parser-workers", "--offsets")[-14:]


# Investigation only (owner, 2 Dec 2026): with ISP_E2E_KILL_ON_STALL=1, three worker session failures after Kafka
# answered count as the stall. Kafka's transaction state is recorded, then the worker process is killed, to tell
# the client's state from the broker's: if the new process recovers, the state that blocked was the client's.
KILL_ON_STALL = os.environ.get("ISP_E2E_KILL_ON_STALL") == "1"
# Investigation only (owner, 2 Dec 2026): with ISP_E2E_STALL_ACTION=abort, the stall's transactions are recorded
# and every hanging one is aborted with Kafka's own command. The worker is left alone, to see if it recovers.
ABORT_ON_STALL = os.environ.get("ISP_E2E_STALL_ACTION") == "abort"
STALL_FAILURES = 3
TOPICS = ["raw.syslog", "normalized.events", "quarantine.events", "__consumer_offsets"]


def offsets_partition(group, partitions=50):
    """The __consumer_offsets partition of a group: Utils.abs(group.hashCode()) % partitions."""
    h = 0
    for ch in group:
        h = (31 * h + ord(ch)) & 0xFFFFFFFF
    h = h - (1 << 32) if h >= 1 << 31 else h
    return (0 if h == -(1 << 31) else abs(h)) % partitions


def hanging_rows(lines):
    """find-hanging rows: topic, partition, producer id, epoch, coordinator epoch, start offset, ..."""
    return [line.split() for line in lines[1:] if len(line.split()) >= 6 and line.split()[1].isdigit()]


def abort_hanging(p, state):
    """Records the stall's transaction state into `state`, all of it before the first abort, then aborts every
    hanging transaction (owner, 2 and 3 Dec 2026). `state` is the shared stall record, so nothing is lost if the
    scenario reads it early; it says "complete" when done."""
    tx = "kafka-transactions.sh"
    state.update({
        "features": kafka_tool(p, "kafka-features.sh", "describe"),
        "broker_settings": [line.strip() for line in kafka_tool(
            p, "kafka-configs.sh", "--describe", "--entity-type", "brokers", "--entity-name", "1", "--all")
            if any(k in line for k in ("group.coordinator", "group.version", "transaction", "offsets.topic",
                                       "group.consumer", "unstable.offset"))][:40],
        "find_hanging_broker": kafka_tool(p, tx, "find-hanging", "--broker-id", "1", "--max-transaction-timeout", "1"),
        "find_hanging_by_topic": {topic: kafka_tool(p, tx, "find-hanging", "--topic", topic,
                                                    "--max-transaction-timeout", "1") for topic in TOPICS},
    })
    partition = offsets_partition("parser-workers")
    state["group_offsets_partition"] = partition
    state["describe_producers"] = kafka_tool(p, tx, "describe-producers", "--topic", "__consumer_offsets",
                                             "--partition", str(partition))
    rows = {(r[0], r[1], r[5]) for r in hanging_rows(state["find_hanging_broker"])}
    for lines in state["find_hanging_by_topic"].values():
        rows |= {(r[0], r[1], r[5]) for r in hanging_rows(lines)}
    state["to_abort"] = [{"topic": t, "partition": pa, "start_offset": s} for t, pa, s in sorted(rows)]
    state["aborted"] = []
    for topic, part, start in sorted(rows):
        out = kafka_tool(p, tx, "abort", "--topic", topic, "--partition", part, "--start-offset", start)
        state["aborted"].append({"topic": topic, "partition": part, "start_offset": start, "output": out[-4:]})
    state["describe_producers_after"] = kafka_tool(p, tx, "describe-producers", "--topic", "__consumer_offsets",
                                                   "--partition", str(partition))


def wait_for_coordinators(p, timeout=300):
    """Seconds until each coordinator answered after the broker did, or None if it did not within `timeout`."""
    started, answered = time.time(), {}
    while time.time() - started < timeout and len(answered) < len(COORDINATOR_PROBES):
        for name, command in COORDINATOR_PROBES.items():
            if name in answered:
                continue
            code, out = e.execute(p.stack.kafka, command, check=False, timeout=90)
            if code == 0 and "Error" not in out and "Exception" not in out:
                answered[name] = round(time.time() - started, 1)
        time.sleep(1)
    return {f"{name}_coordinator_seconds": answered.get(name) for name in COORDINATOR_PROBES}


def kafka_restart(p):
    e.kill(p.stack.kafka)
    progress("Kafka restart: broker killed")
    time.sleep(3)
    down = p.http(FORWARD_PORT, "/ready")[0]
    time.sleep(2)
    e.start(p.stack.kafka)
    p.stack.wait_for_kafka()
    LAST["worker_log_mark"] = int(e.shell(p.collector, f"wc -l < {LOG_DIR}/worker.log", check=False)[1].strip() or 0)
    progress("Kafka restart: broker answering again")
    # Step 1.12c: for two minutes, the longest time each worker thread spent in one Kafka call, and when each of
    # its session failures happened, in seconds after the broker answered.
    samples = LAST["worker_call_samples"] = {}
    failures = LAST["worker_failure_times"] = []
    answered_at = time.time()

    stall = LAST["stall"] = {}

    def sample():
        deadline = time.time() + (360 if KILL_ON_STALL or ABORT_ON_STALL else 120)
        baseline = None
        while time.time() < deadline:
            try:
                text = p.http(WORKER_PORT, "/metrics")[1]
            except Exception:  # noqa: BLE001 - the worker may be restarting
                text = ""
            for m in re.finditer(r'isp_worker_call_seconds\{thread="([^"]*)",call="([^"]*)"\} ([0-9.]+)', text):
                key = f"{m.group(1)}:{m.group(2)}"
                samples[key] = max(samples.get(key, 0.0), float(m.group(3)))
            count = re.search(r"^isp_worker_session_failures_total (\d+)", text, re.M)
            if count and (not failures or failures[-1][1] != int(count.group(1))):
                failures.append((round(time.time() - answered_at, 1), int(count.group(1))))
            if count and baseline is None:
                baseline = int(count.group(1))
            if ABORT_ON_STALL and not stall and count and baseline is not None \
                    and int(count.group(1)) - baseline >= STALL_FAILURES:
                stall["seconds_after_broker_answered"] = round(time.time() - answered_at, 1)
                stall["failures"] = int(count.group(1)) - baseline
                stall["transactions"] = kafka_transactions(p)
                stall["group_offsets"] = group_offsets(p)
                stall["failures_at_abort"] = int(count.group(1))
                abort_hanging(p, stall)
                stall["aborted_after_seconds"] = round(time.time() - answered_at, 1)
                stall["complete"] = True
                progress(f"Kafka restart: STALL after {stall['failures']} failures; aborted {len(stall['aborted'])}")
            if KILL_ON_STALL and not stall and count and baseline is not None \
                    and int(count.group(1)) - baseline >= STALL_FAILURES:
                stall["seconds_after_broker_answered"] = round(time.time() - answered_at, 1)
                stall["failures"] = int(count.group(1)) - baseline
                stall["transactions"] = kafka_transactions(p)
                stall["group_offsets"] = group_offsets(p)
                stall["worker_log"] = e.shell(p.collector, f"tail -n 4 {LOG_DIR}/worker.log | cut -c1-220",
                                              check=False)[1].strip().splitlines()
                e.shell(p.collector, "kill -9 $(cat /run/worker.pid)", check=False)
                stall["worker_killed_after_seconds"] = round(time.time() - answered_at, 1)
                stall["complete"] = True
                progress(f"Kafka restart: STALL after {stall['failures']} failures; worker killed")
            time.sleep(2)

    threading.Thread(target=sample, daemon=True).start()
    coordinators = wait_for_coordinators(p)
    progress(f"Kafka restart: coordinators {coordinators}")
    after = 200 if p.wait_status(FORWARD_PORT, "/ready", 200) else 0
    progress("Kafka restart: forward ready checked")
    return {"forward_ready_while_kafka_down": down, "forward_ready_after": after, **coordinators}


def check_kafka(p, _report, extra):
    # A stall record still being written (investigation hooks only) is waited for, not copied half done.
    deadline = time.time() + 180
    while LAST.get("stall") and not LAST["stall"].get("complete") and time.time() < deadline:
        time.sleep(1)
    good = extra["forward_ready_while_kafka_down"] == 503 and extra["forward_ready_after"] == 200 \
        and extra["group_coordinator_seconds"] is not None and extra["transaction_coordinator_seconds"] is not None
    since = LAST.get("worker_log_mark", 0) + 1
    after = e.shell(p.collector, f"tail -n +{since} {LOG_DIR}/worker.log | cut -c1-220 | tail -n 30",
                    check=False)[1].strip().splitlines()
    return good, {"worker_sessions_replayed": p.worker_counter("session_failures"),
                  "writer_sessions_resumed": p.writer_counter("session_failures"),
                  "worker_watchdog_restarts": p.restarts("worker"),
                  # Step 1.12c: what the worker did after Kafka came back (the watchdog names a hung call).
                  "worker_log_after_restart": after,
                  "worker_longest_calls": dict(LAST.get("worker_call_samples") or {}),
                  "worker_failures_after_broker_answered": list(LAST.get("worker_failure_times") or []),
                  "group_coordinator_seconds": extra["group_coordinator_seconds"],
                  "transaction_coordinator_seconds": extra["transaction_coordinator_seconds"],
                  # A pass with a stall recorded means the restarted worker recovered.
                  **({"stall": dict(LAST["stall"])} if LAST.get("stall") else {}),
                  # With ISP_E2E_STALL_ACTION=abort: the same worker process's failures in total (no restart).
                  "worker_watchdog_or_supervisor_restarts": p.restarts("worker")}


def offsets_totals(p):
    """The worker group's committed offsets and the raw topic's end offsets, each summed over partitions."""
    committed = end = 0
    for line in group_offsets(p)[1:]:
        fields = line.split()
        if len(fields) >= 5 and fields[3].isdigit() and fields[4].isdigit():
            committed += int(fields[3])
            end += int(fields[4])
    return committed, end


def worker_gauge(p, name):
    match = re.search(rf"^{name} ([0-9.]+)", p.scrape(WORKER_PORT), re.M)
    return float(match.group(1)) if match else None


def wait_until_idle(p, lines, quiet_seconds=6, timeout=300):
    """Every line sent so far has an output, and the worker has committed no transaction for `quiet_seconds`."""
    p.stack.settle(quiet_seconds=4, timeout=timeout)
    p.drain(timeout=timeout)
    last, since, deadline = None, time.time(), time.time() + timeout
    while time.time() < deadline:
        batches = p.worker_counter("batches")
        if batches != last:
            last, since = batches, time.time()
        elif time.time() - since >= quiet_seconds:
            return p.worker_counter("records")
        time.sleep(1)
    raise e.Failure("the worker did not become idle")


def scenario_kafka_restart(workspace, lines):
    """kafka-restart (owner, 3 Dec 2026): Kafka is killed hard while NO transaction is open, between two halves of
    the input. It must pass strictly: every line exactly once, no stall."""
    name = "Kafka restart (idle)"
    p = Pipeline(workspace, kafka_persistent=True)
    p.start_services()
    p.stack.synth(lines, repeat_percent=0, minutes=2)
    files = e.shell(p.stack.sender, "find /work/synth -name '*.log' | sort")[1].split()
    if len(files) < 2:
        raise e.Failure("the input has fewer than two minute files")
    first = int(e.shell(p.stack.sender, f"cat {files[0]} | wc -l")[1].strip())
    p.stack.send(inputs=(files[0],))
    progress(f"{name}: first half sent ({first} lines); waiting until the worker is idle")
    records_before = wait_until_idle(p, first)
    progress(f"{name}: idle; injecting the failure")
    extra = kafka_restart(p)
    sent = p.stack.send(inputs=tuple(files[1:]))
    progress(f"{name}: second half sent ({sent['lines']} lines); waiting for the pipeline to drain")
    report, verify = p.finish()
    proved, more = check_kafka(p, report, extra)
    return e.result(name, clean(report, verify) and proved, failure_proved=proved, sent=first + sent["lines"],
                    worker_records_before_kill=records_before, **summary(report, verify), **{**extra, **more})


STALL_SECONDS = 420


def drained_or_stalled(p, timeout=STALL_SECONDS):
    """'drained' once every record has an output and is in a segment; 'stalled' once the worker has failed three
    times on its committed offsets and says so in its gauge. Never aborts anything."""
    deadline = time.time() + timeout
    since = LAST.get("worker_log_mark", 0) + 1
    while time.time() < deadline:
        report = p.reconcile()
        if report["raw_records"] > 0 and report["without_output"] == 0 and report["parsed_not_in_segment"] == 0:
            return "drained"
        failures = int(e.shell(p.collector, f"tail -n +{since} {LOG_DIR}/worker.log | "
                                            "grep -c 'seed: committed_offsets' || true", check=False)[1].strip() or 0)
        gauge = worker_gauge(p, "isp_worker_committed_offsets_failing_seconds") or 0.0
        if failures >= STALL_FAILURES and gauge > 0 and report["parsed_not_in_segment"] == 0:
            return "stalled"
        time.sleep(3)
    raise e.Failure("the pipeline neither drained nor showed a detected stall")


def scenario_kafka_crash(workspace, lines):
    """kafka-crash (owner, 3 Dec 2026): Kafka is killed hard mid-stream, so a transaction is usually open. It must
    lose nothing and duplicate nothing. It either drains exactly, or ends in a stall that the worker detects and
    reports (ADR 0021): then every record before the committed offsets has an output, every record without one is
    still in raw.syslog after them, and no record has two outputs. Kafka's transaction abort is never used."""
    name = "Kafka crash mid-transaction"
    p = Pipeline(workspace, kafka_persistent=True)
    p.start_services()
    p.stack.synth(lines, repeat_percent=0)
    thread, holder = e.background_send(p.stack, e.interruption_rate(lines))
    time.sleep(6)
    progress(f"{name}: injecting the failure")
    extra = kafka_restart(p)
    thread.join()
    if "report" not in holder:
        raise e.Failure("sender failed")
    sent = holder["report"]["lines"]
    progress(f"{name}: waiting for the forward to settle")
    p.stack.settle(quiet_seconds=8, timeout=600)
    outcome = drained_or_stalled(p)
    progress(f"{name}: {outcome}")
    if outcome == "drained":
        report, verify = p.finish()
        proved, more = check_kafka(p, report, extra)
        return e.result(name, clean(report, verify) and proved, failure_proved=proved, sent=sent, stall=False,
                        **summary(report, verify), **{**extra, **more})
    report = p.reconcile(archive=True)
    verify = p.verify_raw()
    committed, end = offsets_totals(p)
    raw = report["raw_records"]
    with_output = report["parsed"] + report["quarantined"]
    log = e.shell(p.collector, f"tail -n 3 {LOG_DIR}/worker.log | cut -c1-220", check=False)[1].strip().splitlines()
    accounting = {
        "committed_offsets": committed,
        "raw_end_offsets": end,
        "waiting_after_committed_offsets": raw - committed,
        # The transaction cut by the kill: its output is visible, its offsets are not (ADR 0021).
        "outputs_past_committed_offsets": with_output - committed,
        "without_output": report["without_output"],
        "committed_offsets_failing_seconds": worker_gauge(p, "isp_worker_committed_offsets_failing_seconds"),
        "worker_log": log,
    }
    no_loss = (end == raw == sent == report["archive_lines"] and report["counted_discards"] == 0
               and report["extra_lines"] == 0 and with_output >= committed
               and report["without_output"] <= raw - committed)
    no_copies = report["with_multiple_outputs"] == 0 and report["parsed_in_multiple_rows"] == 0 \
        and report["parsed_not_in_segment"] == 0
    detected = (accounting["committed_offsets_failing_seconds"] or 0) > 0 \
        and any("seed: committed_offsets" in line for line in log)
    passed = no_loss and no_copies and detected and verify["passed"]
    return e.result(name, passed, failure_proved=True, sent=sent, stall=True, no_loss=no_loss, no_copies=no_copies,
                    stall_detected=detected, **accounting, **summary(report, verify), **extra)


def postgres_down(p):
    messages_before = gauge_sum(p.http(MONITOR_PORT, "/metrics")[1], "isp_monitor_messages_total")
    e.api("POST", f"/containers/{p.postgres}/stop?t=2", allow=(304,), timeout=30)
    time.sleep(10)
    committed_while_down = p.writer_counter("rows_committed")
    not_ready = [p.http(WRITER_PORT + shard, "/ready")[0] for shard in range(SHARDS)]
    monitor_saw = all(p.wait_monitor("isp_monitor_target_ready", f"isp-segment-writer@{shard}", 0, timeout=4)
                      for shard in range(SHARDS))
    # Step 1.10b2a: the PipelineDown rule matches each writer that is not ready.
    rule_saw = p.wait_rule("pipeline_down", lambda n: n >= SHARDS, timeout=6)
    # Step 1.10b2b1: after for_seconds (4 s in this test), it fires for each writer.
    fired = p.wait_firing("pipeline_down", lambda n: n >= SHARDS, timeout=10)
    # Step 1.10b2b2: the writers' PipelineDown alerts are grouped into messages that are due.
    messages = gauge_sum(p.http(MONITOR_PORT, "/metrics")[1], "isp_monitor_messages_total") - messages_before
    time.sleep(4)
    frozen = p.writer_counter("rows_committed") == committed_while_down
    e.start(p.postgres)
    p.wait_for_postgres()
    back = all(p.wait_status(WRITER_PORT + shard, "/ready", 200) for shard in range(SHARDS))
    monitor_back = all(p.wait_monitor("isp_monitor_target_ready", f"isp-segment-writer@{shard}", 1)
                       for shard in range(SHARDS))
    rule_back = p.wait_rule("pipeline_down", lambda n: n == 0)
    resolved = p.wait_firing("pipeline_down", lambda n: n == 0, timeout=30)
    # Step 1.10b3a: what fired while PostgreSQL was down waited in the queue, and is written now.
    stored = p.wait_history("pipeline_down", lambda rows: rows.get("fired", 0) >= SHARDS
                            and rows.get("resolved", 0) >= SHARDS, timeout=60)
    return {"no_commit_while_down": frozen, "writer_ready_while_down": not_ready, "writer_ready_after": back,
            "monitor_saw_not_ready": monitor_saw, "monitor_saw_ready_again": monitor_back,
            "pipeline_down_matched": rule_saw, "pipeline_down_cleared": rule_back,
            "pipeline_down_fired": fired, "pipeline_down_resolved": resolved,
            "pipeline_down_messages_due": messages, "pipeline_down_history": p.history("pipeline_down"),
            "history_written_after_outage": stored}


def check_postgres(p, _report, extra):
    failed = p.writer_counter("session_failures")
    superseded = p.writer_counter("superseded_segments")
    ready_flips = all(status == 503 for status in extra["writer_ready_while_down"]) and extra["writer_ready_after"] \
        and extra["monitor_saw_not_ready"] and extra["monitor_saw_ready_again"] \
        and extra["pipeline_down_matched"] and extra["pipeline_down_cleared"] \
        and extra["pipeline_down_fired"] and extra["pipeline_down_resolved"] \
        and 1 <= extra["pipeline_down_messages_due"] <= SHARDS and extra["history_written_after_outage"]
    return extra["no_commit_while_down"] and failed > 0 and ready_flips, \
        {"writer_sessions_resumed": failed, "uncommitted_segments_moved_aside": superseded}


def rebalance(p):
    p.start_worker(SECOND_CONFIG, "worker2")
    time.sleep(4)
    before = p.worker_counter("records", SECOND_WORKER_PORT)
    p.kill9("worker")
    return {"second_worker_records_before_kill": before}


def check_rebalance(p, _report, extra):
    after = p.worker_counter("records", SECOND_WORKER_PORT)
    return after > extra["second_worker_records_before_kill"], {"second_worker_records_after": after}


def scenario_clean(workspace, lines):
    p = Pipeline(workspace)
    p.start_services()
    made = p.stack.synth(lines, repeat_percent=5, unknown_lines=20)
    fresh_synth(p)
    unknown = sum(count for name, count in made["per_router"].items() if not re.fullmatch(r"EXAMPLE-R\d+", name))
    sent = p.stack.send()
    report, verify = p.finish()
    exact = report["quarantine_by_reason"].get("UNKNOWN_DEVICE", 0) == unknown
    endpoint_problems, moved = check_endpoints(p, report)
    endpoint_problems += check_operator_commands(p)
    endpoint_problems += check_reload(p)
    endpoint_problems += check_monitor_restart(p)
    sample_problems, samples = check_samples(p)
    endpoint_problems += sample_problems
    search_problems, search = check_search(p)
    endpoint_problems += search_problems
    oracle_problems, oracle = check_oracle(p, need=("own_rows/found", "bounds/on_the_bound", "bounds/one_ns_outside",
                                                    "repeated_lines/all_returned", "random/compared"))
    endpoint_problems += oracle_problems
    # A clean stop: SIGTERM, the last checkpoint commits, and nothing changes afterwards.
    started = time.time()
    for name in ("worker", "writer0", "writer1"):
        p.stop(name)
    stop_seconds = round(time.time() - started, 1)
    after = p.reconcile()
    stopped_clean = after["unexplained"] == 0 and after["segment_rows"] == report["segment_rows"]
    return e.result("clean run", clean(report, verify) and exact and unknown > 0 and stopped_clean
                    and not endpoint_problems, endpoint_problems=endpoint_problems, counters=moved,
                    sent=sent["lines"], unknown_sender_lines=unknown, graceful_stop_seconds=stop_seconds,
                    monitor_samples=samples, search=search, oracle=oracle,
                    **p.column_costs(), **summary(report, verify))


def scenario_device_silent(workspace, _lines):
    """Step 1.10b4a: devices that stop sending give one grouped DeviceSilent email, and one resolved email when
    they send again. The monitor's copy of the inventory sets a 1-minute threshold."""
    p = Pipeline(workspace)
    p.start_worker()
    p.start_writers()
    p.start_store()
    p.start_monitor(inventory="/cfg/devices-monitor.yaml")
    p.stack.synth(2000, repeat_percent=0)
    p.stack.send()
    started = time.time()
    fired = p.wait_mail(lambda m: m["subject"].startswith("[") and "DeviceSilent" in m["subject"]
                        and "RESOLVED" not in m["subject"], timeout=180)
    silent_after = round(time.time() - started)
    devices = [line for line in (fired[0]["body"].splitlines() if fired else []) if line.startswith("- dev-")]
    p.stack.synth(2000, repeat_percent=0, seed=2)
    p.stack.send()
    resolved = p.wait_mail(lambda m: m["subject"].startswith("[RESOLVED] DeviceSilent"), timeout=120)
    time.sleep(6)
    mails = p.mails()
    device_mails = [m for m in mails if "DeviceSilent" in m["subject"]]
    firing = [m for m in device_mails if "RESOLVED" not in m["subject"]]
    resolved_devices = sum(len([l for l in m["body"].splitlines() if l.startswith("- dev-")])
                           for m in device_mails if "RESOLVED" in m["subject"])
    recipients_ok = all("noc@isp.example" in (m["to"] or "") for m in device_mails)
    passed = len(firing) == 1 and len(devices) >= 2 and resolved and resolved_devices == len(devices) \
        and recipients_ok
    return e.result("device silent: one email, then resolved", passed,
                    silent_email_after_seconds=silent_after, devices_in_one_email=len(devices),
                    firing_emails=len(firing), resolved_devices=resolved_devices, recipients_ok=recipients_ok,
                    subjects=[m["subject"] for m in device_mails][:6],
                    emails_in_total=len(mails), email_sent=gauge_sum(p.http(MONITOR_PORT, "/metrics")[1],
                                                                     "isp_monitor_email_sent_total"))


def scenario_quarantine_store(workspace, lines):
    """Step 1.10c2 (ADR 0023): every quarantined record reaches the durable store exactly once, even when
    the store is killed mid-write, and it stays there after Kafka has dropped the topic's records."""
    p = Pipeline(workspace)
    p.start_services()
    p.stack.synth(lines, repeat_percent=0, unknown_lines=500)
    thread, holder = e.background_send(p.stack, e.interruption_rate(lines))
    time.sleep(4)
    progress("quarantine store: killed mid-write")
    p.kill9("qstore")
    thread.join()
    if "report" not in holder:
        raise e.Failure("sender failed")
    report, verify = p.finish()
    expected = report["quarantined"] + report["writer_quarantined"]
    stored_once = p.wait_stored(expected)
    stored_before = p.stored()
    reasons = p.sql("SELECT string_agg(reason || '=' || n, ',' ORDER BY reason) FROM "
                    "(SELECT reason, count(*) n FROM isp_catalog.quarantined_records GROUP BY reason) r")
    # Kafka retention expiry, simulated: every record of quarantine.events is deleted.
    progress("quarantine store: deleting the topic's records")
    offsets = {"version": 1, "partitions": [{"topic": "quarantine.events", "partition": n, "offset": -1}
                                            for n in range(PARTITIONS)]}
    e.put_text(p.stack.kafka, "/tmp/delete-records.json", json.dumps(offsets))
    code, text = e.execute(p.stack.kafka, ["/opt/kafka/bin/kafka-delete-records.sh", "--bootstrap-server",
                                           e.KAFKA_LOCAL, "--offset-json-file", "/tmp/delete-records.json"],
                           check=False)
    # Step 1.10c3: reconciliation counts the store, so the archive still adds up without the topic.
    after = p.reconcile(archive=True)
    left_in_kafka = after["quarantined"] - after["quarantine_only_in_store"]
    archive_still_adds_up = after.get("archive_unexplained") == 0 and \
        after["quarantine_only_in_store"] == report["quarantined"] + report["writer_quarantined"]
    # The admin listing and a sample export, with an admin login. Counts only reach the report.
    admin = ["--config", CONFIG, "--user", ADMIN, "--password-file", PASSWORD_FILE]
    code_list, listing = e.execute(p.collector, ["/isp/isp-catalog", "quarantine-list", *admin], check=False)
    listed = re.search(r"^quarantine records=(\d+)", listing, re.M)
    listing_ok = code_list == 0 and listed is not None and int(listed.group(1)) == expected
    code_export, exported = e.execute(p.collector, ["/isp/isp-catalog", "quarantine-export", *admin, "--reason",
                                                    "UNKNOWN_DEVICE", "--limit", "25", "--out", "/run/sample.jsonl"],
                                      check=False)
    sample = e.shell(p.collector, "wc -l < /run/sample.jsonl; stat -c %a /run/sample.jsonl", check=False)[1].split()
    export_ok = code_export == 0 and sample[:2] == ["25", "600"]
    # D-40: a caught-up writer must also survive its topic's retention expiry. Its committed offset is past the
    # last commit marker, so a restart finds it valid and does not stop.
    offsets["partitions"] = [{"topic": "normalized.events", "partition": n, "offset": -1} for n in range(PARTITIONS)]
    time.sleep(8)  # at least two writer checkpoints, so the offsets past the markers are committed
    e.put_text(p.stack.kafka, "/tmp/delete-normalized.json", json.dumps(offsets))
    e.execute(p.stack.kafka, ["/opt/kafka/bin/kafka-delete-records.sh", "--bootstrap-server", e.KAFKA_LOCAL,
                              "--offset-json-file", "/tmp/delete-normalized.json"], check=False)
    p.kill9("writer0")
    writer_back = p.wait_status(WRITER_PORT, "/ready", 200, timeout=60)
    time.sleep(10)
    # A new process: any failed session since its start would show here.
    writer_survives_expiry = writer_back and \
        e.counter(p.scrape(WRITER_PORT), "isp_writer_session_failures_total") == 0
    # The store restarts after the expiry, resumes at its committed offsets and still holds every record.
    p.kill9("qstore")
    restarted = p.wait_status(STORE_PORT, "/ready", 200, timeout=60)
    time.sleep(5)
    stored_after = p.stored()
    files = p.sql("SELECT string_agg(relative_path || ' ' || sha256, ';') FROM isp_catalog.quarantine_files")
    checks = [f"sha256sum /data/quarantine/{path} | grep -q '^{digest} '" for path, digest in
              (item.split(" ") for item in files.split(";") if " " in item)]
    files_intact = bool(checks) and e.shell(p.collector, " && ".join(checks), check=False)[0] == 0
    good = clean(report, verify) and stored_once and code == 0 and left_in_kafka == 0 and restarted \
        and stored_after == stored_before == expected and files_intact and expected > 0 \
        and archive_still_adds_up and listing_ok and export_ok and writer_survives_expiry \
        and p.store_counter("session_failures") == 0
    return e.result("quarantine store", good, quarantine_records=expected, stored=stored_before, by_reason=reasons,
                    deleted_from_kafka=code == 0, left_in_kafka=left_in_kafka, stored_after_expiry=stored_after,
                    files=len(checks), files_intact=files_intact, repeats=p.store_counter("repeats"),
                    archive_unexplained_after_expiry=after.get("archive_unexplained"),
                    writer_survives_expiry=writer_survives_expiry,
                    counted_from_store=after["quarantine_only_in_store"], admin_listing_ok=listing_ok,
                    sample_export_ok=export_ok,
                    superseded_files=p.store_counter("superseded_files"),
                    store_session_failures=p.store_counter("session_failures"),
                    store_failure_reasons=e.shell(p.collector, f"grep -o 'after: .*' {LOG_DIR}/qstore.log | "
                                                  "cut -c1-120 | sort | uniq -c | head -5", check=False)[1].strip(),
                    **summary(report, verify))


def with_unknown_router(inventory):
    """The test inventory plus a device for the synthetic unknown router, as an operator's fix would add."""
    start = inventory.index("  - device_id: dev-e2e-r1")
    end = inventory.index("  - device_id:", start + 10)
    block = inventory[start:end].rstrip() + "\n"
    for old, new in (("device_id: dev-e2e-r1", "device_id: dev-e2e-unknown"),
                     ("hostname: EXAMPLE-R1", "hostname: EXAMPLE-UNKNOWN"),
                     ("display_name: E2E router 1", "display_name: E2E router found in quarantine"),
                     ("source_addresses: [192.0.2.101]", f"source_addresses: [{e.UNKNOWN_IP}]"),
                     ("reported_name: EXAMPLE-R1", "reported_name: EXAMPLE-UNKNOWN")):
        if old not in block:
            raise e.Failure(f"the test inventory no longer contains {old}")
        block = block.replace(old, new, 1)
    fixed = inventory.replace("config_version: 1\n", "config_version: 2\n", 1)
    return fixed.rstrip() + "\n\n" + block


def scenario_quarantine_replay(workspace, lines):
    """Step 1.10c4 (ADR 0023): stored originals go back through the worker after an inventory fix. Each line
    ends exactly once: back in quarantine before the fix, in Parquet after it, also across a crash between
    writing to Kafka and recording it."""
    inventory_path = workspace.cfg / "devices.yaml"
    original = inventory_path.read_text()
    try:
        p = Pipeline(workspace)
        p.start_services()
        p.stack.synth(lines, repeat_percent=0, unknown_lines=300)
        p.stack.send()
        report, verify = p.finish()
        quarantined = report["quarantined"]
        stored = p.wait_stored(quarantined)
        replay = ["/isp/isp-segment-writer", "quarantine-replay", "--config", CONFIG, "--reason", "UNKNOWN_DEVICE",
                  "--actor", "e2e"]

        def run(*more):
            code, text = e.execute(p.collector, replay + list(more), check=False)
            try:
                return code, json.loads(text)
            except ValueError:
                return code, {"error": text.strip()[-300:]}

        # Before any fix: the replayed lines come back to quarantine with their current reason.
        progress("quarantine replay: 50 before the fix")
        code_before, before = run("--limit", "50")
        p.drain()
        back_in_quarantine = p.wait_stored(quarantined + 50)
        # The fix: the router is added to the inventory, and the worker picks it up.
        progress("quarantine replay: fixing the inventory")
        inventory_path.write_text(with_unknown_router(original))
        inventory_path.chmod(0o644)
        deadline = time.time() + 90
        reloaded = False
        while time.time() < deadline and not reloaded:
            time.sleep(2)
            reloaded = e.shell(p.collector, f"grep -q 'inventory reloaded' {LOG_DIR}/worker.log", check=False)[0] == 0
        # A replay that stops after Kafka has the lines and before they are marked sent, as a crash would.
        progress("quarantine replay: crash after sending")
        code_crash, crashed = run("--limit", "100", "--test-crash-after-send")
        progress("quarantine replay: resuming")
        code_resume, resumed = run("--limit", "100000")
        p.drain()
        after = p.reconcile(archive=True)
        exactly_once = after["with_multiple_outputs"] == 0 and after["parsed_in_multiple_rows"] == 0 \
            and after["without_output"] == 0
        all_parsed = after["parsed"] == report["parsed"] + quarantined
        archive_adds_up = after.get("archive_unexplained") == 0 and after.get("extra_lines") == 0
        # ADR 0024: over its archive minutes, every line has one output, and the replayed originals are replaced.
        files = archive_files(p)
        _, ranged = reconcile_range(p, minute_of_file(files[0]), minute_of_file(files[-1], 1))
        range_adds_up = range_ok(ranged, replayed_originals=350, unsent_replay_claims=0)
        good = clean(report, verify) and stored and quarantined == 300 and code_before == 0 and range_adds_up \
            and before.get("sent") == 50 and back_in_quarantine and reloaded and code_crash != 0 \
            and code_resume == 0 and resumed.get("resent") == 100 and resumed.get("claimed") == 200 \
            and after["replayed"] == 350 and exactly_once and all_parsed and archive_adds_up
        return e.result("quarantine replay", good, quarantined_first=quarantined, replayed_before_fix=before.get("sent"),
                        back_in_quarantine=back_in_quarantine, inventory_reloaded=reloaded,
                        crash_run_exit=code_crash, crash_run=crashed.get("error", "")[-160:], resumed=resumed,
                        replayed=after["replayed"], repeated_id_copies=after["repeated_id_copies"],
                        range={k: ranged.get(k) for k in RANGE_KEYS},
                        parsed_before=report["parsed"], parsed_after=after["parsed"],
                        quarantined_after=after["quarantined"], exactly_once=exactly_once,
                        archive_unexplained_after=after.get("archive_unexplained"),
                        extra_lines_after=after.get("extra_lines"), segment_rows_after=after["segment_rows"])
    finally:
        inventory_path.write_text(original)


# Step 1.10e3 (ADR 0024): range reconciliation from the archive, the segments and the quarantine store.
def archive_files(p, root="/archive"):
    """Minute files below `root`, as paths relative to it, in time order."""
    text = e.shell(p.collector, f"cd {root} && ls */*/*/*/*.log 2>/dev/null | sort", check=False)[1]
    return [name for name in text.split() if name.endswith(".log")]


def minute_of_file(name, step=0):
    """`2026/11/28/13/24.log` as `2026-11-28T13:24`, moved by `step` minutes."""
    moment = datetime.datetime.strptime(name, "%Y/%m/%d/%H/%M.log") + datetime.timedelta(minutes=step)
    return moment.strftime("%Y-%m-%dT%H:%M")


def file_lines(p, root, name):
    return int(e.shell(p.collector, f"wc -l < {root}/{name}")[1].strip())


def reconcile_range(p, start, end, root="/archive", require=False):
    """Runs reconcile-range. Returns its exit code and its JSON report (counts only)."""
    arguments = ["/isp/isp-segment-writer", "reconcile-range", "--config", CONFIG, "--from", start, "--to", end,
                 "--archive-root", root, "--rsyslog-stats", f"{LOG_DIR}/rsyslog-stats.log"]
    if require:
        arguments.append("--require-reconciled")
    # stdout only: with --require-reconciled a range that does not reconcile also writes an error line to stderr.
    code, text = e.execute(p.collector, arguments, check=False, streams=(1,))
    if "{" not in text:
        raise e.Failure(f"reconcile-range printed no report (exit {code})")
    return code, json.loads(text[text.index("{"):text.rindex("}") + 1])


def wait_next_minute():
    time.sleep(60 - time.time() % 60 + 2)


def range_ok(report, **expected):
    return report["reconciled"] and report["missing_lines"] == 0 and report["extra_outputs"] == 0 \
        and all(report.get(k) == v for k, v in expected.items())


RANGE_KEYS = ("archive_lines", "parsed", "quarantined", "still_queued", "missing_lines", "extra_outputs",
              "counted_discards", "archive_unexplained", "replayed_originals", "segments_read",
              "segments_without_bounds", "reconciled")


def scenario_range(workspace, lines):
    """Lines over three minutes. A whole range, a partial range, a line written one minute off, a missing and an
    extra output, and the same range after Kafka retention removed every topic's records."""
    p = Pipeline(workspace)
    p.start_services()
    per_batch = max(lines // 3, 1000)
    for batch in range(3):
        if batch:
            wait_next_minute()
        p.stack.synth(per_batch, repeat_percent=0, unknown_lines=10)
        p.stack.send()
    report, verify = p.finish()
    time.sleep(8)  # the store's checkpoint
    files = archive_files(p)
    if len(files) < 2:
        raise e.Failure(f"the lines fell into {len(files)} archive minute files")
    start, end = minute_of_file(files[0]), minute_of_file(files[-1], 1)
    # A statistics sample after the range's end, so its discards are known.
    end_seconds = datetime.datetime.strptime(end, "%Y-%m-%dT%H:%M").replace(tzinfo=datetime.timezone.utc).timestamp()
    time.sleep(max(0.0, end_seconds + 12 - time.time()))
    total = p.stack.archive_lines()
    _, whole = reconcile_range(p, start, end)
    # rsyslog started inside the first minute, so no statistics sample precedes the range: its discards are
    # unknown, never assumed 0. Nothing is missing, so nothing is unexplained.
    whole_ok = range_ok(whole, archive_lines=total, still_queued=0, segments_without_bounds=0, archive_unexplained=0) \
        and whole["counted_discards"] in (0, None) \
        and whole["parsed"] + whole["quarantined"] == total and whole["quarantined"] > 0
    middle = files[1]
    _, partial = reconcile_range(p, minute_of_file(middle), minute_of_file(middle, 1))
    partial_ok = range_ok(partial, archive_lines=file_lines(p, "/archive", middle), counted_discards=0)

    # Copies of the archive, edited in the test container only.
    e.shell(p.collector, "rm -rf /tmp/shifted /tmp/defects && cp -a /archive /tmp/shifted && cp -a /archive /tmp/defects")
    # rsyslog may write a line into the next minute's file: still one match.
    e.shell(p.collector, f"tail -n 1 /tmp/shifted/{files[0]} >> /tmp/shifted/{files[1]} && "
                         f"sed -i '$d' /tmp/shifted/{files[0]}")
    _, shifted = reconcile_range(p, start, end, root="/tmp/shifted")
    shifted_ok = range_ok(shifted, archive_lines=total)
    # A line with no output, and an output whose line is gone: both reported, and the exit code says so. The range
    # starts at the second minute, which the statistics cover, so the missing line is exactly 1 unexplained.
    e.shell(p.collector, f"echo '<13>Nov 28 00:00:00 EXAMPLE-NOT-A-ROUTER range check: a line with no output' "
                         f">> /tmp/defects/{files[1]} && sed -i '$d' /tmp/defects/{files[-1]}")
    code_defects, defects = reconcile_range(p, minute_of_file(files[1]), end, root="/tmp/defects", require=True)
    defects_found = code_defects == 4 and not defects["reconciled"] and defects["missing_lines"] == 1 \
        and defects["extra_outputs"] == 1 and defects["counted_discards"] == 0 and defects["archive_unexplained"] == 1

    # Kafka retention: every record of the three topics is deleted. The range reconciles from durable stores.
    time.sleep(8)  # checkpoints past the transaction markers
    for topic in ("raw.syslog", "normalized.events", "quarantine.events"):
        offsets = {"version": 1, "partitions": [{"topic": topic, "partition": n, "offset": -1}
                                                for n in range(PARTITIONS)]}
        e.put_text(p.stack.kafka, f"/tmp/delete-{topic}.json", json.dumps(offsets))
        e.execute(p.stack.kafka, ["/opt/kafka/bin/kafka-delete-records.sh", "--bootstrap-server", e.KAFKA_LOCAL,
                                  "--offset-json-file", f"/tmp/delete-{topic}.json"], check=False)
    raw_left = p.reconcile()["raw_records"]
    code_expired, expired = reconcile_range(p, start, end, require=True)
    expired_ok = code_expired == 0 and raw_left == 0 and range_ok(
        expired, archive_lines=total, parsed=whole["parsed"], quarantined=whole["quarantined"], still_queued=0)
    good = clean(report, verify) and whole_ok and partial_ok and shifted_ok and defects_found and expired_ok
    pick = lambda r: {k: r.get(k) for k in RANGE_KEYS}
    return e.result("range reconciliation", good, minutes=len(files), whole=pick(whole), partial=pick(partial),
                    shifted=pick(shifted), defects=pick(defects), defects_exit=code_defects,
                    raw_records_after_expiry=raw_left, after_expiry=pick(expired), **summary(report, verify))


# Step 1.11a1: hostile input from known routers, in enforce mode. Every line is fictional: example router names,
# documentation address ranges and made-up subscriber names.
DEVICE_ZONE = zoneinfo.ZoneInfo("Asia/Karachi")   # timestamp_policy.timezone of every router in tests/e2e/devices.yaml
OUTSIDE_POOL = "203.0.113.200"                     # outside the routers' shared pool 203.0.113.0/28
QUARANTINE_ONLY = {"MESSAGE_TOO_LARGE", "TRUNCATED_MESSAGE", "INVALID_UTF8", "UNSUPPORTED_FORMAT", "MALFORMED_SYNTAX",
                   "NO_PARSER", "INVALID_FIELD", "FIELD_TOO_LONG", "MISSING_SYSLOG_HEADER", "EMPTY_MESSAGE",
                   "INVALID_IP_ADDRESS", "INVALID_PORT", "MISSING_NAT_TRANSLATION"}


def rfc3164(moment):
    """The router's own header time: `Nov 28 19:30:00`, day space-padded, in its timezone."""
    local = moment.astimezone(DEVICE_ZONE)
    return f"{local.strftime('%b')} {local.day:2d} {local.strftime('%H:%M:%S')}"


def nat_line(router, n, moment, public=None, interface=None):
    """A firewall NAT line in the parser's format, like the generator's."""
    subscriber = f"10.10{n % 8}.{(n // 8) % 250}.{n % 250 + 1}"
    public = public or f"203.0.113.{n % 14 + 1}"
    interface = interface or f"pppoe-hostile{n:05d}"
    return (f"{rfc3164(moment)} EXAMPLE-RELAY {router}: {router} forward: in:<{interface}> out:ether1, "
            f"connection-state:new,snat proto UDP, {subscriber}:{20000 + n % 30000}->198.51.100.{n % 200 + 1}:53, "
            f"NAT ({subscriber}:{20000 + n % 30000}->{public}:{30000 + n % 30000})->198.51.100.{n % 200 + 1}:53, len 99")


def put_bytes(container, path, data, piece=64 * 1024):
    """Writes exact bytes inside a container: control characters, NUL and invalid UTF-8 survive. The file goes in
    pieces, because Linux limits one argument to 128 KiB and a piece's base64 is about 87 KiB."""
    e.shell(container, f"mkdir -p \"$(dirname {path})\" && : > {path}")
    for start in range(0, len(data), piece):
        encoded = base64.b64encode(data[start:start + piece]).decode()
        e.shell(container, f"printf %s {encoded} | base64 -d >> {path}")


def hostile_lines(good, skew, storm, garbage, binary, oversized):
    """The scenario's input, and how many lines of each kind it holds."""
    now = datetime.datetime.now(datetime.timezone.utc)
    ahead = now + datetime.timedelta(hours=1)          # beyond the routers' 300-second skew tolerance
    lines = []
    for n in range(good):
        lines.append(nat_line(f"EXAMPLE-R{n % 5 + 1}", n, now).encode())
    for n in range(skew):                              # a burst from one router whose clock jumped ahead
        lines.append(nat_line("EXAMPLE-R1", 100_000 + n, ahead).encode())
    for n in range(storm):                             # a storm of NAT addresses outside the pool
        lines.append(nat_line("EXAMPLE-R2", 200_000 + n, now, public=OUTSIDE_POOL).encode())
    for n in range(garbage):                           # a known router sending text that is not a firewall line
        lines.append(f"{rfc3164(now)} EXAMPLE-RELAY EXAMPLE-R3: garbage {n} %%% ??? not a firewall line ~~~".encode())
    # Binary bytes: control characters, NUL, invalid UTF-8. Never a line break, which would end the line.
    spread = [b for b in range(256) if b not in (10, 13)]
    for n in range(binary):
        lines.append(f"{rfc3164(now)} EXAMPLE-RELAY EXAMPLE-R4: ".encode()
                     + bytes([1, 2, 0, 27, 0xFE, 0xFF, 0xC3, 0x28, spread[n % len(spread)]]) + f" binary {n}".encode())
    for n in range(oversized):                         # far above rsyslog's 8 KiB message limit
        lines.append(nat_line("EXAMPLE-R5", 300_000 + n, now, interface="pppoe-" + "x" * 20_000).encode())
    return b"\n".join(lines) + b"\n"


def scenario_hostile(workspace, lines):
    """Clock-skew burst, NAT-pool mismatch storm, garbage, binary and oversized lines from known routers, in enforce
    mode. Required (spec 11.3): never silent loss, no partial segment searchable."""
    p = Pipeline(workspace, config_changes=(("mode: monitor", "mode: enforce"),))
    p.start_services()
    good = max(lines // 5, 2000)
    counts = {"good": good, "skew": 500, "storm": max(lines // 10, 2000), "garbage": 200, "binary": 200,
              "oversized": 20}
    put_bytes(p.stack.sender, "/work/hostile/hostile.log", hostile_lines(*counts.values()))
    sent = p.stack.send(inputs=("/work/hostile",))
    report, verify = p.finish()
    reasons = report["quarantine_by_reason"]
    nudged = p.stack.nudged
    other = {k: v for k, v in reasons.items() if k not in ("CLOCK_SKEW", "NAT_POOL_MISMATCH")}
    # The harness's drain markers carry a fixed old date and are not firewall lines, so each one is either parsed
    # or quarantined (as late, or for its format). Exact checks are made only where the outcome is certain; the
    # rest is covered by the accounting: every archive line has exactly one output.
    skew_ok = reasons.get("CLOCK_SKEW", 0) - counts["skew"] in range(0, nudged + 1)
    storm_ok = reasons.get("NAT_POOL_MISMATCH", 0) == counts["storm"]
    parsed_ok = report["parsed"] - good in range(0, nudged + 1)
    bad_input = counts["garbage"] + counts["binary"] + counts["oversized"]
    rejected_ok = set(other) <= QUARANTINE_ONLY and sum(other.values()) >= bad_input
    # rsyslog's own handling of the oversized lines shows in archive_lines (from summary) against sent.
    # The alert for the storm, by email to the local catcher, names the router's device.
    mail = p.wait_mail(lambda m: "NatPoolMismatch" in m["subject"] and "RESOLVED" not in m["subject"], timeout=90)
    alerted = bool(mail) and "dev-e2e-r2" in mail[0]["body"]
    # No partial segment is searchable: every catalogued file is complete and matches its checksum.
    code, text = e.execute(p.collector, ["/isp/isp-catalog", "reconcile", "--config", CONFIG, "--verify-checksums"],
                           check=False)
    catalog_clean = code == 0
    # The range is checked once the store holds every quarantined record, so the stored path is the one tested.
    stored = p.wait_stored(report["quarantined"], timeout=90)
    files = archive_files(p)
    _, ranged = reconcile_range(p, minute_of_file(files[0]), minute_of_file(files[-1], 1))
    good_all = clean(report, verify) and skew_ok and storm_ok and rejected_ok and parsed_ok and alerted \
        and catalog_clean and stored and range_ok(ranged, quarantined=report["quarantined"], still_queued=0)
    return e.result("hostile input", good_all, sent=sent["lines"], **counts, drain_markers=nudged,
                    skew_ok=skew_ok, storm_ok=storm_ok, rejected_ok=rejected_ok,
                    parsed_ok=parsed_ok, nat_alert_mailed=alerted, catalog_check_exit=code, all_stored=stored,
                    range={k: ranged.get(k) for k in RANGE_KEYS} | {"long_lines": ranged.get("long_lines"),
                                                                     "outputs_without_reference":
                                                                         ranged.get("outputs_without_reference")},
                    **summary(report, verify))


# Step 1.11a2: rsyslog's forward queue holds 5,000 lines in memory here (500,000 in production), so a long outage
# must spill to its disk queue, and the replay comes from disk.
SPILL_QUEUE = {"queue.size": "5000", "queue.highWatermark": "4000", "queue.lowWatermark": "1000",
               "queue.lightDelayMark": "5000", "queue.fullDelayMark": "5000", "queue.dequeueBatchSize": "128",
               "batch.maxsize": "128", "queue.maxDiskSpace": "500m", "queue.maxFileSize": "8m"}


QUEUE_COUNTERS = ("size", "maxqsize", "enqueued", "full", "discarded.full", "discarded.nf")


def forward_queue_counters(p):
    """Each forward queue's impstats counters (CI on 7a20e8b, 3 Dec 2026: 69 forwarded lines were discarded during
    the outage and nothing said which queue dropped them). discarded.full: the queue was full; discarded.nf: it
    was nearly full and severity-based discarding applied."""
    queues, _, main = p.stack.stats()
    out = {name: {k: item.get(k) for k in QUEUE_COUNTERS} for name, item in sorted(queues.items())}
    if main:
        out["main Q"] = {k: main.get(k) for k in QUEUE_COUNTERS}
    return out


def rsyslog_queue_messages(p, limit=20):
    """rsyslog's own messages about queues, actions and discards (its internal log; no log line content)."""
    return e.shell(p.collector, "grep -iE 'queue|discard|enqueue|suspend|resum|disk' "
                                f"/var/log/isp-forward/internal.log 2>/dev/null | tail -n {limit} | cut -c1-220",
                   check=False)[1].strip().splitlines()


def disk_queue_size(p):
    """Lines in the forward's disk-assisted queues, from rsyslog's latest statistics."""
    queues, _, _ = p.stack.stats()
    return sum(int(item.get("size", 0)) for name, item in queues.items() if "[DA]" in name)


def scenario_long_outage(workspace, lines, outage_seconds=120):
    """The forward's receiver is unreachable for two minutes while lines keep arriving. rsyslog keeps them in its
    disk queue and replays them: no discards, every line exactly once, PipelineDown fires and resolves."""
    p = Pipeline(workspace, queue=SPILL_QUEUE)
    p.start_services()
    p.stack.synth(lines, repeat_percent=0)
    # rsyslog's statistics must cover the range's start too: the first archive minute begins only after rsyslog
    # has written statistics (reconcile-range needs a sample at or before the range's start).
    wait_next_minute()
    # Sending lasts longer than the outage, so lines arrive before, during and after it.
    rate = f"{max(1, lines * 250 * 60 // (outage_seconds + 30) // 1_000_000)}mb-min"
    thread, holder = e.background_send(p.stack, rate)
    time.sleep(5)
    p.stack.pause_receiver()
    paused = time.time()
    fired = p.wait_mail(lambda m: "PipelineDown" in m["subject"] and "RESOLVED" not in m["subject"],
                        timeout=outage_seconds)
    peak_disk_queue = 0
    while time.time() - paused < outage_seconds:
        peak_disk_queue = max(peak_disk_queue, disk_queue_size(p))
        time.sleep(5)
    p.stack.resume_receiver()
    thread.join(timeout=600)
    resolved = p.wait_mail(lambda m: m["subject"].startswith("[RESOLVED] PipelineDown"), timeout=180)
    report, verify = p.finish()
    sent = holder.get("report", {}).get("lines", 0)
    p.wait_stored(report["quarantined"], timeout=90)
    files = archive_files(p)
    # rsyslog's statistics must cover the end of the range, or reconcile-range cannot attribute a counted discard
    # and reports it as unknown (CI on 7a20e8b). The range ends after the last archive minute, which may still be
    # the current one; impstats writes every second here.
    wait_next_minute()
    _, ranged = reconcile_range(p, minute_of_file(files[0]), minute_of_file(files[-1], 1))
    queues = forward_queue_counters(p)
    delivered = report["parsed"] + report["quarantined"] == sent + p.stack.nudged
    # Any discard fails the scenario, even one that is counted and attributed.
    good = clean(report, verify) and delivered and report["counted_discards"] == 0 and peak_disk_queue > 0 \
        and bool(fired) and bool(resolved) and range_ok(ranged, still_queued=0) and ranged.get("counted_discards") == 0
    return e.result("long forward outage", good, sent=sent, outage_seconds=outage_seconds, send_rate=rate,
                    peak_disk_queue_lines=peak_disk_queue, pipeline_down_mailed=bool(fired),
                    pipeline_down_resolved=bool(resolved), every_line_once=delivered,
                    range={k: ranged.get(k) for k in RANGE_KEYS}, forward_queues=queues,
                    rsyslog_queue_messages=[] if good else rsyslog_queue_messages(p), **summary(report, verify))


# Step 1.11b: the golden fixtures through the whole pipeline. Their field mapping is proven line by line by the
# parser's golden tests (make check); here they go through rsyslog, the forward, Kafka, the worker, Parquet and the
# catalog with today's receive time, so outcomes are compared by count.
FIXTURE_SETS = ("mikrotik", "malformed")
# Part B3 (ADR 0033): the BNG fixtures, sent as one BNG sends them: every line from its own address. Their
# outcomes are checked exactly, by the worker's BNG counters and the session rows in the segments.
BNG_SET = "bng"
BNG_DEVICE = "dev-bng-01"


def bng_expectations():
    """Events, quarantine records by reason, and session starts and ends, from the BNG golden files."""
    expected = {"lines": 0, "events": 0, "reasons": {}, "session_starts": 0, "session_ends": 0}
    for log in sorted((e.ROOT / "tests/fixtures" / BNG_SET).glob("*.log")):
        data = log.read_bytes()
        expected["lines"] += data.count(b"\n") + (1 if data and not data.endswith(b"\n") else 0)
        golden = json.loads(log.with_name(log.stem + ".expected.json").read_text())
        for event in golden.get("events", []):
            expected["events"] += 1
            expected["session_starts"] += "session_start_utc" in event
            expected["session_ends"] += "session_end_utc" in event
        for record in golden.get("quarantined", []):
            reason = record["reason"].removeprefix("QUARANTINE_REASON_")
            expected["reasons"][reason] = expected["reasons"].get(reason, 0) + 1
    return expected


BNG_HEADER_TIME = re.compile(rb"^(<\d{1,3}>1 )(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)((?:\.\d+)?Z )")
BNG_LOCAL_TIME = re.compile(rb"time='(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d)'")


def shifted_bng(data, now):
    """The BNG fixture lines moved forward by whole seconds so that the newest header is 5 s old: header times and
    `time` fields move together, so every lag and every header-to-session gap stays as in the golden files (the
    device zone, Asia/Karachi, has no daylight saving time). A line without a header is left as it is."""
    stamps = [datetime.datetime.strptime(m.group(2).decode(), "%Y-%m-%dT%H:%M:%S")
              for m in map(BNG_HEADER_TIME.match, data.splitlines()) if m]
    delta = (now.replace(microsecond=0, tzinfo=None) - datetime.timedelta(seconds=5)) - max(stamps)
    move = lambda text, form: (datetime.datetime.strptime(text.decode(), form) + delta).strftime(form).encode()
    out = []
    for line in data.split(b"\n"):
        line = BNG_HEADER_TIME.sub(lambda m: m.group(1) + move(m.group(2), "%Y-%m-%dT%H:%M:%S") + m.group(3), line)
        line = BNG_LOCAL_TIME.sub(lambda m: b"time='" + move(m.group(1), "%Y-%m-%d %H:%M:%S") + b"'", line)
        out.append(line)
    return b"\n".join(out)


def device_address(devices_yaml, device_id):
    """The first source address of one device in an inventory file."""
    block = devices_yaml.split(f"device_id: {device_id}", 1)[1]
    return re.search(r"source_addresses: \[([^],]*)", block).group(1).strip()


def fixture_expectations():
    """Lines, and expected events and quarantine records, over the fixture sets."""
    lines = events = quarantined = 0
    for name in FIXTURE_SETS:
        for log in sorted((e.ROOT / "tests/fixtures" / name).glob("*.log")):
            data = log.read_bytes()
            lines += data.count(b"\n") + (1 if data and not data.endswith(b"\n") else 0)
            expected = json.loads(log.with_name(log.stem + ".expected.json").read_text())
            events += len(expected.get("events", []))
            quarantined += len(expected.get("quarantined", []))
    return lines, events, quarantined


def scenario_fixtures(workspace, _lines):
    """Every golden fixture line through the whole pipeline: one output each, counters reconcile exactly, and every
    searchable row is retrievable from the archive byte for byte."""
    fixtures = e.Workspace(workspace.bin_dir, e.ROOT / "configs/devices.example.yaml")
    try:
        p = Pipeline(fixtures)
        p.start_services()
        # The sender owns the test routers' addresses only. The example inventory's routers have their own, so the
        # sender takes those too (fictional documentation addresses; only the collector and the sender, at .10 and
        # .30, have addresses of their own on the test network).
        listed = re.findall(r"source_addresses: \[([^]]*)\]", (fixtures.cfg / "devices.yaml").read_text())
        extra = sorted({a.strip() for item in listed for a in item.split(",") if a.strip()} - set(e.ROUTER_IPS))
        e.shell(p.stack.sender, f"for a in {' '.join(extra)}; do ip addr add $a/32 dev eth0; done")
        for name in FIXTURE_SETS:
            for log in sorted((e.ROOT / "tests/fixtures" / name).glob("*.log")):
                put_bytes(p.stack.sender, f"/work/fixtures/{name}-{log.name}", log.read_bytes())
        now = datetime.datetime.now(datetime.timezone.utc)
        for log in sorted((e.ROOT / "tests/fixtures" / BNG_SET).glob("*.log")):
            put_bytes(p.stack.sender, f"/work/fixtures-bng/{log.name}", shifted_bng(log.read_bytes(), now))
        sent = p.stack.send(inputs=("/work/fixtures",))
        bng_source = device_address((fixtures.cfg / "devices.yaml").read_text(), BNG_DEVICE)
        sent_bng = p.stack.send(inputs=("/work/fixtures-bng",), inventory=None, source=bng_source)
        lines, expected_events, expected_quarantined = fixture_expectations()
        bng = bng_expectations()
        report, verify = p.finish(sample=100_000)
        every_row = verify["sampled"] == report["segment_rows"] and verify["exact_matches"] == verify["sampled"]
        # The BNG lines, exactly: events and quarantine reasons from the worker's BNG counters, session rows from
        # the segments (only the BNG writes NAT_SESSION records).
        worker = p.http(WORKER_PORT, "/metrics")[1]
        got_bng = {
            "lines": sent_bng["lines"],
            "events": gauge_sum(worker, "isp_worker_vendor_records_total", 'vendor="BNG",outcome="event"'),
            "reasons": {reason: gauge_sum(worker, "isp_worker_vendor_quarantine_reason_total",
                                          f'vendor="BNG",reason="{reason}"')
                        for reason in sorted(set(bng["reasons"]) | set(re.findall(
                            r'isp_worker_vendor_quarantine_reason_total\{vendor="BNG",reason="([A-Z_]+)"', worker)))},
            "session_starts": verify.get("rows_with_session_start"),
            "session_ends": verify.get("rows_with_session_end"),
        }
        session_rows = verify.get("rows_by_event_type", {}).get("nat_session")
        # The pilot-day check (docs/runbooks/deploy.md): only the BNG rows, each byte-exact against the archive.
        bng_verify = p.verify_raw(sample=1000, event_type="nat_session")
        bng_rows_exact = bng_verify["sampled"] == bng["events"] == bng_verify["exact_matches"] and bng_verify["passed"]
        bng_exact = got_bng == bng and session_rows == bng["events"] and bng_rows_exact
        # One output per archive line. rsyslog splits a line above 8 KiB (the message-too-large fixture) into
        # pieces, so the archive can hold more lines than were sent. Reasons can differ from the golden ones: the
        # manifest gives each line its own receive time and source address, while here the source follows the
        # header and lines without a known router name come from the unknown sender.
        archive = p.stack.archive_lines()
        one_output_each = report["parsed"] + report["quarantined"] == archive \
            and archive >= sent["lines"] + sent_bng["lines"]
        # Part 2.3c2: over isp-search's socket, each BNG session record (moved to the run's clock) is found by its own
        # lookup. The MikroTik fixtures keep their own dates (some test the clock checks), weeks behind the receive
        # time, so monitor-mode admission flags their rows and search must leave each one out.
        oracle_problems, oracle = check_oracle(p, need=("own_records/found", "own_rows/flagged", "random/compared"))
        good = clean(report, verify) and every_row and one_output_each and sent["lines"] == lines and bng_exact \
            and not oracle_problems
        return e.result("golden fixtures end to end", good, oracle_problems=oracle_problems, oracle=oracle,
                        fixture_lines=lines, sent=sent["lines"],
                        drain_markers=p.stack.nudged, expected_events=expected_events,
                        expected_quarantined=expected_quarantined, every_row_byte_exact=every_row,
                        bng_exact=bng_exact, bng_expected=bng, bng_got=got_bng, nat_session_rows=session_rows,
                        bng_rows_sampled=bng_verify["sampled"], bng_rows_exact=bng_verify["exact_matches"],
                        **summary(report, verify))
    finally:
        fixtures.close()


def scenario_identical(workspace, lines):
    """The same file twice: identical lines have different ids, so all of them stay."""
    p = Pipeline(workspace)
    p.start_services()
    p.stack.synth(lines, repeat_percent=0)
    fresh_synth(p)
    first = p.stack.send()
    second = p.stack.send()
    report, verify = p.finish()
    total = first["lines"] + second["lines"]
    kept = report["parsed"] + report["quarantined"] == total + p.stack.nudged
    # Part 2.3c2: search returns each identical line as its own row.
    oracle_problems, oracle = check_oracle(p, need=("own_rows/found", "repeated_lines/all_returned"))
    return e.result("identical lines stay", clean(report, verify) and kept and report["repeated_id_copies"] == 0
                    and not oracle_problems, sent=total, oracle_problems=oracle_problems, oracle=oracle,
                    **summary(report, verify))


def scenario_repeated_ids(workspace, lines):
    """The same archive replayed twice gives the same ids, so exactly one copy of each survives."""
    p = Pipeline(workspace)
    p.start_services()
    e.execute(p.collector, ["/isp/isp-replay", "synth", "--out", "/data/replay", "--lines", str(lines)])
    command = ["/isp/isp-kafka", "replay", "--config", CONFIG, "--inventory", "/cfg/devices.yaml",
               "--tenant", "tenant-e2e", "--archive-timezone", "UTC", "--input", "/data/replay"]
    e.execute(p.collector, command)
    e.execute(p.collector, command)
    report = p.drain()
    good = clean({**report, "reconciled": report["unexplained"] == 0}) and report["raw_records"] == 2 * lines \
        and report["repeated_id_copies"] == lines and report["logical_records"] == lines \
        and report["parsed"] + report["quarantined"] == lines
    return e.result("repeated ids dropped", good, lines=lines, **summary(report))


def scenario_overlap(workspace, lines):
    """A consumer-group reset re-emits every event. The writer must not write any row twice."""
    p = Pipeline(workspace)
    p.start_services()
    p.stack.synth(lines, repeat_percent=0)
    p.stack.send()
    p.stack.settle(quiet_seconds=8, timeout=600)
    before = p.drain()
    p.stop("worker")
    p.start_worker(REPLAY_CONFIG, "worker-replay")
    deadline = time.time() + 240
    overlap = 0
    while time.time() < deadline:
        overlap = p.writer_counter("replay_overlap_rows")
        if overlap >= before["parsed"]:
            break
        time.sleep(2)
    after = p.reconcile()
    good = overlap == before["parsed"] and after["segment_rows"] == before["segment_rows"] \
        and after["parsed_in_multiple_rows"] == 0 and after["parsed_not_in_segment"] == 0
    return e.result("replayed ranges detected", good, parsed=before["parsed"], overlap_rows=overlap,
                    segment_rows_before=before["segment_rows"], segment_rows_after=after["segment_rows"],
                    parsed_in_multiple_rows=after["parsed_in_multiple_rows"])


def scenario_disk_full(workspace, lines):
    """The data filesystem fills up. Nothing is lost, and the writer resumes when space returns."""
    p = Pipeline(workspace, data_size="96m")
    p.start_services()
    p.stack.synth(lines, repeat_percent=0)
    thread, holder = e.background_send(p.stack, e.interruption_rate(lines))
    time.sleep(4)
    progress("disk full: filling the data filesystem")
    e.shell(p.collector, "dd if=/dev/zero of=/data/ballast bs=1M 2>/dev/null; true", timeout=60)
    time.sleep(12)
    paused = p.writer_counter("disk_pause_seconds")
    failures = p.writer_counter("session_failures")
    rows_full = p.writer_counter("rows_committed")
    time.sleep(4)
    frozen = p.writer_counter("rows_committed") == rows_full
    thread.join()
    if "report" not in holder:
        raise e.Failure("sender failed")
    progress("disk full: freeing the space")
    e.shell(p.collector, "rm -f /data/ballast")
    report, verify = p.finish()
    # Step 1.10c2: the quarantine store, on the same filesystem, waited and then stored every record.
    store_caught_up = p.wait_stored(report["quarantined"] + report["writer_quarantined"])
    good = clean(report, verify) and frozen and (paused > 0 or failures > 0) and store_caught_up
    return e.result("disk full", good, sent=holder["report"]["lines"], paused_seconds=paused,
                    write_failures=failures, no_commit_while_full=frozen, store_caught_up=store_caught_up,
                    store_disk_pause_seconds=p.store_counter("disk_pause_seconds"), **summary(report, verify))


def scenario_write_failure(workspace, lines):
    """Free space stays above the guard, so the writer really gets ENOSPC in the middle of a write."""
    # Leave 1.2% free: above the 1% guard, and less than one checkpoint's files.
    size_mb = 32 if lines <= 60_000 else 256
    margin_kib = size_mb * 1024 * 12 // 1000
    p = Pipeline(workspace, data_size=f"{size_mb}m", config_changes=(
        ("min_free_space_percent: 3", "min_free_space_percent: 1"),
        ("checkpoint_seconds: 3", "checkpoint_seconds: 8")))
    e.shell(p.collector, "a=$(df --output=avail -k /data | tail -1); "
                         f"dd if=/dev/zero of=/data/ballast bs=4K count=$(( (a - {margin_kib}) / 4 )) 2>/dev/null")
    p.start_services()
    p.stack.synth(lines, repeat_percent=0)
    thread, holder = e.background_send(p.stack, e.interruption_rate(lines))
    deadline = time.time() + 60
    failures = 0
    while time.time() < deadline and failures == 0:
        failures = p.writer_counter("session_failures")
        time.sleep(1)
    committed_while_full = p.writer_counter("rows_committed")
    thread.join()
    if "report" not in holder:
        raise e.Failure("sender failed")
    progress("write failure: freeing the space")
    e.shell(p.collector, "rm -f /data/ballast")
    report, verify = p.finish()
    store_caught_up = p.wait_stored(report["quarantined"] + report["writer_quarantined"])
    good = clean(report, verify) and failures > 0 and store_caught_up
    return e.result("disk full during a write", good, sent=holder["report"]["lines"], write_failures=failures,
                    rows_committed_while_full=committed_while_full, **summary(report, verify))


def rate_after_first(read, target, timeout=900):
    """Rate between the first and the last counted record, so startup time is left out."""
    deadline = time.time() + timeout
    first_value, first_time = None, None
    value = read()
    while value < target and time.time() < deadline:
        if first_time is None and value > 0:
            first_value, first_time = value, time.time()
        time.sleep(0.25)
        value = read()
    if value < target:
        raise e.Failure(f"reached {value} of {target}")
    if first_time is None or time.time() <= first_time:
        return None
    return round((value - first_value) / (time.time() - first_time))


def config_value(p, key):
    """A top-level `key: value` of the worker section in the scenario's platform config."""
    text = (p.cfg / "pipeline.yaml").read_text()
    section = text[text.index("\nworker:"):]
    match = re.search(rf"^  {key}: (\S+)", section, re.M)
    return int(match.group(1)) if match else None


def scenario_throughput(workspace, lines):
    """Loads Kafka first, then measures the worker and the writer on their own."""
    p = Pipeline(workspace)
    p.stack.synth(lines, repeat_percent=0)
    p.stack.send()
    loaded = p.stack.settle(quiet_seconds=6, timeout=900)["records"]
    p.start_worker()
    worker_rate = rate_after_first(lambda: p.worker_counter("records"), loaded)
    parsed = p.worker_counter("events")
    # Where the worker's time went (Step 1.10d): parsing on the main thread, the transaction on the commit
    # thread (sends, then offsets and commit), and how long the main thread waited for it.
    split = {"worker_threads": config_value(p, "threads"), "writer_shards": SHARDS, "partitions": PARTITIONS,
             "worker_batches": p.worker_counter("batches"),
             "worker_parse_seconds": round(p.worker_counter("parse_micros") / 1e6, 1),
             "worker_produce_commit_seconds": round(p.worker_counter("commit_micros") / 1e6, 1),
             "worker_send_seconds": round(p.worker_counter("send_micros") / 1e6, 1),
             "worker_wait_seconds": round(p.worker_counter("wait_micros") / 1e6, 1)}
    p.start_writers()
    writer_rate = rate_after_first(lambda: p.writer_counter("rows_committed"), parsed)
    split["writer_checkpoints"] = p.writer_counter("checkpoints")
    split["writer_checkpoint_seconds"] = round(p.writer_counter("checkpoint_micros") / 1e6, 1)
    report, verify = p.finish()
    return e.result("throughput", clean(report, verify), records=loaded, worker_lines_per_second=worker_rate,
                    writer_rows_per_second=writer_rate, parquet_bytes=p.writer_counter("bytes_committed"),
                    **split, **summary(report, verify))


def wait_for(read, target, timeout=900):
    deadline = time.time() + timeout
    value = read()
    while value < target and time.time() < deadline:
        time.sleep(0.5)
        value = read()
    if value < target:
        raise e.Failure(f"reached {value} of {target}")


# A replay happens days after the router wrote the lines, so every line would look late. The wider window
# removes only that replay artefact, so enforce mode shows what admission would really quarantine.
REAL_ENFORCE_CONFIG = (("mode: monitor", "mode: enforce"),
                       ("late_window_seconds: 86400", "late_window_seconds: 2592000"))


def scenario_real(workspace, sample, mode="monitor"):
    p = Pipeline(workspace, sample=sample, reduction=False,
                 config_changes=REAL_ENFORCE_CONFIG if mode == "enforce" else ())
    p.start_services()
    progress("real sample: sending")
    started = time.time()
    sent = p.stack.send(inputs=("/sample/input.log",))
    sent_seconds = time.time() - started
    progress("real sample: waiting for the pipeline to drain")
    raw = p.stack.settle(quiet_seconds=10, timeout=900)["records"]
    wait_for(lambda: p.worker_counter("records"), raw)
    events = p.worker_counter("events")
    wait_for(lambda: p.writer_counter("rows_committed"), events)
    searchable_seconds = time.time() - started
    p.drain()
    report = p.reconcile(archive=True)
    verify = p.verify_raw(20000)
    # Part 2.3c2: the oracle over isp-search's socket on the real rows, counts only.
    progress("real sample: the search oracle")
    # What it can show depends on the sample's age. Rows search may return must be found; flagged rows (monitor mode,
    # lines older than the 1-day late window) must be left out; lines older than enforce mode's 30-day window are
    # all quarantined, so nothing is searchable and only the self-test refusal is left to check.
    oracle_problems, oracle = check_oracle(p, lookups=300, counts_only=True)
    stored, flagged = oracle.get("rows_stored", 0), oracle.get("flagged_rows", 0)
    if stored > flagged:
        need = ("own_rows/found", "bounds/on_the_bound", "bounds/one_ns_outside")
        shown = "rows found and left out"
    elif stored:
        need = ("own_rows/flagged",)
        shown = "every stored row is flagged, so each must be left out; no row can be found"
    else:
        need = ()
        shown = "nothing is searchable (every line quarantined), so no row can be found"
    oracle_problems += unmet(oracle, need)
    return e.result(f"real sample, {mode}", clean(report, verify) and not oracle_problems,
                    oracle_problems=oracle_problems, oracle_shows=shown, oracle=oracle, sent=sent["lines"],
                    send_seconds=round(sent_seconds, 1), send_mb_per_min=round(sent["megabytes_per_minute"]),
                    all_searchable_within_seconds=round(searchable_seconds, 1), **p.column_costs(),
                    **summary(report, verify), raw_in_named_file=verify["in_named_file"],
                    raw_in_neighbour_file=verify["in_neighbour_file"], raw_not_found=verify["not_found"],
                    raw_invalid_reference=verify["invalid_reference"])


class TimeLimit(e.Failure):
    pass


def limited(seconds, run):
    def expired(_signum, _frame):
        raise TimeLimit(f"time limit of {seconds} seconds reached")

    previous = signal.signal(signal.SIGALRM, expired)
    signal.alarm(seconds)
    try:
        return run()
    finally:
        signal.alarm(0)
        signal.signal(signal.SIGALRM, previous)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--bin-dir", type=Path, default=e.ROOT / "target/x86_64-unknown-linux-musl/release")
    parser.add_argument("--inventory", type=Path, default=e.ROOT / "tests/e2e/devices.yaml")
    parser.add_argument("--lines", type=int, default=50_000, help="lines per scenario (quick profile)")
    parser.add_argument("--scenario-seconds", type=int, default=600, help="time limit per scenario")
    parser.add_argument("--only", action="append", default=[], help="run only these scenarios")
    parser.add_argument("--skip", action="append", default=[], help="leave out these scenarios (owner, 3 Dec 2026: "
                                                                  "the crash and outage scenarios are not a CI gate)")
    parser.add_argument("--report", type=Path, help="write the results as JSON")
    parser.add_argument("--real-log", type=Path, help="real sample, sent only into memory-only containers")
    parser.add_argument("--real-inventory", type=Path, help="inventory for the real sample (never in the repo)")
    args = parser.parse_args()

    if args.real_log and not args.real_inventory:
        parser.error("--real-log needs --real-inventory")
    for path in (args.real_log, args.real_inventory):
        if path and path.resolve().is_relative_to(e.ROOT):
            parser.error("real data must stay outside the repository")
    if args.real_log and args.report and args.report.resolve().is_relative_to(e.ROOT):
        parser.error("results from real data must stay outside the repository")

    lines = args.lines
    runners = {
        "clean": lambda w: scenario_clean(w, lines),
        "device-silent": lambda w: scenario_device_silent(w, lines),
        "quarantine-store": lambda w: scenario_quarantine_store(w, lines),
        "quarantine-replay": lambda w: scenario_quarantine_replay(w, lines),
        "range": lambda w: scenario_range(w, lines),
        "hostile-input": lambda w: scenario_hostile(w, lines),
        "long-outage": lambda w: scenario_long_outage(w, lines),
        "fixtures": lambda w: scenario_fixtures(w, lines),
        "identical": lambda w: scenario_identical(w, lines),
        "repeated-ids": lambda w: scenario_repeated_ids(w, lines),
        "overlap": lambda w: scenario_overlap(w, lines),
        "worker-kill": lambda w: interrupted(w, lines, "worker killed mid-batch", kill_worker, check_worker),
        "writer-kill": lambda w: interrupted(w, lines, "writer killed mid-file", kill_writer, check_writer,
                                             fresh=True, config_changes=WRITER_KILL_CONFIG),
        "receiver-kill": lambda w: interrupted(w, lines, "receiver killed", receiver_kill, check_receiver),
        "rebalance": lambda w: interrupted(w, lines, "worker rebalance", rebalance, check_rebalance),
        "kafka-restart": lambda w: scenario_kafka_restart(w, lines),
        "kafka-crash": lambda w: scenario_kafka_crash(w, lines),
        "postgres-down": lambda w: interrupted(w, lines, "PostgreSQL down", postgres_down, check_postgres, pg_persistent=True),
        "disk-full": lambda w: scenario_disk_full(w, lines),
        "write-failure": lambda w: scenario_write_failure(w, lines),
        "throughput": lambda w: scenario_throughput(w, lines),
    }
    unknown = [name for name in args.only + args.skip if name not in runners]
    selected = [name for name in (args.only or list(runners)) if name not in args.skip]
    if unknown:
        parser.error(f"unknown scenarios {unknown}")

    results = []
    workspace = e.Workspace(args.bin_dir, args.inventory)
    try:
        e.ensure_image()
        e.pull(e.KAFKA)
        e.pull(POSTGRES)
        for name in selected:
            started = time.time()
            progress(f"running {name} (limit {args.scenario_seconds} s)")
            try:
                row = limited(args.scenario_seconds, lambda: runners[name](workspace))
            except e.Failure as error:
                row = e.result(name, False, error=str(error), diagnostics=diagnose())
            row["elapsed_seconds"] = round(time.time() - started)
            results.append(row)
            print(json.dumps(row), flush=True)
            progress(f"{name}: {'passed' if row['passed'] else 'FAILED'} in {row['elapsed_seconds']} s")
            e.clean_up()
        if args.real_log:
            real = e.Workspace(args.bin_dir, args.real_inventory)
            try:
                for mode in ("monitor", "enforce"):
                    started = time.time()
                    progress(f"running the real sample, {mode} (limit {args.scenario_seconds * 3} s)")
                    try:
                        row = limited(args.scenario_seconds * 3,
                                      lambda: scenario_real(real, args.real_log.resolve(), mode))
                    except e.Failure as error:
                        row = e.result(f"real sample, {mode}", False,
                                       error=re.sub(r"[0-9a-fA-F:.]{7,}", "<redacted>", str(error)))
                    row["elapsed_seconds"] = round(time.time() - started)
                    results.append(row)
                    print(json.dumps(row), flush=True)
                    e.clean_up()
            finally:
                e.clean_up()
                real.close()
    finally:
        e.clean_up()
        workspace.close()
    if args.report:
        args.report.write_text(json.dumps(results, indent=2) + "\n")
    failed = [row["scenario"] for row in results if not row["passed"]]
    print(f"{len(results) - len(failed)} of {len(results)} scenarios passed" + (f"; failed: {failed}" if failed else ""))
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
