#!/usr/bin/env python3
"""Step 1.12c: deploy.sh on a Rocky 9 container, with the server's own ansible-core.

Each case runs in a fresh container of the pinned test image. The platform's mounts are real, separate tmpfs
mounts; rsyslog, the ports and the config check are real. Only what a container cannot run is replaced by a small
stand-in on PATH: getenforce (no SELinux kernel), firewalld's state and chronyd's state. Each stand-in reports the
state the case asks for. The bundle is built by `deploy.sh --build-bundle`, exactly as for a real target.

1.12c1 covers Stage 0 (preflight, read-only, collecting every failure), --dry-run, Stage 1 (backup) and
Stage 7 (report). 1.12c2a adds Stage 2 (dependencies): the image (deploy_image.py, the only place anything is
downloaded) holds the pinned artifacts in /srv/isp-artifacts, the containers have no network, a damaged artifact
stops the run before anything is installed, and a second run changes nothing. A real target's download path is
not exercised here.

1.12c2b1 adds the first half of Stage 3 (host configuration; no service is started). STAND-INS, not the real
thing: systemctl (answers is-active, accepts daemon-reload and list-units, refuses everything else), getenforce,
chronyc, and firewall-cmd (passed to firewall-offline-cmd; --reload does nothing). SELinux goes into the policy
store offline.

1.12c2b2 sets up Kafka and PostgreSQL. The systemctl STAND-IN starts exactly those two, with Kafka's own start
script and pg_ctl, without their units: none of the units' limits or hardening applies.

1.12c3a adds Stage 4. The STAND-IN also starts the platform's own units: it runs the installed unit's ExecStart as
its User and Group, and creates its RuntimeDirectory. Nothing else of the unit applies: no Restart=, no
limits, no hardening, no system-call filter, no watchdog. A small SMTP catcher on 127.0.0.1:25 stands in for
the server's mail relay. So Stage 4's order, its health checks and the services' accounts and permissions are
tested; systemd running them is not (pilot only). So systemd running the units, SELinux enforcement and a live firewall are NOT tested: they are
proven only on the pilot machine. Fictional data only.
"""

import argparse
import json
import subprocess
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import deploy_image  # noqa: E402
import e2e_pipeline  # noqa: E402
import e2e_forward as e  # noqa: E402

VERSION = "0.1.0"
MOUNTS = ["/data/parquet", "/data/quarantine", "/var/lib/kafka", "/var/lib/pgsql", "/srv/log-archive"]
DEPLOY = ("PATH=/shim:$PATH bash /var/tmp/isp-deploy/deploy.sh --target pilot --version 0.1.0 --local "
          f"--artifacts {deploy_image.STORE} --offline-test-host")
# True while Stage 2 has installed nothing.
NOTHING_INSTALLED = "! rpm -qa | grep -Eq '^(isp-|postgresql18|java-21)' && [ ! -e /opt/kafka ]"

STAND_INS = r'''mkdir -p /shim /etc/isp-test
cat > /shim/getenforce <<'EOF'
#!/bin/bash
cat /etc/isp-test/selinux 2>/dev/null || echo Disabled
EOF
cat > /shim/chronyc <<'EOF'
#!/bin/bash
[ -e /etc/isp-test/chrony-synced ] || exit 1
printf 'Reference ID    : C0000201 (time.example)\nLeap status     : Normal\n'
EOF
cat > /shim/systemctl <<'EOF'
#!/bin/bash
# STAND-IN, NOT systemd: no unit file is ever loaded or enabled. Only kafka and postgresql-18 can be started,
# directly, without their units' users, limits or hardening beyond the account.
echo "$*" >> /etc/isp-test/systemctl-stand-in.log
pg() { (cd /tmp && runuser -u postgres -- /usr/pgsql-18/bin/pg_ctl -D /var/lib/pgsql/18/data -w "$@") >/dev/null; }
kafka_running() { pgrep -u kafka java >/dev/null 2>&1; }
kafka_start() {
  (cd /tmp && setsid runuser -u kafka -- env LOG_DIR=/var/log/kafka KAFKA_HEAP_OPTS="-Xms512m -Xmx1g" \
    /opt/kafka/bin/kafka-server-start.sh -daemon /etc/kafka/server.properties </dev/null >/dev/null 2>&1)
}
kafka_stop() { pkill -u kafka java; for i in $(seq 60); do kafka_running || return 0; sleep 1; done; return 1; }
# A platform unit: its ExecStart, run as its User and Group. Nothing else of the unit applies.
unit_file() { local n=${1%.service}; case $n in *@*) echo "/usr/lib/systemd/system/${n%%@*}@.service" ;; *) echo "/usr/lib/systemd/system/$n.service" ;; esac; }
unit_pid() { local p=/run/isp-test/${1%.service}.pid; [ -s $p ] && kill -0 "$(cat $p)" 2>/dev/null; }
unit_start() {
  local n=${1%.service} f; f=$(unit_file "$1"); local i=""; case $n in *@*) i=${n#*@} ;; esac
  local user group exec dir
  user=$(sed -n 's/^User=//p' "$f" | tail -1); group=$(sed -n 's/^Group=//p' "$f" | tail -1)
  exec=$(sed -n 's/^ExecStart=//p' "$f" | tail -1 | sed "s/%i/$i/g")
  dir=$(sed -n 's/^RuntimeDirectory=//p' "$f" | tail -1)
  [ -n "$dir" ] && install -d -m 0750 -o "$user" -g "$group" "/run/$dir"
  mkdir -p /run/isp-test /var/log/isp-test
  # As systemd does for User= and Group=: that primary group, plus the user's own supplementary groups.
  (cd / && setsid setpriv --reuid "$user" --regid "$group" --init-groups -- bash -c "exec $exec" \
     >>"/var/log/isp-test/$n.log" 2>&1 </dev/null & echo $! >"/run/isp-test/$n.pid")
}
unit_stop() { unit_pid "$1" && kill "$(cat /run/isp-test/${1%.service}.pid)"; for i in $(seq 30); do unit_pid "$1" || return 0; sleep 1; done; return 1; }
case "$1 $2" in
  "is-active isp-"*) if unit_pid "$2"; then echo active; exit 0; fi; echo inactive; exit 3 ;;
  "start isp-"*) unit_start "$2" ;;
  "restart isp-"*) unit_stop "$2"; unit_start "$2" ;;
  "enable "*) echo "${2%.service}" >> /etc/isp-test/enabled ;;
  "is-enabled "*) [ "$2" = --quiet ] && set -- "$1" "$3"; grep -qx "${2%.service}" /etc/isp-test/enabled 2>/dev/null ;;
  "is-active kafka") if kafka_running; then echo active; exit 0; fi; echo inactive; exit 3 ;;
  "is-active postgresql-18")
    if pg status 2>/dev/null; then echo active; exit 0; fi; echo inactive; exit 3 ;;
  "is-active "*) if [ -e "/etc/isp-test/active-$2" ]; then echo active; exit 0; fi; echo inactive; exit 3 ;;
  "start kafka") kafka_start ;;
  "restart kafka") kafka_stop && kafka_start ;;
  "start postgresql-18") pg start -l /tmp/postgresql-stand-in.log ;;
  "restart postgresql-18") pg restart -l /tmp/postgresql-stand-in.log ;;
  "daemon-reload "|"list-units "*) exit 0 ;;
  *) echo "STAND-IN systemctl: '$*' is not supported" >&2; exit 64 ;;
esac
EOF
cat > /shim/firewall-cmd <<'EOF'
#!/bin/bash
# STAND-IN for a running firewalld: the saved configuration through firewall-offline-cmd. The "running" one is
# the same, plus any ports a test puts in /etc/isp-test/runtime-ports.
args=() permanent=false
for a in "$@"; do case "$a" in --permanent) permanent=true ;; --reload) exit 0 ;; *) args+=("$a") ;; esac; done
code=0
if command -v firewall-offline-cmd >/dev/null; then
  firewall-offline-cmd "${args[@]}"; code=$?
else   # before Stage 2 installs firewalld: an empty configuration
  case "${args[*]}" in *--get-zones*) echo public ;; esac
fi
case "$permanent ${args[*]}" in
  "false --zone=public --list-ports") cat /etc/isp-test/runtime-ports 2>/dev/null ;;
esac
exit $code
EOF
chmod +x /shim/*
'''

# A healthy pilot host: SELinux enforcing, firewalld and chronyd fine, rsyslog writing the archive, valid configs
# and secrets. Every value is fictional.
HEALTHY = r'''set -e
echo Enforcing > /etc/isp-test/selinux; touch /etc/isp-test/chrony-synced /etc/isp-test/active-firewalld
cp -a /bundle-src /var/tmp/isp-deploy
mkdir -p /etc/isp-log-platform/secrets
sed 's#archive_timezone: Asia/Karachi#archive_timezone: UTC#' /var/tmp/isp-deploy/ansible/../examples/platform.example.yaml \
  > /etc/isp-log-platform/platform.yaml
cp /var/tmp/isp-deploy/examples/devices.example.yaml /etc/isp-log-platform/devices.yaml
for s in catalog-password monitor-password; do
  printf 'fictional-%s\n' "$s" > /etc/isp-log-platform/secrets/$s; chmod 0640 /etc/isp-log-platform/secrets/$s
done
printf 'module(load="imuxsock")\n*.* /var/log/messages\n' > /etc/rsyslog.conf
rsyslogd
mkdir -p /srv/log-archive/2026/11/29/12 && touch /srv/log-archive/2026/11/29/12/00.log
# STAND-IN for the server's mail relay on 127.0.0.1:25 (isp-monitor sends a start email).
setsid nohup python3 -I /etc/isp-test/smtp_catcher.py /var/log/isp-test/mail >/dev/null 2>&1 </dev/null &
'''


SMTP_CATCHER = e2e_pipeline.SMTP_CATCHER.replace('("127.0.0.1", 2525)', '("127.0.0.1", 25)')


def container(bundle, mounts=MOUNTS):
    tmpfs = {m: "size=64g" for m in mounts}
    cid = e.create("isp-e2e-deploy", {
        "Image": deploy_image.ensure_image(), "Cmd": ["sleep", "infinity"],
        "HostConfig": {"NetworkMode": "none", "Tmpfs": tmpfs, "Binds": [f"{bundle}:/bundle-src:ro"]},
    })
    e.start(cid)
    e.shell(cid, STAND_INS)
    e.put_text(cid, "/etc/isp-test/smtp_catcher.py", SMTP_CATCHER)
    return cid


def deploy(cid, extra=""):
    return e.shell(cid, f"{DEPLOY} {extra} 2>&1", check=False, timeout=900)


def case(bundle, name, breakage, expect, mounts=MOUNTS):
    """A healthy host with one thing broken: preflight must refuse, name the problem and change nothing."""
    cid = container(bundle, mounts)
    try:
        e.shell(cid, HEALTHY)
        if breakage:
            e.shell(cid, breakage)
        code, text = deploy(cid)
        unchanged = e.shell(cid, f"[ ! -e /var/backups/isp-log ] && {NOTHING_INSTALLED}", check=False)[0] == 0
        found = [want for want in expect if want in text]
        return {"case": name, "blocked": code != 0, "named": len(found) == len(expect), "unchanged": unchanged,
                "passed": code != 0 and len(found) == len(expect) and unchanged,
                **({} if len(found) == len(expect) else {"output": text[-1200:]})}
    finally:
        e.clean_up()


def artifact_case(bundle, name, damage, expect):
    """A healthy host with one damaged artifact: Stage 2 must stop, name it and install nothing."""
    cid = container(bundle)
    try:
        e.shell(cid, HEALTHY)
        e.shell(cid, f"cd {deploy_image.STORE}\n{damage}")
        code, text = deploy(cid)
        nothing = e.shell(cid, NOTHING_INSTALLED, check=False)[0] == 0
        named = "Artifact verification failed" in text and expect in text
        passed = code != 0 and named and nothing
        return {"case": name, "blocked": code != 0, "named": named, "nothing_installed": nothing, "passed": passed,
                **({} if passed else {"output": text[-1500:]})}
    finally:
        e.clean_up()


def deploy_again(cid):
    """A later run on the same host: its rsyslog stand-in has kept writing the archive."""
    e.shell(cid, "touch /srv/log-archive/2026/11/29/12/00.log")
    return deploy(cid)


def changed_tasks(text, role):
    """The tasks of `role` that Ansible reported as changed."""
    changed, task = [], None
    for line in text.splitlines():
        if line.startswith("TASK ["):
            task = line[6:line.index("]")]
        elif line.startswith("changed:") and task and task.startswith(role + " : "):
            changed.append(task)
    return sorted(set(changed))


def installed(cid):
    """What Stage 2 must leave: the pinned packages and Kafka, our packages, nothing enabled."""
    checks = {
        "pinned_rocky_packages": "rpm -q java-21-openjdk-headless-21.0.13.1.2-1.2.el9 chrony-4.8-1.el9 tar-1.34-13.el9_8 "
                                 "zstd-1.5.5-1.el9 smartmontools-7.2-11.el9 firewalld-1.3.4-20.el9_8",
        "postgresql_18_7": "/usr/pgsql-18/bin/postgres --version | grep -q ' 18\\.7'",
        "kafka_4_3_2": "/opt/kafka/bin/kafka-topics.sh --version | grep -q '^4\\.3\\.2'",
        "platform_packages": "[ $(rpm -qa | grep -c '^isp-') -eq 6 ]",
        "rpm_install_enabled_nothing": "! ls /etc/systemd/system/*.wants/ 2>/dev/null | grep -Eq '^(isp-|postgresql)'",
    }
    return {name: e.shell(cid, script, check=False)[0] == 0 for name, script in checks.items()}


def configured(cid):
    """What Stage 3's first half must leave (offline for SELinux and firewalld; nothing started)."""
    conf = "/etc/isp-log-platform"
    rules = "firewall-offline-cmd --zone=public --list-rich-rules"
    checks = {
        "accounts": "getent group isp-monitor-ops && id -u kafka",
        "data_private": "[ \"$(stat -c '%U %a' /data/parquet /data/quarantine /var/lib/kafka/data | tr '\\n' ,)\" = "
                        "'isp-writer 700,isp-writer 700,kafka 700,' ]",
        "config_readable_by_services": f"runuser -u isp-forward -- cat {conf}/platform.yaml {conf}/devices.yaml",
        "secrets_one_reader_each":
            f"runuser -u isp-writer -- cat {conf}/secrets/catalog-password && "
            f"runuser -u isp-monitor -- cat {conf}/secrets/monitor-password && "
            f"! runuser -u isp-forward -- cat {conf}/secrets/catalog-password && "
            f"! runuser -u isp-writer -- cat {conf}/secrets/monitor-password",
        "alert_rules": f"test -s {conf}/alert-rules.yaml",
        # Step 1.12c3b: deploy-owned, root-owned, readable by the services, writable by none of them.
        "selftest_file_root_owned": f"[ \"$(stat -c '%U:%G %a' {conf}/selftest.yaml)\" = 'root:root 644' ] && "
                                    + " && ".join(f"runuser -u {a} -- cat {conf}/selftest.yaml >/dev/null && "
                                                  f"! runuser -u {a} -- test -w {conf}/selftest.yaml"
                                                  for a in ("isp-forward", "isp-worker", "isp-writer", "isp-monitor")),
        "selinux_offline": "semodule -l | grep -qx isp_platform && semodule -l | grep -qx isp_forward && "
                           "semanage port -l | grep -Eq '^isp_forward_port_t +tcp +5514'",
        "firewalld_monitor_mode": f"[ $({rules} | grep -c isp-l1-unknown) -eq 4 ] && ! {rules} | grep -q ' drop' && "
                                  "! firewall-offline-cmd --zone=public --list-ports | grep -Eq '514|9092|5432' && "
                                  "firewall-offline-cmd --check-config",
        "kafka_loopback_only": "grep -qx 'listeners=PLAINTEXT://127.0.0.1:9092,CONTROLLER://127.0.0.1:9093' "
                               "/etc/kafka/server.properties",
        "cpu_caps_from_cores":
            "n=$(nproc); q() { v=$((n * $1)); [ $v -lt 100 ] && v=100; echo $v; }; d=/etc/systemd/system; "
            "grep -qx \"CPUQuota=$(q 50)%\" $d/isp-ingest-worker.service.d/50-isp-host.conf && "
            "grep -qx \"CPUQuota=$(q 25)%\" $d/isp-forward.service.d/50-isp-host.conf && "
            "! grep -q CPUQuota $d/isp-monitor.service.d/50-isp-host.conf",
        "ordered_after_postgresql": "grep -qx After=postgresql-18.service "
                                    "/etc/systemd/system/isp-quarantine-store.service.d/50-isp-host.conf",
        "units_verify": "systemd-analyze verify --man=no isp-forward.service isp-ingest-worker.service "
                        "isp-segment-writer@0.service isp-quarantine-store.service isp-monitor.service kafka.service",
    }
    return {name: e.shell(cid, f"export PATH=/shim:$PATH; {script}", check=False)[0] == 0
            for name, script in checks.items()}


def services(cid):
    """What Stage 3's second half must leave: Kafka and PostgreSQL set up (started by the stand-in)."""
    kafka = "/opt/isp-log-platform/bin/isp-kafka topics --config /etc/isp-log-platform/platform.yaml"
    query = lambda sql: f"cd /tmp && runuser -u postgres -- psql -XAt -d isp_log_catalog -c \"{sql}\""
    login = lambda role, secret: (f"PGPASSWORD=$(cat /etc/isp-log-platform/secrets/{secret}) psql -XAtw -h 127.0.0.1 "
                                  f"-U {role} -d isp_log_catalog -c 'SELECT 1'")
    checks = {
        "topics_match_the_config": kafka,
        "loopback_only": "[ $(ss -Hltn | awk '$4 ~ /:(9092|9093|5432)$/' | wc -l) -ge 3 ] && "
                         "! ss -Hltn | awk '$4 ~ /:(9092|9093|5432)$/ {print $4}' | grep -Evq '127\\.0\\.0\\.1'",
        "schema_version_12": query("SELECT max(version) FROM isp_catalog.schema_migrations") + " | grep -qx 12",
        "migrator_not_superuser":
            query("SELECT rolsuper FROM pg_roles WHERE rolname = 'isp_log_migrator'") + " | grep -qx f",
        "service_roles_log_in": login("isp_log_writer", "catalog-password") + " && "
                                + login("isp_log_monitor", "monitor-password"),
        "service_roles_least_privilege":
            query("SELECT count(*) FROM pg_roles WHERE rolname IN ('isp_log_writer','isp_log_monitor') AND NOT "
                  "(rolsuper OR rolcreaterole OR rolcreatedb)") + " | grep -qx 2 && " +
            query("SELECT pg_has_role('isp_log_writer','catalog_writer','member') AND NOT "
                  "pg_has_role('isp_log_writer','monitor_writer','member')") + " | grep -qx t",
        "inventory_loaded": query("SELECT count(*) > 0 FROM isp_catalog.devices") + " | grep -qx t",
    }
    return {name: e.shell(cid, script, check=False)[0] == 0 for name, script in checks.items()}


START_ORDER = ["postgresql-18", "kafka", "isp-segment-writer@0", "isp-segment-writer@1", "isp-segment-writer@2",
               "isp-segment-writer@3", "isp-quarantine-store", "isp-ingest-worker", "isp-forward", "isp-monitor"]
READY_PORTS = [9610, 9611, 9612, 9613, 9630, 9599, 9598, 9620]


def started(cid):
    """Stage 4: every service started once, in order, enabled, and answering /ready with 200."""
    log = e.shell(cid, "cat /etc/isp-test/systemctl-stand-in.log", check=False)[1].splitlines()
    starts = [line.split()[1].removesuffix(".service") for line in log if line.startswith("start ")]
    enabled = e.shell(cid, "sort -u /etc/isp-test/enabled", check=False)[1].split()
    ready = {port: e.shell(cid, f"python3 -I -c \"import urllib.request as u; "
                                f"print(u.urlopen('http://127.0.0.1:{port}/ready', timeout=5).status)\"",
                           check=False)[1].strip() for port in READY_PORTS}
    # Stage 3 already starts Kafka and PostgreSQL (topics and migrations need them); Stage 4 needs both running
    # before the first platform service, then the platform services in the spec's order.
    platform = [s for s in starts if s.startswith("isp-")]
    first = starts.index(platform[0]) if platform else len(starts)
    in_order = platform == START_ORDER[2:] and {"postgresql-18", "kafka"} <= set(starts[:first])
    return {"started_in_order": in_order, "start_log": starts,
            "all_enabled": sorted(enabled) == sorted(START_ORDER),
            "all_ready": all(v == "200" for v in ready.values()), "ready": ready,
            "start_email": e.shell(cid, "grep -lq 'isp-monitor started' /var/log/isp-test/mail/*.eml",
                                   check=False)[0] == 0}


SELFTEST_COUNTS = ("cd /tmp && runuser -u postgres -- psql -XAt -d isp_log_catalog -c \"SELECT "
                   "(SELECT count(*) FROM isp_catalog.segments WHERE tenant_id = '_selftest') || ' ' || "
                   "(SELECT count(*) FROM isp_catalog.quarantined_records WHERE tenant_id = '_selftest')\"")


def metrics(cid, port):
    return e.shell(cid, f"python3 -I -c \"import urllib.request as u; "
                        f"print(u.urlopen('http://127.0.0.1:{port}/metrics', timeout=5).read().decode())\"",
                   check=False)[1]


def smoked(cid, run_text):
    """Stage 5: the self-test went the whole way, by loopback only, and is kept out of everything it must be."""
    report = e.shell(cid, "tail -n 40 $(ls -t /var/log/isp-log/deploy-*.txt | head -1)", check=False)[1]
    worker, forward = metrics(cid, 9599), metrics(cid, 9598)
    infos = {line for port in (9598, 9599, 9620) for line in metrics(cid, port).splitlines()
             if line.startswith("isp_inventory_info{")}
    return {
        "proven_this_run": "went isp-forward -> Kafka -> worker -> Parquet -> catalog" in report,
        "counts": e.shell(cid, SELFTEST_COUNTS, check=False)[1].strip(),
        "not_through_rsyslog": e.shell(cid, "! grep -rq ISP-SELFTEST /srv/log-archive", check=False)[0] == 0,
        "not_in_allowlist": e.shell(cid, "! firewall-offline-cmd --info-ipset=isp-log-routers-v4 | grep -q 198.51.100.254",
                                    check=False)[0] == 0,
        "not_in_device_counts": 'device_id="_selftest"' not in worker and "198.51.100.254" not in forward,
        "services_agree": len(infos) == 1 and 'selftest="true"' in next(iter(infos), ""),
    }


def restarts(cid):
    return [line for line in e.shell(cid, "cat /etc/isp-test/systemctl-stand-in.log", check=False)[1].splitlines()
            if line.startswith("restart ")]


def cluster_id(cid):
    return e.shell(cid, "grep cluster.id /var/lib/kafka/data/meta.properties", check=False)[1].strip()


def healthy_runs(bundle):
    """Dry run: the plan and no change. Full run (stages 0, 1, 2 and 7): a backup, the dependencies and a report.
    A second run changes nothing in Stage 2."""
    cid = container(bundle)
    try:
        e.shell(cid, HEALTHY)
        syntax = e.shell(cid, "cd /var/tmp/isp-deploy/ansible && ansible-playbook -i localhost, --syntax-check site.yml",
                         check=False)[0] == 0
        code, text = deploy(cid, "--dry-run")
        dry = {"exit": code, "plan": "Preflight failures: 0" in text and "first install" in text,
               "unchanged": e.shell(cid, f"[ ! -e /var/backups/isp-log ] && {NOTHING_INSTALLED}", check=False)[0] == 0}
        code, text = deploy(cid)
        backups = e.shell(cid, "ls -d /var/backups/isp-log/*/ | wc -l", check=False)[1].strip()
        backed_up = e.shell(cid, "b=$(ls -d /var/backups/isp-log/*/ | head -1); "
                                 "test -f $b/etc/rsyslog.conf && test -f $b/etc/isp-log-platform/platform.yaml && "
                                 "[ \"$(stat -c %a $b)\" = 700 ]", check=False)[0] == 0
        report = e.shell(cid, "ls /var/log/isp-log/deploy-*.txt | wc -l; grep -c 'rsyslog:  not touched' "
                              "/var/log/isp-log/deploy-*.txt", check=False)[1].split()
        run_log = e.shell(cid, "ls /var/log/isp-log/deploy-run-*.log | wc -l", check=False)[1].strip()
        if code != 0:
            return {"case": "healthy host", "passed": False, "dry_run": dry, "full_run": {"exit": code},
                    "output": text[-3500:]}
        stage2 = installed(cid)
        stage3 = configured(cid)
        stage3_services = services(cid)
        stage4 = started(cid)
        stage5 = smoked(cid, text)
        formatted = cluster_id(cid)
        first_changes = len(changed_tasks(text, "dependencies"))
        # A second run backs up and reports again (every run does) and changes nothing else.
        again, second = deploy_again(cid)
        if again != 0:
            return {"case": "healthy host", "passed": False, "second_run_exit": again, "output": second[-3500:]}
        second_changes = changed_tasks(second, "dependencies")
        second_configure = changed_tasks(second, "configure_host") + changed_tasks(second, "configure_services") \
            + changed_tasks(second, "start")
        second_restarts = restarts(cid)
        report2 = e.shell(cid, "tail -n 40 $(ls -t /var/log/isp-log/deploy-*.txt | head -1)", check=False)[1]
        repeat = {"said_not_reproven": "already existed (catalog lookup); the path was not re-proven" in report2.replace("\n", " ")
                  or "the path was not\n      re-proven" in report2 or "not re-proven" in report2,
                  "no_extra_rows": e.shell(cid, SELFTEST_COUNTS, check=False)[1].strip() == stage5["counts"]}
        still_ready = started(cid)["all_ready"]
        same_cluster = formatted != "" and cluster_id(cid) == formatted
        dumped = e.shell(cid, "ls /var/backups/isp-log/*/isp_log_catalog.dump", check=False)[0] == 0
        # A changed inventory is applied to the firewall again; an opened internal port stops the run.
        e.shell(cid, "sed -i 's/192\\.0\\.2\\.12\\b/192.0.2.99/' /etc/isp-log-platform/devices.yaml && "
                     "sed -i 's/^config_version: 1$/config_version: 2/' /etc/isp-log-platform/devices.yaml")
        changed_exit, third = deploy_again(cid)
        reapplied = changed_exit == 0 and any("firewalld" in t for t in changed_tasks(third, "configure_host")) and \
            e.shell(cid, "firewall-offline-cmd --info-ipset=isp-log-routers-v4 | grep -q 192.0.2.99", check=False)[0] == 0 \
            and "TASK [configure_services : The device inventory]" in third \
            and any("inventory" in t for t in changed_tasks(third, "configure_services"))
        e.shell(cid, "firewall-offline-cmd --zone=public --add-port=9092/tcp")
        exposed_exit, fourth = deploy_again(cid)
        exposed_blocked = exposed_exit != 0 and "opens port 9092" in fourth
        full = {"exit": code, "backed_up": backed_up and backups == "1", "report": report == ["1", "1"],
                "run_logs": run_log, "stage2": stage2, "stage2_changes_first_run": first_changes,
                "second_run_exit": again, "stage2_changes_second_run": second_changes,
                "stage3": stage3, "stage3_changes_second_run": second_configure,
                "stage3_services": stage3_services, "kafka_not_reformatted": same_cluster,
                "stage4": stage4, "second_run_restarts": second_restarts, "ready_after_second_run": still_ready,
                "stage5": stage5, "stage5_repeat": repeat,
                "catalog_dumped_on_second_run": dumped,
                "changed_inventory_reapplied": reapplied, "opened_internal_port_blocked": exposed_blocked,
                **({} if reapplied else {"third_run": {"exit": changed_exit, "output": third[-2500:]}})}
        passed = syntax and dry["exit"] == 0 and dry["plan"] and dry["unchanged"] and code == 0 and full["backed_up"] \
            and full["report"] and all(stage2.values()) and first_changes > 0 and again == 0 and not second_changes \
            and all(stage3.values()) and not second_configure and all(stage3_services.values()) \
            and same_cluster and dumped and reapplied \
            and all(v for k, v in stage4.items() if k not in ("start_log", "ready")) \
            and not second_restarts and still_ready \
            and all(v for k, v in stage5.items() if k != "counts") and stage5["counts"] == "1 1" and all(repeat.values()) and exposed_blocked
        return {"case": "healthy host", "syntax_check": syntax, "dry_run": dry, "full_run": full, "passed": passed,
                **({} if passed else {"output": text[-1500:]})}
    finally:
        e.clean_up()


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--bin-dir", type=Path, default=e.ROOT / "target/x86_64-unknown-linux-musl/release")
    parser.add_argument("--report", type=Path)
    args = parser.parse_args()
    rows = []
    with tempfile.TemporaryDirectory(prefix="isp-e2e-deploy-") as work:
        bundle = Path(work) / "bundle"
        subprocess.run(["bash", str(e.ROOT / "deploy/deploy.sh"), "--target", "pilot", "--version", VERSION,
                        "--build-bundle", str(bundle)], check=True, capture_output=True,
                       env={"ISP_BIN_DIR": str(args.bin_dir.resolve()), "PATH": "/usr/bin:/bin"})
        # The example configs travel with the test only; a real target brings its own.
        (bundle / "examples").mkdir()
        for name in ("platform.example.yaml", "devices.example.yaml"):
            (bundle / "examples" / name).write_text((e.ROOT / "configs" / name).read_text())
        for path in bundle.rglob("*"):
            path.chmod(0o755 if path.is_dir() or path.suffix in ("", ".sh") else 0o644)
        try:
            deploy_image.ensure_image()
            rows.append(healthy_runs(bundle))
            kafka = "kafka/kafka_2.13-4.3.2.tgz"
            rows.append(artifact_case(bundle, "damaged Kafka tarball", f"echo x >> {kafka}",
                                      "SHA512 does not match the pin"))
            rows.append(artifact_case(bundle, "damaged Kafka signature",
                                      f"printf 'not a signature\\n' > {kafka}.asc", ".asc signature does not verify"))
            rows.append(artifact_case(bundle, "damaged PGDG package",
                                      "echo x >> $(ls pgdg/postgresql18-server-*.rpm)", "SHA256 does not match the pin"))
            rows.append(artifact_case(bundle, "damaged Rocky package",
                                      "f=$(ls rocky/zstd-*.rpm); printf 'XXXX' | dd of=$f bs=1 seek=$(( $(stat -c %s $f) / 2 )) "
                                      "conv=notrunc status=none", "not signed by RPM-GPG-KEY-Rocky-9, or damaged"))
            rows.append(case(bundle, "SELinux permissive", "echo Permissive > /etc/isp-test/selinux",
                             ["SELinux is Permissive"]))
            rows.append(case(bundle, "no mail relay", "pkill -f '[s]mtp_catcher'; sleep 1",
                             ["no mail relay answers on 127.0.0.1:25"]))
            rows.append(case(bundle, "a firewall rule only at runtime", "echo 8443/tcp > /etc/isp-test/runtime-ports",
                             ["cannot be reloaded safely", "runtime only (a reload drops it): zone public ports: 8443/tcp"]))
            rows.append(case(bundle, "missing mount", "", ["/data/quarantine is not a mount point"],
                             mounts=[m for m in MOUNTS if m != "/data/quarantine"]))
            rows.append(case(bundle, "port in use",
                             "setsid nohup python3 -m http.server 5432 --bind 0.0.0.0 >/dev/null 2>&1 </dev/null & sleep 2",
                             ["port 5432 is in use"]))
            rows.append(case(bundle, "data on the archive's filesystem",
                             "rm -rf /srv/log-archive/* && mkdir -p /data/parquet/archive/2026/11/29/12 && "
                             "touch /data/parquet/archive/2026/11/29/12/00.log && umount /srv/log-archive 2>/dev/null; "
                             "rmdir /srv/log-archive 2>/dev/null; ln -sfn /data/parquet/archive /srv/log-archive",
                             ["/data/parquet is on the rsyslog archive's filesystem"],
                             mounts=[m for m in MOUNTS if m != "/srv/log-archive"]))
            rows.append(case(bundle, "bad config", "echo 'devices: [' >> /etc/isp-log-platform/devices.yaml",
                             ["does not validate"]))
            rows.append(case(bundle, "artifact checksum", "echo 0000 >> /var/tmp/isp-deploy/rpms/$(ls /var/tmp/isp-deploy/rpms | head -1)",
                             ["do not match SHA256SUMS"]))
            rows.append(case(bundle, "archive not written", "touch -d '10 minutes ago' /srv/log-archive/2026/11/29/12/00.log",
                             ["no archive file under the archive root"]))
            rows.append(case(bundle, "every problem in one run",
                             "echo Permissive > /etc/isp-test/selinux; rm /etc/isp-test/active-firewalld; "
                             "rm /etc/isp-log-platform/secrets/monitor-password",
                             ["SELinux is Permissive", "firewalld is inactive", "monitor-password is missing"]))
        finally:
            e.clean_up()
    passed = all(row["passed"] for row in rows)
    for row in rows:
        print(json.dumps(row), flush=True)
    print(f"{sum(r['passed'] for r in rows)} of {len(rows)} deploy cases passed")
    if args.report:
        args.report.write_text(json.dumps(rows, indent=1) + "\n")
    return 0 if passed else 1


if __name__ == "__main__":
    sys.exit(main())
