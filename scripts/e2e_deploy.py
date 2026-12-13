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
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import deploy_image  # noqa: E402
import e2e_pipeline  # noqa: E402
import e2e_forward as e  # noqa: E402

# The newest catalog migration, as deploy.sh writes it into a bundle's SCHEMA_VERSION.
NEWEST_MIGRATION = max(int(p.name[:4]) for p in (e.ROOT / "migrations").glob("[0-9][0-9][0-9][0-9]_*.sql"))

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
  "is-active rsyslog") if pgrep -x rsyslogd >/dev/null; then echo active; exit 0; fi; echo inactive; exit 3 ;;
  "restart rsyslog")
    pkill -x rsyslogd; for i in $(seq 40); do pgrep -x rsyslogd >/dev/null || break; sleep 0.25; done; rsyslogd ;;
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
# The RPM gains isp-search and isp-api in part 2.10. Until then their optional sections are left out: isp-monitor
# would poll services that are not installed, and preflight would demand search's secret.
sed -e 's#archive_timezone: Asia/Karachi#archive_timezone: UTC#' -e '/^search:/,/^[a-z]/{/^search:/d;/^[a-z]/!d}' \
  -e '/^api:/,/^[a-z]/{/^api:/d;/^[a-z]/!d}' \
  /var/tmp/isp-deploy/ansible/../examples/platform.example.yaml > /etc/isp-log-platform/platform.yaml
if grep -Eq '^(search|api):' /etc/isp-log-platform/platform.yaml; then echo 'optional section left in' >&2; exit 1; fi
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


def container(bundle, mounts=MOUNTS, binds=()):
    tmpfs = {m: "size=64g" for m in mounts}
    cid = e.create("isp-e2e-deploy", {
        "Image": deploy_image.ensure_image(), "Cmd": ["sleep", "infinity"],
        "HostConfig": {"NetworkMode": "none", "Tmpfs": tmpfs, "Binds": [f"{bundle}:/bundle-src:ro", *binds]},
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
        "schema_version_newest": query("SELECT max(version) FROM isp_catalog.schema_migrations")
                                 + f" | grep -qx {NEWEST_MIGRATION}",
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


# Step 1.12d: a server's rsyslog, as far as the archive and the forward are concerned (fictional lines only).
ARCHIVING_RSYSLOG = r'''set -e
cat > /etc/rsyslog.conf <<'EOF'
global(workDirectory="/var/lib/rsyslog" maxMessageSize="8k")
module(load="imuxsock")
module(load="imudp")
input(type="imudp" port="514")
$IncludeConfig /etc/rsyslog.d/*.conf
$template IspArchive,"/srv/log-archive/%$YEAR%/%$MONTH%/%$DAY%/%$HOUR%/%$MINUTE%.log"
*.* ?IspArchive;RSYSLOG_TraditionalFileFormat
EOF
pkill -x rsyslogd || true; sleep 1; rsyslogd
setsid nohup bash -c 'i=0; while true; do i=$((i+1)); logger -n 127.0.0.1 -P 514 -d -t EXAMPLE-ADM-R1 "fictional line $i"; sleep 0.2; done' >/dev/null 2>&1 </dev/null &
sleep 3
'''
# The local sender of fictional lines, as ARCHIVING_RSYSLOG starts it; the watchdog case stops and restarts it.
SENDER = ARCHIVING_RSYSLOG.splitlines()[-2]
STOP_SENDER = "pkill -f '[f]ictional line'"
CONNECT = DEPLOY + " --connect-logs"


def connect_case(bundle):
    """Stage 6 (Step 1.12d): typed confirmation, connect, a rerun that changes nothing, and an automatic rollback.
    The watchdog runs 30 s here instead of 120 s. Its router-lines check is off for the connect, because a single
    container cannot send from router addresses (the pilot can); it is turned on to force the rollback."""
    cid = container(bundle, MOUNTS + ["/var/lib/rsyslog"])
    sh = lambda script: e.shell(cid, script, check=False)
    try:
        e.shell(cid, HEALTHY)
        e.shell(cid, ARCHIVING_RSYSLOG)
        first, text = deploy(cid)
        if first != 0:
            return {"case": "connect the logs", "passed": False, "deploy_exit": first, "output": text[-2500:]}
        settings = "/var/tmp/isp-deploy/ansible/group_vars/all.yml"
        sh(f"sed -i 's/^isp_connect_watch_seconds: .*/isp_connect_watch_seconds: 30/; "
           f"s/^isp_connect_require_router_lines: .*/isp_connect_require_router_lines: false/' {settings}")
        pid = lambda: sh("pgrep -x rsyslogd")[1].strip()
        snippet = lambda: sh("test -e /etc/rsyslog.d/90-forward-isp-platform.conf")[0] == 0
        archive_fresh = lambda: sh("n=$(find /srv/log-archive -name '*.log' -printf '%T@\\n' | sort -n | tail -1); "
                                   "[ $(( $(date +%s) - ${n%.*} )) -le 30 ]")[0] == 0
        report = lambda: sh("cat $(ls -t /var/log/isp-log/connect-*.txt 2>/dev/null | head -1) 2>/dev/null")[1]

        before = pid()
        code, text = e.shell(cid, f"echo no | {CONNECT} 2>&1", check=False, timeout=900)
        refused = {"exit": code, "said": "not confirmed; nothing was changed" in text, "no_snippet": not snippet(),
                   "rsyslog_not_restarted": pid() == before}

        code, text = e.shell(cid, f"echo CONNECT | {CONNECT} 2>&1", check=False, timeout=900)
        forwarded = sh("python3 -I -c \"import urllib.request as u; print(u.urlopen('http://127.0.0.1:9598/metrics')"
                       ".read().decode())\" | awk '$1 == \"isp_forward_lines_received_total\" {print $2}'")[1].strip()
        connected = {"exit": code, "snippet": snippet(), "rsyslog_restarted": pid() != before,
                     "archive_written": archive_fresh(), "forwarded_lines": forwarded,
                     "report": "CONNECTED" in report(), **({} if code == 0 else {"output": text[-2500:]})}

        after = pid()
        code, text = e.shell(cid, f"echo CONNECT | {CONNECT} 2>&1", check=False, timeout=900)
        again = {"exit": code, "already": "already connected" in text, "rsyslog_not_restarted": pid() == after}

        # rollback.sh --disconnect-logs: a wrong word changes nothing; DISCONNECT removes the forward only.
        disconnect = ("PATH=/shim:$PATH bash /var/tmp/isp-deploy/rollback.sh --target pilot --local "
                      "--bundle /var/tmp/isp-deploy --disconnect-logs")
        before_disconnect = pid()
        code_no, _ = e.shell(cid, f"echo no | {disconnect} 2>&1", check=False, timeout=900)
        kept = snippet() and pid() == before_disconnect
        code, text = e.shell(cid, f"echo DISCONNECT | {disconnect} 2>&1", check=False, timeout=900)
        disconnected = {"exit": code, "refused_without_the_word": code_no != 0 and kept, "removed": not snippet(),
                        "rsyslog_restarted": pid() != before_disconnect, "archive_written": archive_fresh(),
                        "forward_still_running": sh("pgrep -f isp-forward >/dev/null")[0] == 0,
                        "report": "DISCONNECTED" in sh("cat $(ls -t /var/log/isp-log/disconnect-*.txt | head -1)")[1],
                        **({} if code == 0 else {"output": text[-2000:]})}

        # Force a watchdog failure: require router lines, which this container cannot send.
        sh(f"rm -f /etc/rsyslog.d/90-forward-isp-platform.conf; sed -i "
           f"'s/^isp_connect_require_router_lines: .*/isp_connect_require_router_lines: true/' {settings}")
        code, text = e.shell(cid, f"echo CONNECT | {CONNECT} 2>&1", check=False, timeout=900)
        rolled = {"exit": code, "named": "no line from a real router reached the platform" in text,
                  "rolled_back": "rolled back" in text and not snippet(), "archive_written": archive_fresh(),
                  "report": "ROLLED BACK" in report()}
        passed = refused["exit"] != 0 and all(v for k, v in refused.items() if k != "exit") \
            and connected["exit"] == 0 and all(connected[k] for k in ("snippet", "rsyslog_restarted",
                                                                       "archive_written", "report")) \
            and int(float(forwarded or 0)) > 0 \
            and again["exit"] == 0 and again["already"] and again["rsyslog_not_restarted"] \
            and rolled["exit"] != 0 and all(v for k, v in rolled.items() if k != "exit") \
            and disconnected["exit"] == 0 and all(v for k, v in disconnected.items() if k not in ("exit", "output"))
        return {"case": "connect the logs", "passed": passed, "refused": refused, "connected": connected,
                "again": again, "disconnected": disconnected, "rolled_back": rolled}
    finally:
        e.clean_up()


def release_bundle(bundle, bin_dir, version, work):
    """A copy of `bundle` as release `version`: its RPMs rebuilt with that version, its sums renewed."""
    import shutil
    import e2e_rpm
    rpms = Path(work) / f"rpms-{version}"
    old, e2e_rpm.OUT = e2e_rpm.OUT, rpms
    try:
        built, names, log = e2e_rpm.build(bin_dir.resolve(), version)
    finally:
        e2e_rpm.OUT = old
    if not built:
        raise e.Failure(f"building {version} RPMs failed: {log[-500:]}")
    out = Path(work) / f"bundle-{version}"
    shutil.copytree(bundle, out)
    for path in (out / "rpms").glob("*.rpm"):
        path.unlink()
    for path in rpms.glob("*.rpm"):
        shutil.copy(path, out / "rpms" / path.name)
    (out / "VERSION").write_text(version + "\n")
    subprocess.run(["bash", "-c", "find rpms bin VERSION SCHEMA_VERSION -type f -print0 | sort -z | xargs -0 sha256sum "
                    "> SHA256SUMS"], cwd=out, check=True)
    for path in out.rglob("*"):
        path.chmod(0o755 if path.is_dir() or path.suffix in ("", ".sh") else 0o644)
    return out


def version_rollback_case(bundle, bin_dir, work):
    """rollback.sh --to (owner, 3 Dec 2026): release 0.1.1 is deployed, then rolled back to 0.1.0 from 0.1.0's own
    bundle. Refused, changing nothing, when the catalog has a migration that 0.1.0 does not know (here a 0.1.0
    bundle that says its newest migration is 11); done when it knows them all."""
    newer = release_bundle(bundle, bin_dir, "0.1.1", work)
    cid = container(newer, binds=[f"{bundle}:/bundle-prev:ro"])
    sh = lambda script: e.shell(cid, script, check=False)
    versions = lambda: sorted(set(sh("rpm -qa --qf '%{VERSION}\\n' 'isp-*'")[1].split()))
    rollback = ("PATH=/shim:$PATH bash /var/tmp/isp-deploy/rollback.sh --target pilot --local --to 0.1.0 "
                f"--artifacts {deploy_image.STORE} --offline-test-host --bundle")
    try:
        e.shell(cid, HEALTHY)
        first, text = deploy(cid)
        if first != 0 or versions() != ["0.1.1"]:
            return {"case": "roll back a version", "passed": False, "deploy_exit": first, "versions": versions(),
                    "output": text[-2500:]}
        # The refused case: the catalog is at the newest migration, the bundle says its newest is 11.
        sh("cp -a /bundle-prev /var/tmp/prev-11 && cp -a /var/tmp/isp-deploy/examples /var/tmp/prev-11/ 2>/dev/null; "
           "cd /var/tmp/prev-11 && echo 11 > SCHEMA_VERSION && find rpms bin VERSION SCHEMA_VERSION -type f -print0 "
           "| sort -z | xargs -0 sha256sum > SHA256SUMS")
        sh("touch /srv/log-archive/2026/11/29/12/00.log")
        backups = lambda: sh("ls -d /var/backups/isp-log/*/ | wc -l")[1].strip()
        before_backups, before_log = backups(), sh("wc -l < /etc/isp-test/systemctl-stand-in.log")[1].strip()
        code, text = e.shell(cid, f"{rollback} /var/tmp/prev-11 2>&1", check=False, timeout=900)
        refused = {"exit": code, "named": "newer than this release (11)" in text, "still_0_1_1": versions() == ["0.1.1"],
                   "nothing_restarted": sh(f"tail -n +{int(before_log) + 1} /etc/isp-test/systemctl-stand-in.log"
                                           " | grep -c '^restart'")[1].strip() == "0",
                   "no_new_backup": backups() == before_backups}
        # The allowed case: 0.1.0 knows every migration.
        sh("cp -a /bundle-prev /var/tmp/prev && cp -a /var/tmp/isp-deploy/examples /var/tmp/prev/ 2>/dev/null; true")
        sh("touch /srv/log-archive/2026/11/29/12/00.log")
        mark = sh("wc -l < /etc/isp-test/systemctl-stand-in.log")[1].strip()
        code, text = e.shell(cid, f"{rollback} /var/tmp/prev 2>&1", check=False, timeout=900)
        restarted = [line.split()[1].removesuffix(".service") for line in
                     sh(f"tail -n +{int(mark) + 1} /etc/isp-test/systemctl-stand-in.log")[1].splitlines()
                     if line.startswith("restart isp-")]
        done = {"exit": code, "now_0_1_0": versions() == ["0.1.0"], "restarted_in_order": restarted == START_ORDER[2:],
                "all_ready": started(cid)["all_ready"], "backup_kept": int(backups()) == int(before_backups) + 1,
                **({} if code == 0 else {"output": text[-2500:]})}
        passed = refused["exit"] != 0 and all(v for k, v in refused.items() if k != "exit") \
            and done["exit"] == 0 and all(v for k, v in done.items() if k not in ("exit", "output"))
        return {"case": "roll back a version", "passed": passed, "refused_across_a_migration": refused,
                "rolled_back": done, **({} if passed else {"restarted": restarted})}
    finally:
        e.clean_up()


def watchdog_case(bundle):
    """Stage 6's watchdog against false and missed rollbacks (owner, 4 Dec 2026): a healthy archive connects; an
    archive already quiet before the restart connects without a rollback; an archive that stops after the
    restart rolls back. The router-lines check is off (one container cannot send from router addresses)."""
    cid = container(bundle, MOUNTS + ["/var/lib/rsyslog"])
    sh = lambda script, **o: e.shell(cid, script, check=False, **o)
    settings = "/var/tmp/isp-deploy/ansible/group_vars/all.yml"
    disconnect = ("echo DISCONNECT | PATH=/shim:$PATH bash /var/tmp/isp-deploy/rollback.sh --target pilot --local "
                  "--bundle /var/tmp/isp-deploy --disconnect-logs --force >/dev/null 2>&1")
    snippet = lambda: sh("test -e /etc/rsyslog.d/90-forward-isp-platform.conf")[0] == 0
    report = lambda: sh("cat $(ls -t /var/log/isp-log/connect-*.txt | head -1)")[1]
    rows, out = {}, ""
    try:
        e.shell(cid, HEALTHY)
        e.shell(cid, ARCHIVING_RSYSLOG)
        first, text = deploy(cid)
        if first != 0:
            return {"case": "watchdog", "passed": False, "deploy_exit": first, "output": text[-2500:]}
        sh(f"sed -i 's/^isp_connect_watch_seconds: .*/isp_connect_watch_seconds: 30/; "
           f"s/^isp_connect_require_router_lines: .*/isp_connect_require_router_lines: false/' {settings}")

        started = time.time()
        code, out = sh(f"echo CONNECT | {CONNECT} 2>&1", timeout=900)
        rows["healthy_archive"] = {"exit": code, "connected": code == 0 and snippet() and "CONNECTED" in report(),
                                   "regular_before": '"regular": true' in report(),
                                   "seconds": round(time.time() - started)}
        sh(disconnect)

        # Already quiet before the restart: the sender stops 20 s before; no rollback.
        sh(STOP_SENDER)
        time.sleep(20)
        started = time.time()
        code, out = sh(f"echo CONNECT | {CONNECT} 2>&1", timeout=900)
        rows["quiet_before"] = {"exit": code, "not_rolled_back": code == 0 and snippet() and "CONNECTED" in report(),
                                "said_quiet": "quiet before the restart" in report(),
                                "seconds": round(time.time() - started)}
        sh(disconnect)

        # Written regularly before, stops right after the restart: a 60 s watchdog must roll back.
        sh(SENDER)
        time.sleep(15)
        sh(f"sed -i 's/^isp_connect_watch_seconds: .*/isp_connect_watch_seconds: 60/' {settings}")
        before = sh("pgrep -x rsyslogd")[1].strip()
        started = time.time()
        sh(f"setsid nohup bash -c 'echo CONNECT | {CONNECT} > /tmp/connect.out 2>&1; echo $? > /tmp/connect.exit' "
           ">/dev/null 2>&1 </dev/null &")
        deadline = time.time() + 300
        while time.time() < deadline and sh("pgrep -x rsyslogd")[1].strip() in ("", before):
            time.sleep(1)
        sh(STOP_SENDER)
        while time.time() < deadline + 300 and sh("test -s /tmp/connect.exit")[0] != 0:
            time.sleep(3)
        out = sh("cat /tmp/connect.out")[1]
        rows["stops_after"] = {"exit": sh("cat /tmp/connect.exit")[1].strip(),
                               "rolled_back": "rolled back" in out and not snippet() and "ROLLED BACK" in report(),
                               "named": "then not for" in out, "seconds": round(time.time() - started)}
        passed = rows["healthy_archive"]["connected"] and rows["healthy_archive"]["regular_before"] \
            and rows["quiet_before"]["not_rolled_back"] and rows["quiet_before"]["said_quiet"] \
            and rows["stops_after"]["exit"] not in ("", "0") and rows["stops_after"]["rolled_back"] \
            and rows["stops_after"]["named"]
        return {"case": "watchdog", "passed": passed, **rows, **({} if passed else {"last_output": out[-2000:]})}
    finally:
        e.clean_up()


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
    parser.add_argument("--only", action="append", default=[], help="run only these cases, by name")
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
        cases = []
        cases.append(("healthy host", lambda: healthy_runs(bundle)))
        kafka = "kafka/kafka_2.13-4.3.2.tgz"
        cases.append(("damaged Kafka tarball", lambda: artifact_case(bundle, "damaged Kafka tarball", f"echo x >> {kafka}",
                                  "SHA512 does not match the pin")))
        cases.append(("damaged Kafka signature", lambda: artifact_case(bundle, "damaged Kafka signature",
                                  f"printf 'not a signature\\n' > {kafka}.asc", ".asc signature does not verify")))
        cases.append(("damaged PGDG package", lambda: artifact_case(bundle, "damaged PGDG package",
                                  "echo x >> $(ls pgdg/postgresql18-server-*.rpm)", "SHA256 does not match the pin")))
        cases.append(("damaged Rocky package", lambda: artifact_case(bundle, "damaged Rocky package",
                                  "f=$(ls rocky/zstd-*.rpm); printf 'XXXX' | dd of=$f bs=1 seek=$(( $(stat -c %s $f) / 2 )) "
                                  "conv=notrunc status=none", "not signed by RPM-GPG-KEY-Rocky-9, or damaged")))
        cases.append(("SELinux permissive", lambda: case(bundle, "SELinux permissive", "echo Permissive > /etc/isp-test/selinux",
                         ["SELinux is Permissive"])))
        cases.append(("connect the logs", lambda: connect_case(bundle)))
        cases.append(("watchdog", lambda: watchdog_case(bundle)))
        cases.append(("roll back a version", lambda: version_rollback_case(bundle, args.bin_dir, work)))
        cases.append(("no mail relay", lambda: case(bundle, "no mail relay", "pkill -f '[s]mtp_catcher'; sleep 1",
                         ["no mail relay answers on 127.0.0.1:25"])))
        cases.append(("a firewall rule only at runtime", lambda: case(bundle, "a firewall rule only at runtime", "echo 8443/tcp > /etc/isp-test/runtime-ports",
                         ["cannot be reloaded safely", "runtime only (a reload drops it): zone public ports: 8443/tcp"])))
        cases.append(("missing mount", lambda: case(bundle, "missing mount", "", ["/data/quarantine is not a mount point"],
                         mounts=[m for m in MOUNTS if m != "/data/quarantine"])))
        cases.append(("port in use", lambda: case(bundle, "port in use",
                         "setsid nohup python3 -m http.server 5432 --bind 0.0.0.0 >/dev/null 2>&1 </dev/null & sleep 2",
                         ["port 5432 is in use"])))
        cases.append(("data on the archive's filesystem", lambda: case(bundle, "data on the archive's filesystem",
                         "rm -rf /srv/log-archive/* && mkdir -p /data/parquet/archive/2026/11/29/12 && "
                         "touch /data/parquet/archive/2026/11/29/12/00.log && umount /srv/log-archive 2>/dev/null; "
                         "rmdir /srv/log-archive 2>/dev/null; ln -sfn /data/parquet/archive /srv/log-archive",
                         ["/data/parquet is on the rsyslog archive's filesystem"],
                         mounts=[m for m in MOUNTS if m != "/srv/log-archive"])))
        cases.append(("bad config", lambda: case(bundle, "bad config", "echo 'devices: [' >> /etc/isp-log-platform/devices.yaml",
                         ["does not validate"])))
        cases.append(("artifact checksum", lambda: case(bundle, "artifact checksum", "echo 0000 >> /var/tmp/isp-deploy/rpms/$(ls /var/tmp/isp-deploy/rpms | head -1)",
                         ["do not match SHA256SUMS"])))
        cases.append(("archive not written", lambda: case(bundle, "archive not written", "touch -d '10 minutes ago' /srv/log-archive/2026/11/29/12/00.log",
                         ["no archive file under the archive root"])))
        cases.append(("every problem in one run", lambda: case(bundle, "every problem in one run",
                         "echo Permissive > /etc/isp-test/selinux; rm /etc/isp-test/active-firewalld; "
                         "rm /etc/isp-log-platform/secrets/monitor-password",
                         ["SELinux is Permissive", "firewalld is inactive", "monitor-password is missing"])))
        unknown = [name for name in args.only if name not in [n for n, _ in cases]]
        if unknown:
            parser.error(f"unknown cases {unknown}")
        try:
            deploy_image.ensure_image()
            for name, run in cases:
                if args.only and name not in args.only:
                    continue
                started = time.time()
                row = run()
                row["seconds"] = round(time.time() - started)
                rows.append(row)
                # Each case is reported when it finishes, so a slow run can be told from a hung one.
                print(json.dumps(row), flush=True)
        finally:
            e.clean_up()
    passed = bool(rows) and all(row["passed"] for row in rows)
    print(f"{sum(r['passed'] for r in rows)} of {len(rows)} deploy cases passed")
    if args.report:
        args.report.write_text(json.dumps(rows, indent=1) + "\n")
    return 0 if passed else 1


if __name__ == "__main__":
    sys.exit(main())
