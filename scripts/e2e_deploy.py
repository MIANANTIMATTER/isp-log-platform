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
not exercised here. Fictional data only.
"""

import argparse
import json
import subprocess
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import deploy_image  # noqa: E402
import e2e_forward as e  # noqa: E402

VERSION = "0.1.0"
MOUNTS = ["/data/parquet", "/data/quarantine", "/var/lib/kafka", "/var/lib/pgsql", "/srv/log-archive"]
DEPLOY = ("PATH=/shim:$PATH bash /var/tmp/isp-deploy/deploy.sh --target pilot --version 0.1.0 --local "
          f"--artifacts {deploy_image.STORE}")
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
if [ "$1" = is-active ]; then
  if [ -e "/etc/isp-test/active-$2" ]; then echo active; exit 0; fi
  echo inactive; exit 3
fi
exit 0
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
'''


def container(bundle, mounts=MOUNTS):
    tmpfs = {m: "size=64g" for m in mounts}
    cid = e.create("isp-e2e-deploy", {
        "Image": deploy_image.ensure_image(), "Cmd": ["sleep", "infinity"],
        "HostConfig": {"NetworkMode": "none", "Tmpfs": tmpfs, "Binds": [f"{bundle}:/bundle-src:ro"]},
    })
    e.start(cid)
    e.shell(cid, STAND_INS)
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
        "nothing_enabled": "! ls /etc/systemd/system/*.wants/ 2>/dev/null | grep -Eq '^(isp-|postgresql)'",
    }
    return {name: e.shell(cid, script, check=False)[0] == 0 for name, script in checks.items()}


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
        stage2 = installed(cid)
        first_changes = len(changed_tasks(text, "dependencies"))
        # A second run backs up and reports again (every run does) and changes nothing else.
        again, second = deploy(cid)
        second_changes = changed_tasks(second, "dependencies")
        full = {"exit": code, "backed_up": backed_up and backups == "1", "report": report == ["1", "1"],
                "run_logs": run_log, "stage2": stage2, "stage2_changes_first_run": first_changes,
                "second_run_exit": again, "stage2_changes_second_run": second_changes}
        passed = syntax and dry["exit"] == 0 and dry["plan"] and dry["unchanged"] and code == 0 and full["backed_up"] \
            and full["report"] and all(stage2.values()) and first_changes > 0 and again == 0 and not second_changes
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
