#!/usr/bin/env python3
"""Step 1.12b: builds the platform's RPMs in the Rocky 9 test image, then installs and removes them in a fresh
container of the same image, and checks that both are clean.

The RPMs hold the static binaries of `make build-static`, the binaries every test ran. They are written to
target/rpm, which git ignores. The build runs as the calling user, so no file on the host belongs to root. The
test container has no network: every dependency is already in the image.
"""

import argparse
import json
import os
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import e2e_forward as e  # noqa: E402

OUT = e.ROOT / "target/rpm"
SPEC = "/src/packaging/rpm/isp-log-platform.spec"
PACKAGES = ["isp-log-platform-common", "isp-forward", "isp-ingest-worker", "isp-segment-writer", "isp-monitor",
            "isp-log-platform-cli"]
BINARIES = ["isp-forward", "isp-ingest-worker", "isp-segment-writer", "isp-monitor", "isp-catalog", "isp-kafka",
            "isp-inventory", "isp-replay", "isp-parse", "isp-segment"]
UNITS = ["isp-forward.service", "isp-ingest-worker.service", "isp-segment-writer@.service",
         "isp-quarantine-store.service", "isp-monitor.service"]
ACCOUNTS = ["isp-forward", "isp-worker", "isp-writer", "isp-monitor"]
# Created by hand after installing: an operator's config, a secret, data and a log. Uninstalling must keep them.
KEPT = ["/etc/isp-log-platform/platform.yaml", "/etc/isp-log-platform/secrets/catalog-password",
        "/data/parquet/tenant=example/segment.parquet", "/var/log/isp-forward/rsyslog-stats.log"]


def version(bin_dir):
    """The binaries' version, from `isp-forward --version` (for example `isp-forward 0.1.0`)."""
    words = subprocess.run([str(bin_dir / "isp-forward"), "--version"], capture_output=True, text=True,
                           check=True).stdout.split()
    if len(words) != 2:
        raise e.Failure("isp-forward --version printed no version")
    return words[1]


def build(bin_dir, pkg_version):
    OUT.mkdir(parents=True, exist_ok=True)
    for old in OUT.glob("*.rpm"):
        old.unlink()
    builder = e.create("isp-e2e-rpmbuild", {
        "Image": e.IMAGE, "Cmd": ["sleep", "infinity"], "User": f"{os.getuid()}:{os.getgid()}",
        "Env": ["HOME=/tmp"],
        "HostConfig": {"NetworkMode": "none", "Binds": [f"{e.ROOT}:/src:ro", f"{bin_dir}:/bins:ro", f"{OUT}:/out"]},
    })
    e.start(builder)
    code, text = e.execute(builder, ["rpmbuild", "-bb", "--define", "_topdir /tmp/rpmbuild", "--define",
                                     "_rpmdir /out", "--define", "_build_name_fmt %%{NAME}-%%{VERSION}-%%{RELEASE}.%%{ARCH}.rpm",
                                     "--define", "src_root /src", "--define", "bin_root /bins", "--define",
                                     f"pkg_version {pkg_version}", SPEC], user=f"{os.getuid()}:{os.getgid()}",
                           check=False)
    built = sorted(p.name for p in OUT.glob("*.rpm"))
    return code == 0 and len(built) == len(PACKAGES), built, "" if code == 0 else text[-1500:]


def install_and_remove():
    checker = e.create("isp-e2e-rpmtest", {
        "Image": e.IMAGE, "Cmd": ["sleep", "infinity"],
        "HostConfig": {"NetworkMode": "none", "Binds": [f"{OUT}:/rpms:ro"]},
    })
    e.start(checker)
    sh = lambda script: e.shell(checker, script, check=False)
    checks = {}
    code, text = sh("rpm -ivh /rpms/*.rpm 2>&1")
    checks["install"] = code == 0
    install_log = "" if code == 0 else text[-1500:]
    _, installed = sh("rpm -qa --qf '%{NAME}\\n' | grep -E '^isp-' | sort")
    checks["all_packages_installed"] = sorted(installed.split()) == sorted(PACKAGES)
    checks["accounts_in_platform_group"] = all(
        sh(f"id -nG {a} | tr ' ' '\\n' | grep -qx isp-platform")[0] == 0 for a in ACCOUNTS)
    checks["binaries_answer"] = all(
        sh(f"/opt/isp-log-platform/bin/{b} --version | grep -q '^{b} '")[0] == 0 for b in BINARIES)
    units = " ".join(u.replace("@.service", "@0.service") for u in UNITS)
    sh("cd /usr/lib/systemd/system && cp isp-segment-writer@.service /tmp/isp-segment-writer@0.service")
    code, text = sh("cd /usr/lib/systemd/system && systemd-analyze verify "
                    + " ".join(u for u in UNITS if "@" not in u) + " /tmp/isp-segment-writer@0.service 2>&1")
    checks["units_verify_installed"] = code == 0 and not text.strip()
    checks["nothing_enabled"] = all(
        sh(f"systemctl is-enabled {u} 2>/dev/null | grep -qx enabled")[0] != 0 for u in units.split())
    _, modes = sh("stat -c '%a %U %G' /etc/isp-log-platform /etc/isp-log-platform/secrets")
    checks["config_dirs_private"] = modes.split("\n")[:2] == ["750 root isp-platform", "750 root isp-platform"]
    _, owned = sh("rpm -qla $(rpm -qa 'isp-*') | sort -u")
    owned_files = [p for p in owned.split() if p.startswith("/")]
    # The operator's own files, then the uninstall.
    sh("mkdir -p /data/parquet/tenant=example && for f in " + " ".join(KEPT) + "; do echo fictional > \"$f\"; done")
    code, text = sh("rpm -e $(rpm -qa 'isp-*') 2>&1")
    checks["remove"] = code == 0
    remove_log = "" if code == 0 else text[-1500:]
    _, left = sh("rpm -qa | grep -c '^isp-' || true")
    checks["no_package_left"] = left.strip() == "0"
    _, remaining = sh("for p in " + " ".join(owned_files) + "; do [ -f \"$p\" ] && echo \"$p\"; done; true")
    checks["no_package_file_left"] = not remaining.strip()
    checks["operator_files_kept"] = sh("for f in " + " ".join(KEPT) + "; do [ -f \"$f\" ] || exit 1; done")[0] == 0
    checks["accounts_kept"] = all(sh(f"getent passwd {a} >/dev/null")[0] == 0 for a in ACCOUNTS)
    return checks, {"files_in_packages": len(owned_files), "files_left": remaining.split()[:10],
                    "install_log": install_log, "remove_log": remove_log}


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--bin-dir", type=Path, default=e.ROOT / "target/x86_64-unknown-linux-musl/release")
    parser.add_argument("--build-only", action="store_true")
    parser.add_argument("--report", type=Path)
    args = parser.parse_args()
    bin_dir = args.bin_dir.resolve()
    row = {"scenario": "rpm"}
    try:
        e.ensure_image()
        pkg_version = version(bin_dir)
        built_ok, built, build_log = build(bin_dir, pkg_version)
        row.update(version=pkg_version, built=built, build=built_ok)
        if build_log:
            row["build_log"] = build_log
        if built_ok and not args.build_only:
            checks, extra = install_and_remove()
            row.update(checks)
            row.update({k: v for k, v in extra.items() if v})
            row["passed"] = built_ok and all(checks.values())
        else:
            row["passed"] = built_ok
    finally:
        e.clean_up()
    print(json.dumps(row, indent=1))
    if args.report:
        args.report.write_text(json.dumps(row, indent=1) + "\n")
    return 0 if row["passed"] else 1


if __name__ == "__main__":
    sys.exit(main())
