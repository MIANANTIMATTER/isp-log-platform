#!/usr/bin/env python3
"""Step 1.12c2a: checks every downloaded artifact before anything is installed from it.

    python3 -I verify_artifacts.py artifacts.json DIRECTORY

DIRECTORY holds kafka/ (tarball, .asc, KEYS), pgdg/ (signing key and RPMs) and, when the Rocky packages were
downloaded in advance, rocky/. Checked against the pins in artifacts.json:

  - Kafka: the tarball's SHA-512, and Apache's detached signature, made by the pinned key from Apache's KEYS file.
  - PGDG: the signing key's SHA-256 and fingerprint, each RPM's SHA-256, and its signature by that key alone.
  - Rocky: every RPM is signed by the Rocky 9 key of this system.

Every problem is listed. Exit 0 only if there is none. Nothing is installed or changed outside temporary
directories.
"""

import hashlib
import json
import subprocess
import sys
import tempfile
from pathlib import Path

ROCKY_KEY = Path("/etc/pki/rpm-gpg/RPM-GPG-KEY-Rocky-9")


def run(*command):
    done = subprocess.run(command, capture_output=True, text=True, check=False, env={"LC_ALL": "C", "PATH": "/usr/bin:/bin"})
    return done.returncode, done.stdout, done.stderr


def digest(path, algorithm):
    value = hashlib.new(algorithm)
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1 << 20), b""):
            value.update(block)
    return value.hexdigest()


def check_digest(problems, path, algorithm, pinned):
    if not path.is_file():
        problems.append(f"{path.name}: missing")
        return False
    if digest(path, algorithm) != pinned:
        problems.append(f"{path.name}: {algorithm.upper()} does not match the pin")
        return False
    return True


def check_kafka(problems, directory, pin):
    tarball = directory / pin["file"]
    signature, keys = directory / (pin["file"] + ".asc"), directory / "KEYS"
    if not check_digest(problems, tarball, "sha512", pin["sha512"]):
        return
    if not signature.is_file() or not keys.is_file():
        problems.append(f"{pin['file']}: the .asc signature or the KEYS file is missing")
        return
    with tempfile.TemporaryDirectory() as home:
        gpg = ("gpg", "--homedir", home, "--batch", "--no-autostart")
        run(*gpg, "--quiet", "--import", str(keys))
        code, status, _ = run(*gpg, "--status-fd", "1", "--verify", str(signature), str(tarball))
    # VALIDSIG's last field is the primary key's fingerprint.
    signers = [line.split()[-1] for line in status.splitlines() if line.startswith("[GNUPG:] VALIDSIG ")]
    if code != 0 or len(signers) != 1:
        problems.append(f"{pin['file']}: the .asc signature does not verify against Apache's KEYS")
    elif signers[0] != pin["signer_fingerprint"]:
        problems.append(f"{pin['file']}: signed by {signers[0]}, not by the pinned key '{pin['signer_fingerprint']}'")


def check_signed(problems, key, packages):
    """Each package carries a good signature by `key`: the temporary RPM database holds no other key."""
    with tempfile.TemporaryDirectory() as database:
        if run("rpmkeys", "--dbpath", database, "--import", str(key))[0] != 0:
            problems.append(f"{key.name}: cannot be imported")
            return
        for package in packages:
            code, out, _ = run("rpmkeys", "--dbpath", database, "--checksig", str(package))
            if code != 0 or not out.strip().endswith("digests signatures OK"):
                problems.append(f"{package.name}: not signed by {key.name}, or damaged")


def check_pgdg(problems, directory, key_pin, rpm_pins):
    key = directory / key_pin["file"]
    if not check_digest(problems, key, "sha256", key_pin["sha256"]):
        return
    with tempfile.TemporaryDirectory() as home:
        _, out, _ = run("gpg", "--homedir", home, "--batch", "--no-autostart", "--with-colons", "--show-keys", str(key))
    fingerprints = [line.split(":")[9] for line in out.splitlines() if line.startswith("fpr:")]
    if not fingerprints or fingerprints[0] != key_pin["fingerprint"]:
        problems.append(f"{key.name}: fingerprint does not match the pin")
        return
    good = [directory / pin["file"] for pin in rpm_pins
            if check_digest(problems, directory / pin["file"], "sha256", pin["sha256"])]
    check_signed(problems, key, good)


def main():
    pins = json.loads(Path(sys.argv[1]).read_text())
    root = Path(sys.argv[2])
    problems = []
    check_kafka(problems, root / "kafka", pins["isp_kafka"])
    check_pgdg(problems, root / "pgdg", pins["isp_pgdg_key"], pins["isp_pgdg_rpms"])
    unexpected = {p.name for p in (root / "pgdg").glob("*.rpm")} - {p["file"] for p in pins["isp_pgdg_rpms"]}
    problems += [f"{name}: not a pinned PGDG package" for name in sorted(unexpected)]
    rocky = sorted((root / "rocky").glob("*.rpm"))
    if rocky:
        check_signed(problems, ROCKY_KEY, rocky)
    for problem in problems:
        print(problem)
    if not problems:
        print(f"verified: Kafka, {len(pins['isp_pgdg_rpms'])} PGDG and {len(rocky)} Rocky packages")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
