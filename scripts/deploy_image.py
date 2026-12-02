"""Step 1.12c2a: builds the deploy test image, the only place where anything is downloaded.

The image is a Rocky 9 "server" with what a pilot host already has (systemd, rsyslog, ansible-core, dnf), plus
/srv/isp-artifacts: the pinned Kafka tarball, PGDG packages and Rocky packages with their dependencies, downloaded
and verified but not installed. Conditions (owner, 29 Nov and 2 Dec 2026): downloads only here, from
dl.rockylinux.org, archive.apache.org and download.postgresql.org; the Rocky repositories are pinned to that one
host with gpgcheck on; the build container has its own network with a route out, which is removed afterwards; it
has no mounts, no privileges and no Docker socket. A failed download, checksum or signature stops the build.
"""

import hashlib
import json
import urllib.parse

import e2e_forward as e

ANSIBLE = e.ROOT / "deploy/ansible"
PINS = ANSIBLE / "artifacts.json"
VERIFY = ANSIBLE / "roles/dependencies/files/verify_artifacts.py"
BUILD_NETWORK = "isp-e2e-deploy-build"
STORE = "/srv/isp-artifacts"
# What the pilot host already has before the first deploy, and what the test needs to look like one.
SERVER = [
    "dnf-4.14.0-37.el9.rocky.0.1",
    "dnf-plugins-core",
    "python3-dnf-4.14.0-37.el9.rocky.0.1",
    "systemd-252-79.el9_9.1.rocky.0.1",
    "rsyslog-8.2604.0-4.el9_9.1",
    "iproute-6.17.0-3.el9",
    "procps-ng-3.3.17-15.el9",
    "ansible-core-2.14.18-5.el9",
    # Step 1.12c2b1: the policy store that install.sh --offline writes into.
    "selinux-policy-targeted-38.1.86-1.el9",
]


def repositories(baseurl):
    return "".join(f"[{name.lower()}]\nname=Rocky 9 {name}\nbaseurl={baseurl}/{name}/x86_64/os/\nenabled=1\n"
                   "gpgcheck=1\ngpgkey=file:///etc/pki/rpm-gpg/RPM-GPG-KEY-Rocky-9\n\n"
                   for name in ("BaseOS", "AppStream"))


def tag():
    seed = PINS.read_bytes() + VERIFY.read_bytes() + json.dumps(SERVER).encode() + e.ROCKY.encode()
    return "isp-e2e-deploy:" + hashlib.sha256(seed + open(__file__, "rb").read()).hexdigest()[:12]


def step(builder, name, script):
    print(f"image build: {name}", flush=True)
    code, text = e.shell(builder, f"set -eu\n{script}", check=False, timeout=1800)
    if code:
        # Only downloads and package tools run here: their output holds no private data.
        raise e.Failure(f"image build stopped at '{name}' (exit {code}):\n{text[-2500:]}")
    return text


def downloads(pins):
    kafka = pins["isp_kafka"]
    files = [(kafka["url"], f"kafka/{kafka['file']}"), (kafka["signature_url"], f"kafka/{kafka['file']}.asc"),
             (kafka["keys_url"], "kafka/KEYS")]
    files += [(item["url"], f"pgdg/{item['file']}") for item in [pins["isp_pgdg_key"], *pins["isp_pgdg_rpms"]]]
    lines = [f"mkdir -p {STORE}/kafka {STORE}/pgdg {STORE}/rocky"]
    for url, target in files:
        # No redirect is followed: anything but a 200 from the named host stops the build.
        lines.append(f"status=$(curl --proto =https -sS -o {STORE}/{target} -w '%{{http_code}}' '{url}') && "
                     f"[ \"$status\" = 200 ] || {{ echo \"download failed ($status): {url}\"; exit 1; }}")
    return "\n".join(lines)


def ensure_image():
    image = tag()
    if e.have_image(image):
        return image
    e.pull(e.ROCKY)
    pins = json.loads(PINS.read_text())
    network = e.api("POST", "/networks/create", {"Name": f"{BUILD_NETWORK}-{e.RUN}", "Driver": "bridge",
                                                 "Labels": {e.LABEL: "1"}})["Id"]
    builder = None
    try:
        builder = e.api("POST", "/containers/create", {
            "Image": e.ROCKY, "Cmd": ["sleep", "3600"], "Labels": {e.LABEL: "1"},
            "HostConfig": {"NetworkMode": f"{BUILD_NETWORK}-{e.RUN}"},
        })["Id"]
        e.start(builder)
        e.put_text(builder, "/tmp/isp-rocky.repo", repositories(pins["isp_rocky_baseurl"]))
        e.put_text(builder, "/tmp/artifacts.json", PINS.read_text())
        e.put_text(builder, "/tmp/verify_artifacts.py", VERIFY.read_text())
        step(builder, "Rocky repositories pinned to one host",
             "rm -f /etc/yum.repos.d/*.repo; cp /tmp/isp-rocky.repo /etc/yum.repos.d/")
        step(builder, "server packages",
             "microdnf install -y --nodocs --setopt=install_weak_deps=0 " + " ".join(SERVER))
        # The container base image lacks rocky-release's systemd presets, so every installed unit would be enabled.
        # A server has them: restore them, so "nothing enabled" is tested as on a server.
        step(builder, "a server's systemd presets",
             "dnf reinstall -y rocky-release-9.9-1.0.el9\n"
             "rm -f /etc/yum.repos.d/*.repo; cp /tmp/isp-rocky.repo /etc/yum.repos.d/\n"
             "test -f /usr/lib/systemd/system-preset/99-default-disable.preset")
        step(builder, "Kafka and PGDG downloads", downloads(pins))
        step(builder, "Rocky packages and their dependencies",
             f"rpm --import /etc/pki/rpm-gpg/RPM-GPG-KEY-Rocky-9 {STORE}/pgdg/{pins['isp_pgdg_key']['file']}\n"
             "dnf install -y --downloadonly --setopt=install_weak_deps=False --setopt=keepcache=True "
             f"--downloaddir={STORE}/rocky " + " ".join(pins["isp_rocky_packages"]) + f" {STORE}/pgdg/*.rpm")
        # The key imported for the resolve is removed again: Stage 2 itself must establish trust.
        step(builder, "clean up", "rpm -e $(rpm -q gpg-pubkey --qf '%{NAME}-%{VERSION}-%{RELEASE} %{SUMMARY}\\n' "
             "| awk '/PostgreSQL|PGDG/ {print $1}') 2>/dev/null || true; dnf clean all >/dev/null")
        print(step(builder, "verification", f"python3 -I /tmp/verify_artifacts.py /tmp/artifacts.json {STORE}"))
        repository, label = image.split(":")
        e.api("POST", "/commit?" + urllib.parse.urlencode({"container": builder, "repo": repository, "tag": label}),
              {}, timeout=600)
    finally:
        if builder:
            e.api("DELETE", f"/containers/{builder}?force=1&v=1", allow=(404,))
        e.api("DELETE", f"/networks/{network}", allow=(404,))
    return image
