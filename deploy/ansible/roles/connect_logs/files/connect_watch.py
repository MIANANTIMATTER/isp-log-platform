#!/usr/bin/env python3
"""Stage 6 watchdog (DEPLOYMENT_AUTOMATION_SPEC section 3, Steps 1.12d and 1.12d follow-up). Read-only.

    connect_watch.py baseline ARCHIVE SECONDS
        Before rsyslog's restart: was the archive written regularly? Prints one JSON object.
    connect_watch.py watch SECONDS ARCHIVE STATS FORWARD_PORT WORKER_PORT REQUIRE_ROUTERS QUEUE_GROWTH REGULAR
        After the restart: prints "ok: ..." or one "FAIL: ..." line per failed check; exit 0 or 1.

The decisions are pure functions, tested in make check (scripts/test_connect_watch.py), so that no check rolls the
forward back on an archive that is merely quiet, ageing out, or tidied by retention:
- the archive's growth is the bytes added to each file during the watch; a file that ages out of the window or is
  removed counts as nothing, never as the archive stopping;
- "not written" and "did not grow", and the platform's line counters, apply only when the archive was written
  regularly before the restart (written in every interval of the baseline);
- rsyslog's main queue fails only when it grew at every sample and by more than QUEUE_GROWTH overall.
"""

import json
import os
import subprocess
import sys
import time
import urllib.request

INTERVAL = 10
RECENT_SECONDS = 300
QUIET_SECONDS = 30


def archive_sizes(root, now=None, window=RECENT_SECONDS):
    """Size of every *.log file under `root` written in the last `window` seconds, by path."""
    now = time.time() if now is None else now
    sizes = {}
    for directory, _, files in os.walk(root, followlinks=True):
        for name in files:
            if not name.endswith(".log"):
                continue
            path = os.path.join(directory, name)
            try:
                stat = os.stat(path)
            except OSError:
                continue
            if now - stat.st_mtime <= window:
                sizes[path] = stat.st_size
    return sizes


def newest_age(root, now=None):
    """Seconds since the newest *.log file under `root` was written; None if there is none."""
    now = time.time() if now is None else now
    newest = None
    for directory, _, files in os.walk(root, followlinks=True):
        for name in files:
            if name.endswith(".log"):
                try:
                    mtime = os.stat(os.path.join(directory, name)).st_mtime
                except OSError:
                    continue
                newest = mtime if newest is None else max(newest, mtime)
    return None if newest is None else now - newest


def growth(start, end):
    """Bytes added between two archive_sizes() snapshots. A file that is gone at the end, or shrank, adds nothing;
    a new file counts whole."""
    return sum(max(0, size - start.get(path, 0)) for path, size in end.items())


def regular(interval_growths):
    """Written regularly: the archive grew in every interval of the baseline."""
    return bool(interval_growths) and all(g > 0 for g in interval_growths)


def queue_growing(sizes, threshold):
    """rsyslog's main queue grew at every sample and by more than `threshold` overall."""
    known = [s for s in sizes if s is not None]
    if len(known) < 2:
        return False
    rising = all(b > a for a, b in zip(known, known[1:]))
    return rising and known[-1] - known[0] > threshold


def decide(*, was_regular, ages, grown, alive, forward, routers, require_routers, queue, threshold):
    """The failed checks, as messages. `ages` are the newest-file ages at each sample; `forward` and `routers` are
    (start, end) line counters; `alive` is rsyslog's state at each sample."""
    failures = []
    if not all(alive):
        failures.append("rsyslog is not running")
    if was_regular:
        worst = max((a for a in ages if a is not None), default=None)
        if worst is None or worst > QUIET_SECONDS:
            failures.append(f"the archive was written regularly before the restart, and then not for {worst} seconds")
        if grown <= 0:
            failures.append("the archive did not grow (0 bytes written during the watchdog)")
        if not (forward[0] is not None and forward[1] is not None and forward[1] > forward[0]):
            failures.append(f"the platform received no forwarded line (isp_forward_lines_received_total "
                            f"{forward[0]} to {forward[1]})")
        if require_routers and not routers[1] > routers[0]:
            failures.append(f"no line from a real router reached the platform ({routers[0]} to {routers[1]})")
    if queue_growing(queue, threshold):
        failures.append(f"rsyslog's main queue grew at every sample, from {queue[0]} to {queue[-1]}")
    return failures


def metrics(port):
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{port}/metrics", timeout=5) as answer:
            return answer.read().decode()
    except OSError:
        return ""


def counter(text, name):
    for line in text.splitlines():
        if line.split(" ")[0] == name:
            return float(line.split()[-1])
    return None


def router_lines(text):
    total = 0.0
    for line in text.splitlines():
        if line.startswith("isp_device_lines_total{") and 'stage="received"' in line \
                and 'device_id="unknown"' not in line:
            total += float(line.split()[-1])
    return total


def main_queue(stats):
    size = None
    try:
        with open(stats, encoding="utf-8", errors="replace") as handle:
            lines = handle.readlines()[-400:]
    except OSError:
        return None
    for line in lines:
        start = line.find("{")
        if start < 0:
            continue
        try:
            item = json.loads(line[start:])
        except ValueError:
            continue
        if item.get("name") == "main Q":
            size = item.get("size")
    return size


def rsyslog_alive():
    return subprocess.run(["pgrep", "-x", "rsyslogd"], capture_output=True, check=False).returncode == 0


def baseline(root, seconds):
    previous, growths = archive_sizes(root), []
    for _ in range(max(1, seconds // INTERVAL)):
        time.sleep(INTERVAL)
        current = archive_sizes(root)
        growths.append(growth(previous, current))
        previous = current
    age = newest_age(root)
    print(json.dumps({"regular": regular(growths), "interval_growths": growths,
                      "newest_age_seconds": None if age is None else round(age)}))
    return 0


def watch(seconds, root, stats, forward_port, worker_port, require_routers, threshold, was_regular):
    start = archive_sizes(root)
    forward_start, routers_start = counter(metrics(forward_port), "isp_forward_lines_received_total"), \
        router_lines(metrics(worker_port))
    ages, alive, queue = [], [], [main_queue(stats)]
    deadline = time.time() + seconds
    while time.time() < deadline:
        time.sleep(INTERVAL)
        alive.append(rsyslog_alive())
        ages.append(newest_age(root))
        queue.append(main_queue(stats))
    grown = growth(start, archive_sizes(root))
    forward = (forward_start, counter(metrics(forward_port), "isp_forward_lines_received_total"))
    routers = (routers_start, router_lines(metrics(worker_port)))
    failures = decide(was_regular=was_regular, ages=ages, grown=grown, alive=alive, forward=forward,
                      routers=routers, require_routers=require_routers, queue=queue, threshold=threshold)
    for failure in failures:
        print(f"FAIL: {failure}")
    if not failures:
        quiet = "" if was_regular else " (the archive was quiet before the restart, so its writing and the " \
                                        "line counters were not checked)"
        print(f"ok: rsyslog ran, archive grew by {grown} bytes, forwarded lines {forward[0]} to {forward[1]}, "
              f"main queue {queue[0]} to {queue[-1]}{quiet}")
    return 1 if failures else 0


def main(argv):
    if argv[:1] == ["baseline"] and len(argv) == 3:
        return baseline(argv[1], int(argv[2]))
    if argv[:1] == ["watch"] and len(argv) == 9:
        _, seconds, root, stats, forward_port, worker_port, routers, threshold, was_regular = argv
        return watch(int(seconds), root, stats, forward_port, worker_port, routers == "true", int(threshold),
                     was_regular == "true")
    print(__doc__, file=sys.stderr)
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
