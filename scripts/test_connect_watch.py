"""Unit tests of the Stage 6 watchdog's decisions (make check; owner, 4 Dec 2026). No network, no Docker."""

import os
import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "deploy/ansible/roles/connect_logs/files"))
import connect_watch as w  # noqa: E402


def write(path, text, age=0):
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "a", encoding="utf-8") as handle:
        handle.write(text)
    stamp = time.time() - age
    os.utime(path, (stamp, stamp))


def test_growth():
    with tempfile.TemporaryDirectory() as root:
        archive = Path(root)
        write(archive / "2026/12/04/10/00.log", "one\n")
        write(archive / "2026/12/04/09/59.log", "old\n")
        start = w.archive_sizes(root)
        # A growing archive counts: bytes appended, a new minute file counted whole.
        write(archive / "2026/12/04/10/00.log", "more\n")
        write(archive / "2026/12/04/10/01.log", "new\n")
        # A file removed by retention counts as nothing.
        os.unlink(archive / "2026/12/04/09/59.log")
        assert w.growth(start, w.archive_sizes(root)) == len("more\n") + len("new\n")
        # A file that ages out of the window counts as nothing, never as the archive shrinking.
        idle = w.archive_sizes(root)
        os.utime(archive / "2026/12/04/10/00.log", (time.time() - 3600, time.time() - 3600))
        assert w.growth(idle, w.archive_sizes(root)) == 0
        # An idle archive counts as zero.
        assert w.growth(w.archive_sizes(root), w.archive_sizes(root)) == 0


def test_regular_and_queue():
    assert w.regular([120, 80, 95])
    assert not w.regular([120, 0, 95])
    assert not w.regular([])
    assert w.queue_growing([100, 5_000, 20_000], 10_000)
    assert not w.queue_growing([100, 30_000, 20_000], 10_000), "a burst that drains is not growth"
    assert not w.queue_growing([100, 200, 300], 10_000)
    assert not w.queue_growing([None, 500], 10)


def decide(**changes):
    base = dict(was_regular=True, ages=[2, 3, 1], grown=500, alive=[True, True, True], forward=(10, 50),
                routers=(5, 20), require_routers=True, queue=[10, 12, 8], threshold=10_000)
    return w.decide(**{**base, **changes})


def test_decide():
    assert decide() == []
    # Written regularly before the restart: a quiet archive, no growth or no forwarded line fails.
    assert any("not for 50 seconds" in f for f in decide(ages=[2, 45, 50]))
    assert any("did not grow" in f for f in decide(grown=0))
    assert any("no forwarded line" in f for f in decide(forward=(10, 10)))
    assert any("real router" in f for f in decide(routers=(5, 5)))
    assert not any("real router" in f for f in decide(routers=(5, 5), require_routers=False))
    # Quiet before the restart: a quiet archive after it is no reason to roll back.
    assert decide(was_regular=False, ages=[400, 410, 420], grown=0, forward=(10, 10), routers=(5, 5)) == []
    # rsyslog down, or a main queue that keeps growing, fails whatever the archive did before.
    assert decide(was_regular=False, alive=[True, False, True]) == ["rsyslog is not running"]
    assert any("main queue" in f for f in decide(queue=[10, 6_000, 12_000, 20_000]))


if __name__ == "__main__":
    for name, test in list(globals().items()):
        if name.startswith("test_"):
            test()
            print(f"ok {name}")
