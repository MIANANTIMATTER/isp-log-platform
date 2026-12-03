#!/usr/bin/env python3
"""Stage 5 (Step 1.12c3b): sends the deployment self-test's lines to isp-forward on loopback, as one HTTP batch of
frames, exactly as rsyslog's forward does. Never through rsyslog, port 514 or the archive.

    smoke_send.py HOST:PORT SOURCE good=<ingest id> bad=<ingest id> ...

Only the lines named are sent. Each ingest id is fixed, so a line sent twice is recognised as a repeat. Every
address is a documentation address. Prints the HTTP status; exit 0 only on 200 (Kafka has every line).
"""

import datetime
import http.client
import sys

LINES = {
    # Parsed, written to a segment and catalogued under the reserved tenant _selftest.
    "good": "ISP-SELFTEST ISP-SELFTEST: ISP-SELFTEST forward: in:<pppoe-selftest> out:ether1, connection-state:new,"
            "snat proto UDP, 192.0.2.77:40000->203.0.113.9:53, NAT (192.0.2.77:40000->198.51.100.241:40000)"
            "->203.0.113.9:53, len 60",
    # Matches no parser: it must reach the durable quarantine store.
    "bad": "ISP-SELFTEST ISP-SELFTEST: deployment self-test: a line in no known format, quarantined on purpose",
}


def main():
    target, source, *wanted = sys.argv[1:]
    host, port = target.rsplit(":", 1)
    now = datetime.datetime.now(datetime.timezone.utc)
    stamp = f"{now:%b} {now.day:>2} {now:%H:%M:%S}"
    receive = now.isoformat(timespec="microseconds")
    frames = []
    for item in wanted:
        kind, ingest_id = item.split("=", 1)
        frames.append(f"v1 {ingest_id} {source} {receive} {stamp} {LINES[kind]}")
    body = "\n".join(frames).encode()
    connection = http.client.HTTPConnection(host, int(port), timeout=30)
    connection.request("POST", "/ingest", body, {"Content-Type": "text/plain"})
    status = connection.getresponse().status
    print(status)
    return 0 if status == 200 else 1


if __name__ == "__main__":
    sys.exit(main())
