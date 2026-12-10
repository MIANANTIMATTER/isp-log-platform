# Runbook: measure real logs with `isp-parse`

**Purpose:** measure parse rate, quarantine rate, unknown formats, MB/minute, events per second and
the **real compression ratio** on real minute files, on the Rocky Linux 9 log server, without
changing anything.

**Who:** an admin with SSH access to the server. **Time:** about 15 minutes for the first run.

## What this tool does and does not do

| Guarantee | How |
|---|---|
| Never modifies the logs | Input is opened read-only, and access times are preserved where the OS allows it |
| Never writes into the archive | Any output path inside `<log-archive>` is refused before work starts |
| Never overwrites a file | Output files must not already exist |
| Output is private | Files are created with mode `0600` |
| Bounded memory | About 2-3 MB measured; one huge line cannot exhaust memory |
| Bounded disk | All output together is capped (`--max-output-mib`, default 1024) |
| No network, no service, no config change | A single static binary that exits when done |
| Every line is counted | `lines_read = parsed + quarantined`, or the tool exits with code 4 |

It still uses CPU and disk reads on a busy server, so run it at low priority and start small.

## 1. Build on the development machine

```bash
cd ~/projects/isp-log-platform
make build-static
sha256sum target/x86_64-unknown-linux-musl/release/isp-parse \
  target/x86_64-unknown-linux-musl/release/isp-segment
```

Keep the printed checksums for step 3.

## 2. Copy it to the server

Replace `<admin>` and `<server>`.

```bash
ssh <admin>@<server> 'mkdir -m 700 -p ~/isp-measure'
scp target/x86_64-unknown-linux-musl/release/isp-parse \
    target/x86_64-unknown-linux-musl/release/isp-segment <admin>@<server>:~/isp-measure/
```

## 3. Prepare on the server

```bash
cd ~/isp-measure
sha256sum isp-parse isp-segment   # must match the checksums from step 1
chmod 700 isp-parse isp-segment
./isp-parse --version
./isp-segment --version
df -h ~                           # step 8 needs about 6 GB free
```

Set the archive path, then choose a **finished** minute, at least two minutes old. The current
minute is still being written.

```bash
ARCHIVE=<log-archive>        # the real log directory
ls -l "$ARCHIVE/2026/11/21/20/" | head
FILE="$ARCHIVE/2026/11/21/20/15.log"
ls -lh "$FILE"
```

## 4. Measure one minute

```bash
nice -n 19 ionice -c 3 ./isp-parse --measure --input "$FILE" | tee summary-1min.txt
```

`nice` and `ionice -c 3` give the tool the lowest CPU and disk priority, so rsyslog goes first. Press
**Ctrl-C** to stop at any time; it changes nothing.

If you get `Permission denied` on the log file, run it with sudo and hard limits:

```bash
sudo systemd-run --scope -p CPUQuota=50% -p MemoryMax=256M \
  nice -n 19 ionice -c 3 "$PWD/isp-parse" --measure --input "$FILE" | tee summary-1min.txt
```

## 5. Measure a larger sample

Only after the one-minute run looks healthy. Compare a quiet hour and the **busiest hour**:

```bash
nice -n 19 ionice -c 3 ./isp-parse --measure \
  --input "$ARCHIVE/2026/11/21/20" \
  --report report-20h.json | tee summary-20h.txt
```

At 2 GB/minute, an hour is about 120 GB, so this can take from tens of minutes to a few hours at idle
priority. While it runs, watch the server from a second terminal:

```bash
top -b -n 1 | head -15
iostat -x 5 3                # if sysstat is installed
```

Stop with Ctrl-C if rsyslog falls behind or disk latency rises. A partial run tells you nothing
about the remaining files, so restart it on a smaller input.

## 6. Read the result

| Line in the summary | What it tells us |
|---|---|
| `lines_read`, `parsed`, `quarantined`, `reconciled=true` | Every line was accounted for. If `reconciled=false`, do not trust the run |
| `parse_rate`, `quarantine_rate` | How much of the real traffic the MikroTik parser understands |
| `avg ... MB/min`, `peak ... MB/min`, `avg_eps`, `peak_eps` | The real input rate for **D-02**. This is per minute, so it hides per-second bursts |
| `line bytes: p50 p90 p99 max` | Event sizes. If `max` is above 8192, tell engineering |
| `quarantine reasons` | Why lines were rejected |
| `top quarantined shapes` | Unknown formats with **all values masked** |
| `flags: LATE_ARRIVAL`, `EVENT_TIME_IN_FUTURE` | If **most** lines have one of these, the timezone assumption is probably wrong (**D-05**) |
| `repeated_lines`, `repeated_events` | How many events rsyslog collapsed (**D-13**) |
| `routers=` | How many distinct router names were seen (**D-30**) |

`--measure` assumes router clocks and archive paths are in `Asia/Karachi`. If that is wrong, use
`--timezone <zone>` and `--archive-timezone <zone>`.

### BNG lines (ADR 0033)

`--measure --vendor bng` reads the lines with the BNG parser instead of MikroTik's. The summary adds, with no
values:

| Line in the summary | What it tells us |
|---|---|
| `session time minus header time` | For each `DELETE` (SDEL), how far its `time` field is from the header time: almost all should be `within 1 s`. If not, the zone is wrong (`--timezone`). For each `CREATE` (SADD), the distance is about the session's length, because the BNG writes it when the session closes: this informs the maximum session length for search (2.3b) |
| `events with a subscriber reference` | Lines with a `USERNAME`. The usernames are personal data and are never printed |
| `lines ending in CR LF` | The file went through Windows. Add `--strip-cr` to read the lines without the CR; the archive itself never has them |
| `quarantine reasons: UNSUPPORTED_FORMAT` | IPv6 or an unknown protocol or message type (D-41) |

A sample outside the archive layout needs `--receive-time`. Give one after the sample's last line; the
`LATE_ARRIVAL` flags it causes are expected and mean nothing here.

Exit codes: `0` ok, `1` I/O error, `2` usage or config error, `3` output limit reached, `4` counts
did not reconcile.

## 7. Optional: keep a small sample of parsed events

Only when engineering asks for it. Event JSON is about **7 times larger** than the raw log (about
1.8 KB per event), so always set a line limit.

```bash
nice -n 19 ionice -c 3 ./isp-parse --measure --input "$FILE" --max-lines 100000 \
  --out events.jsonl --quarantine quarantine.jsonl
```

## 8. Measure the real compression ratio

This answers the disk-sizing question. It parses a sample, then writes it as real segments. Use a
busy minute. Two million lines need about 3.6 GB for the JSON plus the segments, so check `df -h ~`
first.

```bash
nice -n 19 ionice -c 3 ./isp-parse --measure --input "$FILE" --max-lines 2000000 \
  --max-output-mib 5120 --out sample.jsonl --quarantine sample-q.jsonl | tee summary-sample.txt

nice -n 19 ionice -c 3 ./isp-segment --input sample.jsonl --out-dir segments-l3 \
  --window-minutes 5 --zstd-level 3 | tee summary-compression-l3.txt
```

The output directory must be new or empty, and is refused inside the log archive. To compare a
stronger level, repeat with `--out-dir segments-l9 --zstd-level 9 | tee summary-compression-l9.txt`.

| Line in the summary | What it tells us |
|---|---|
| `reconciled=true` | Every event is in a published, re-verified segment |
| `compression: X:1 with raw_message` | Real ratio if every raw line is stored in Parquet |
| `Y:1 without raw_message` | Real ratio if the raw line stays only in the rsyslog archive (**D-20**) |
| `raw_message column` | How much of the storage the raw lines use |
| `speed` | Writer speed on this server. The JSON input makes it slower than production |

A sample of a few million lines compresses somewhat differently from a full window, so treat the
ratio as a good estimate. Repeat it on a quiet and a busy minute.

## 9. What is safe to share

| File | Contains | Share? |
|---|---|---|
| Printed summaries (`summary-*.txt`) | Counts, sizes, column names and masked shapes only | **Yes** |
| `report-*.json` | **Real router names** | No, keep on the server |
| `*.jsonl` files and `segments-*` directories | **Real subscriber names, IPs, MACs** | **Never** copy them off the server |

## 10. Clean up

Check the directory first, then remove it. The log archive is not touched.

```bash
ls -la ~/isp-measure
rm -r ~/isp-measure
```

**Rollback:** nothing to roll back. No service, package, rsyslog or firewall setting was changed.
