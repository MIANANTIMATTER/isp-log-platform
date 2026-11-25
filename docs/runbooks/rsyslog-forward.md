# Runbook: rsyslog forward and `isp-forward`

**Purpose:** send a copy of every archived line to Kafka without ever slowing or changing the archive.
Design and test numbers are in [ADR 0020](../adr/0020-forward-receiver-and-ingest-id.md).

**Who:** a platform administrator with root on the log server.

> **Capacity:** the highest clean step on the test laptop was 2,400 MB/min. That is not a server figure, and
> **4 GB/min is not claimed**. Measure on the pilot VM or server (D-35).
>
> **Nothing here has been applied to production.** Rehearse on the pilot VM first (Step 1.12). Applying
> it to the production rsyslog needs the owner's approval. `<log-archive>` means the real archive path.

## 1. How it works

```text
routers -> rsyslog :514 -> archive file (unchanged)
                 |
                 +-> memory gate -> forward queue (memory, then disk, 50 GB) -> omhttp
                                                                                 |
                       Kafka raw.syslog <- isp-forward 127.0.0.1:5514 <----------+
```

- rsyslog gives each line a unique **ingest id** before the first retry.
- `isp-forward` answers `200` only after Kafka has every line of the batch.
- Delivery is **at least once**. A retried line has the same id. `isp-forward` suppresses almost all retries,
  and the Step 1.9 worker drops any copy that still reaches Kafka. Identical lines have different ids, so both stay.
- A full forward queue discards at once and counts it. It never blocks the archive.

## 2. Before you apply it

Plan a dedicated filesystem for the queue, at least **55 GB** for the 50 GB limit, and not the archive's
filesystem. **If the queue fills its filesystem, rsyslog loses lines without adding them to its discard
counters and slows down** (ADR 0020). It logs one error per lost line.

```bash
# Back up the current configuration.
mkdir -p /root/rsyslog-backup-$(date +%F)
cp -a /etc/rsyslog.conf /etc/rsyslog.d /root/rsyslog-backup-$(date +%F)/

# Check where inputs are bound. The forward must run in the DEFAULT ruleset.
grep -nE 'ruleset|IncludeConfig|RepeatedMsgReduction|impstats' /etc/rsyslog.conf /etc/rsyslog.d/*.conf
```

Stop and ask if an input is bound to a named ruleset, if a rule before `$IncludeConfig` ends with `stop`,
or if `impstats` is already loaded.

## 3. Install

Run these on the pilot VM first. Paths assume a checkout or release bundle in the current directory.

```bash
# Account and directories.
useradd --system --no-create-home --shell /sbin/nologin isp-forward
install -d -m 0750 /var/lib/rsyslog/isp-forward /var/log/isp-forward
install -d -m 0755 /opt/isp-log-platform/bin /etc/isp-log-platform

# Binaries and scripts.
install -m 0755 isp-forward isp-kafka isp-inventory /opt/isp-log-platform/bin/
install -m 0755 deploy/rsyslog/preflight-forward.sh deploy/rsyslog/pre-restart-check.sh /opt/isp-log-platform/bin/

# Configuration. devices.yaml and platform.yaml are real files and never go in git.
install -m 0640 -g isp-forward platform.yaml devices.yaml /etc/isp-log-platform/

# Kafka topics.
/opt/isp-log-platform/bin/isp-kafka topics --config /etc/isp-log-platform/platform.yaml --apply

# Receiver.
install -m 0644 deploy/systemd/isp-forward.service /etc/systemd/system/
systemctl daemon-reload
systemctl enable --now isp-forward
systemctl status isp-forward --no-pager

# SELinux: let rsyslog connect to the port.
checkmodule -M -m -o isp_forward.mod deploy/selinux/isp_forward.te
semodule_package -o isp_forward.pp -m isp_forward.mod
semodule -i isp_forward.pp
semanage port -a -t isp_forward_port_t -p tcp 5514

# Firewall: only rsyslog's account may reach 5514. Rocky runs rsyslog as root (uid 0).
nft -c -f deploy/firewall/isp-forward-5514.nft
install -m 0640 deploy/firewall/isp-forward-5514.nft /etc/nftables/
nft -f /etc/nftables/isp-forward-5514.nft
echo 'include "/etc/nftables/isp-forward-5514.nft"' >> /etc/sysconfig/nftables.conf
```

The SELinux module has been compiled but **not yet run under enforcing mode**. Prove it on the pilot VM.

## 4. Apply the forward

```bash
/opt/isp-log-platform/bin/preflight-forward.sh --archive <log-archive>/ --config /etc/rsyslog.conf
install -m 0644 deploy/rsyslog/90-forward-isp-platform.conf /etc/rsyslog.d/
install -m 0644 deploy/rsyslog/isp-forward.logrotate /etc/logrotate.d/isp-forward
rsyslogd -N1
systemctl restart rsyslog
```

Check it within one minute:

```bash
curl -s http://127.0.0.1:9598/metrics | grep -E 'batches_(ok|failed)|kafka_(acknowledged|failed)|lines_in_flight'
curl -s http://127.0.0.1:9598/ready        # "ready" only while Kafka answers (docs/runbooks/metrics.md)
tail -n 20 /var/log/isp-forward/rsyslog-stats.log | grep isp_forward
ls -l <log-archive>/$(date +%Y/%m/%d/%H)/      # the archive must still be growing
```

## 5. Before EVERY rsyslog restart

**Known limitation.** rsyslog saves its queued forward lines across a restart, but it can lose the
batches in flight if the receiver or Kafka cannot answer at that moment: up to **8 workers x 1,024 =
8,192 lines**. In testing, a restart with the receiver down lost about 7,200 lines from the forward.

- The **archive is not affected**.
- The loss is **detected, not silent**: section 6 finds the exact lines.
- With the check below passing, the same restart under live traffic lost **0** lines.

```bash
/opt/isp-log-platform/bin/pre-restart-check.sh --timeout 120 && systemctl restart rsyslog
```

The script is read-only. It waits until `isp-forward` answers, Kafka is acknowledging, the disk queue is
empty and at most 8,192 lines are queued. It exits 1 and lists the reasons if that does not happen.
Traffic keeps flowing while it waits. There is deliberately no switch that stops new lines entering the
forward, because that would create a gap of its own.

If it says **NOT SAFE**, fix the receiver or Kafka first. If rsyslog must restart anyway, restart it and
then run section 6.

Log rotation that sends `HUP` is not a restart and does not need this check.

## 6. Find gaps

```bash
/opt/isp-log-platform/bin/isp-kafka audit \
  --config /etc/isp-log-platform/platform.yaml \
  --inventory /etc/isp-log-platform/devices.yaml \
  --input <log-archive>/YYYY/MM/DD/HH \
  --rsyslog-stats /var/log/isp-forward/rsyslog-stats.log \
  --missing-out /var/tmp/isp-missing-$(date +%Y%m%d-%H%M%S).jsonl \
  --require-reconciled
```

| Field | Meaning |
|---|---|
| `missing_lines` | Archive lines not in Kafka |
| `rsyslog_discarded` | Lines the forward discarded and counted |
| `rsyslog_queued` | Lines still waiting |
| `unexplained_lines` | Missing lines that no counter explains. **Must be 0** |
| `retry_copies` | Records that repeat an ingest id. Left out of the comparison |
| `missing_ranges` | The largest gaps as file, first line and last line |

`--missing-out` writes **every** gap, one JSON object per line, with positions and no log content. Treat
the file as internal anyway, because it names archive paths.

Limits today:

- The audit compares the **whole topic** with the given files, so give it every archive file in Kafka's
  retained window, or the other lines show up as extra.
- It holds at most 10 million lines, so it suits test runs and short windows. Continuous production
  reconciliation is Step 1.10.
- **Backfilling a range is Step 1.10.** Keep the `--missing-out` file until then. Do not replay a whole
  minute file to fill a small gap: its lines would get new ids and duplicate what is already in Kafka.

## 7. Roll back

This removes the forward and leaves the archive as it was.

```bash
/opt/isp-log-platform/bin/pre-restart-check.sh --timeout 120
rm /etc/rsyslog.d/90-forward-isp-platform.conf
rsyslogd -N1 && systemctl restart rsyslog
systemctl disable --now isp-forward
nft delete table inet isp_forward
sed -i '\#/etc/nftables/isp-forward-5514.nft#d' /etc/sysconfig/nftables.conf
semanage port -d -t isp_forward_port_t -p tcp 5514
semodule -r isp_forward
```

Confirm the archive is still growing. The saved queue stays in `/var/lib/rsyslog/isp-forward` until you
decide to keep or remove it.

## 8. Sender allowlists

```bash
isp-inventory generate --inventory devices.yaml --out /root/isp-allowlists-$(date +%F)
```

The output has the L1 firewalld ipsets with apply and rollback scripts, the L2 rsyslog list and a manifest.
**Monitor** is the default: unknown senders are counted and nothing is blocked. Do not install them until
the real sender IPs are known (D-30).

**Enforce** needs `--enforce --owner-approval <reference>` and refuses placeholder addresses. It can drop
traffic from a router missing from the inventory, so it needs the owner's explicit approval.

## 9. What to watch

| Signal | Source | Action |
|---|---|---|
| `discarded.full` or `discarded.nf` rising on `isp_forward` queues | impstats | The forward is overloaded or down. Check the receiver and Kafka, then plan a backfill |
| Queue `size` or `isp_forward queue[DA]` growing | impstats | The receiver or Kafka is slow |
| Queue filesystem above 80% | `df` | Act before it fills. Lines lost there are not counted as discards |
| rsyslog errors about the queue or disk | system log | Treat as line loss and run section 6 |
| `isp_forward_lines_in_flight` stuck above 0 | port 9598 | Kafka is not acknowledging |
| `isp_forward_retries_suppressed_total` rising | port 9598 | Normal after a failure. Constant growth means repeated retries |
| `isp_forward_invalid_frames_total` rising | port 9598 | Something other than this rsyslog config is writing to the port |
| `isp_forward_source_last_seen_seconds` too old | port 9598 | A router has gone silent |
