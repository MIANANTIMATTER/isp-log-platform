# Capacity plan and measurement method

- **Status:** D-02 **pending measurement**. The project owner is measuring real MB/min and events
  per second (EPS) on the log server. Every number below is arithmetic on assumptions, **not** a
  sizing or throughput claim (spec 13, 17.1). Measured results from the first real sample are in
  `docs/measurements/2026-11-21-real-log-sample.md`.
- **Units:** decimal (1 MB = 10^6 bytes, 1 GB = 10^9, 1 TB = 10^12, 1 PB = 10^15). Year = 365 days.

## 1. The inconsistency in the spec (D-02)

The spec states two different input rates:

| Location | Rate | Derived values in the spec |
|---|---|---|
| Document control, section 6.2, section 20 | **2 GB/min ≈ 33.33 MB/s** | 6.2: "five minutes represents about 10 GB raw" (consistent) |
| Section 2 table | **4 GB/min** | "≈70.33 MB/s", "6 TB/day", "120.4 TB / 30 days", "400.2 TB / 90 days", "≈2.05 PB/year" |
| Section 2.1 compression table | (implied 2 GB/min) | 3:1 -> 960 GB/day, which is 2.88 TB/day ÷ 3, so it uses **2 GB/min** |

The section 2 derived values are internally inconsistent: 4,000 MB ÷ 60 s = **66.67 MB/s**
(not 70.33); 240 GB/h x 24 = **5.76 TB/day** (not 6); and 30 and 90 days at either rate match
neither scenario. The compression table in 2.1 actually uses 2 GB/min.

**Decision needed (D-02):** confirm the average rate, peak rate and EPS from measurements
(section 4). Until then both scenarios are carried.

## 2. Raw input, recomputed

| Measure | Scenario A: 2 GB/min | Scenario B: 4 GB/min | Formula |
|---|---|---|---|
| Per second | **33.33 MB/s** | **66.67 MB/s** | MB/min ÷ 60 |
| Per hour | 120 GB | 240 GB | x 60 |
| Per day | 2.88 TB | 5.76 TB | x 24 |
| Per 30 days | 86.4 TB | 172.8 TB | x 30 |
| Per 90 days | 259.2 TB | 518.4 TB | x 90 |
| Per year | 1,051.2 TB ≈ 1.05 PB | 2,102.4 TB ≈ 2.10 PB | x 365 |

Events per second at the measured mean line size of the real sample (**~274 bytes**, 40 lines,
p50 264 B, p90 301 B, max 329 B; a tiny sample, so measure properly):

| | Scenario A | Scenario B |
|---|---|---|
| EPS at 274 B/event | ≈ 122,000 | ≈ 243,000 |
| Events per day | ≈ 10.5 billion | ≈ 21.0 billion |

## 3. Compressed normalized data (illustrative ratios; do not assume any of them)

Compressed size = raw ÷ ratio. Ratios must be measured on representative data (spec 2.1).

### Scenario A: 2 GB/min (2.88 TB/day raw)

| Ratio | Per day | Per 30 days | Per 90 days | Per year |
|---|---|---|---|---|
| 3:1 | 960 GB | 28.8 TB | 86.4 TB | 350.4 TB |
| 5:1 | 576 GB | 17.28 TB | 51.84 TB | 210.24 TB |
| 10:1 | 288 GB | 8.64 TB | 25.92 TB | 105.12 TB |
| 20:1 | 144 GB | 4.32 TB | 12.96 TB | 52.56 TB |
| 30:1 | 96 GB | 2.88 TB | 8.64 TB | 35.04 TB |

### Scenario B: 4 GB/min (5.76 TB/day raw)

| Ratio | Per day | Per 30 days | Per 90 days | Per year |
|---|---|---|---|---|
| 3:1 | 1,920 GB | 57.6 TB | 172.8 TB | 700.8 TB |
| 5:1 | 1,152 GB | 34.56 TB | 103.68 TB | 420.48 TB |
| 10:1 | 576 GB | 17.28 TB | 51.84 TB | 210.24 TB |
| 20:1 | 288 GB | 8.64 TB | 25.92 TB | 105.12 TB |
| 30:1 | 192 GB | 5.76 TB | 17.28 TB | 70.08 TB |

## 4. Storage model (spec 13.1, written out)

```
raw_per_day                = average_raw_MB_per_s x 86,400                      (bytes/day)

normalized_retained        = raw_per_day / ratio_normalized x retention_days_normalized
raw_archive_retained       = raw_per_day / ratio_raw_archive x retention_days_raw_archive
quarantine_retained        = raw_per_day x quarantine_fraction x retention_days_quarantine
index_and_catalog_overhead = normalized_retained x index_overhead_fraction
                             + catalog_db_size (+ its WAL and backups)
kafka_backlog              = average_raw_MB_per_s x 3,600 x kafka_retention_hours
                             x replication_factor / ratio_kafka_compression
                             (all topics: raw + canonical + quarantine)
compaction_and_recovery    = largest_concurrent_rewrite (late-segment compaction, index rebuild,
                             restore staging), typically >= 1-2 days of normalized data
replication_and_backups    = (normalized_retained + raw_archive_retained + catalog)
                             x (storage_replicas - 1)
                             + backup_copies x backup_size / ratio_backup
operational_headroom       = (sum of all above) x headroom_fraction   (keep >= 15-25% free)

total_capacity = normalized_retained + raw_archive_retained + quarantine_retained
               + index_and_catalog_overhead + kafka_backlog + compaction_and_recovery
               + replication_and_backups + operational_headroom
```

Every input on the right-hand side is either a decision (retention, replicas, headroom) or a
measurement (rates, ratios, fractions, overheads). Section 5 says how to measure them.

**Example, purely to show the arithmetic** (single server, scenario A; assumed ratios 10:1
normalized, 10:1 raw archive; 90-day retention for both; 24 h Kafka at RF 1 with 4:1 producer
compression, raw topic only; 5% index overhead; no extra storage replicas; 20% headroom):

| Term | Value |
|---|---|
| normalized_retained | 2.88 TB ÷ 10 x 90 = 25.92 TB |
| raw_archive_retained | 2.88 TB ÷ 10 x 90 = 25.92 TB |
| index overhead | 25.92 TB x 0.05 ≈ 1.30 TB |
| kafka_backlog | 33.33 MB/s x 3,600 x 24 x 1 ÷ 4 ≈ 0.72 TB (2.88 TB uncompressed) |
| compaction/recovery (2 days normalized) | ≈ 0.58 TB |
| subtotal | ≈ 54.4 TB |
| + 20% headroom | **≈ 65 TB** before backups |

Do not use this as a hardware order; it changes by an order of magnitude with the ratios.

### Parser benchmark (development machine, Step 1.2)

`make bench`: about **427,000 lines/second on one thread** (95% interval 411,000-442,000).
Hardware: Intel Core i7-1185G7 laptop, WSL2, Rust 1.100.0 release build, 16 anonymized real
fixture lines, in memory. This measures **parsing and validation only**, with no I/O, Kafka,
compression or Parquet, on a machine that is not the production server. It is not a capacity
or throughput claim (spec 13.1).

### Offline tool (`isp-parse`, Step 1.3)

Static musl binary on the same laptop, 1,000,000 repeated anonymized lines (269 MB): **135,000-171,000
lines/second** on one thread, **about 2-3 MB RSS**. Runs varied noticeably; a glibc build reached
172,000-254,000. Event JSON output is about **1.8 KB per event, roughly 7x the raw line**. This is
not a production figure. Measure real files with `docs/runbooks/measure-real-logs.md`.

### Segment writer (`isp-segment`, Step 1.4)

Same laptop, one thread, 499,980 **synthetic** lines (121 MB raw): about **42,000 rows/second** and
**about 284 MB peak RSS**. Most of that time is parsing the JSON input; the production path uses
Protobuf. On this synthetic data, compression was 3.8:1 with `raw_message` and 9.3:1 without it, and
`raw_message` was 59% of the Parquet size. **These are not real ratios:** the generator uses random
ports and addresses. Measure real logs with `docs/runbooks/measure-real-logs.md` section 8.

### Single-server notes (ADR 0014)

- **Shared disk I/O:** the host writes the rsyslog files, Kafka segments, Parquet and PostgreSQL WAL
  at the same time. Measure them together, on separate volumes, under the real load.
- **Kafka:** retaining `normalized.events` as long as `raw.syslog` adds its compressed size on top of
  the example above. Retention must be set from the real `/var/lib/kafka` volume.
- **Forward queue:** the planned 50 GB rsyslog queue holds about **25 minutes** at 2 GB/min, or about
  **12.5 minutes** at 4 GB/min, before compression or framing overhead. A longer outage needs
  backfill from the archive.
- **Raw evidence (D-08, D-20):** if the existing rsyslog archive stays the raw evidence store, do not
  count `raw_archive_retained` twice. Storing `raw_message` in every Parquet row may significantly
  increase normalized size; step 1.4 measures it both ways.

### First real sample (2026-11-21)

Three minutes, 920,806 lines, average line 273.85 bytes, on the same laptop. At that line size,
2 GB/min is **121,721 EPS** and 4 GB/min is **243,441 EPS**. Eight writer shards reached about
197,000 rows/s. With the dominant flows removed, Parquet compressed **5.55:1** with `raw_message` and
**11.74:1** without it, and the raw archive compressed **15.58:1** at Zstd level 6. This is not a
sizing figure: the sample is short and one flow dominates two of its minutes. See `docs/measurements/2026-11-21-real-log-sample.md`.

## 5. Measurement method

Measure on the existing log server (rsyslog writes one file per minute:
`<log-archive>/YYYY/MM/DD/HH/MM.log`). Use at least **7 consecutive days** including a weekday
evening peak. Run read-only commands; keep raw outputs off the repository (they can contain
hostnames).

**On the server, prefer `isp-parse --measure`** (`docs/runbooks/measure-real-logs.md`): a static
binary with no dependencies that also reports the parse and quarantine rates.

Shortcut: `scripts/corpus_stats.py` computes 5.1, 5.3, 5.4 and 5.5 in one streaming pass over an
archive directory (average, busy-hour and peak-minute MB/s and EPS; size percentiles; per-router
counts; collapsed repeats; line-shape mix). The shell commands below do the same with standard
tools on the log server.

### 5.1 Average, busy-hour and per-minute rates (bytes and events)

```bash
# One row per minute file: path, bytes, lines.
cd <log-archive>
find 2026/11 -name '*.log' -type f | sort | while read -r f; do
  printf '%s %s %s\n' "$f" "$(stat -c %s "$f")" "$(wc -l < "$f")"
done > /tmp/minute-stats.txt

# Average MB/s and EPS over the whole period, and the busiest minute.
awk '{b+=$2; l+=$3; n++; if ($2>mb) {mb=$2; mf=$1}}
     END {printf "minutes=%d avg_MB_s=%.2f avg_EPS=%.0f peak_minute=%s peak_MB_s=%.2f\n",
          n, b/n/60/1e6, l/n/60, mf, mb/60/1e6}' /tmp/minute-stats.txt

# Busy hour: sum per YYYY/MM/DD/HH directory, then the maximum.
awk '{split($1,p,"/"); h=p[1]"/"p[2]"/"p[3]"/"p[4]; hb[h]+=$2; hl[h]+=$3}
     END {for (h in hb) printf "%s %.2f %.0f\n", h, hb[h]/3600/1e6, hl[h]/3600}' /tmp/minute-stats.txt \
  | sort -k2 -n | tail -5      # columns: hour, MB/s, EPS
```

### 5.2 Burst rate (per second)

Minute files hide bursts. Count lines per *receive* second, which needs collector timestamps:
either enable a high-precision receive timestamp in rsyslog (`%timegenerated:::date-rfc3339%`) for
a measurement window, or capture packet counts on the collector interface
(`tcpdump -i <if> -w` for a few minutes during the peak, then count packets per second). Report
p50, p99 and max per-second EPS and MB/s. Event timestamps are not suitable for this, because router
clocks are skewed and lines arrive late.

### 5.3 Event-size distribution

```bash
cat 2026/11/19/20/*.log | awk '{print length($0)+1}' | sort -n \
  | awk '{a[NR]=$1} END {print "n="NR, "p50="a[int(NR*.5)], "p90="a[int(NR*.9)],
                          "p99="a[int(NR*.99)], "max="a[NR]}'
```

Include the maximum line length; it sets `ingest.max_message_bytes`.

### 5.4 Per-device rate and vendor mix

```bash
# Field 5 is the syslog tag (router name) in the rsyslog file format.
cat 2026/11/19/20/*.log | awk '{t=$5; sub(":$","",t); n[t]++} END {for (t in n) print n[t], t}' \
  | sort -rn | head -50
```

This gives events per router (hot-partition risk, ADR 0003) and the number of distinct routers.

### 5.5 Collector-side repeat suppression

Count `message repeated` lines and the sum of N: this is how many events rsyslog collapsed
(open question D-13).

```bash
grep -h 'message repeated' 2026/11/19/20/*.log \
  | sed -E 's/.*message repeated ([0-9]+) times.*/\1/' | awk '{n++; s+=$1} END {print n, s}'
```

### 5.6 Compression ratios (Phase 1 benchmark)

On a representative hour: `zstd -3` and `-9` of the raw text (raw-archive ratio) and, once the
segment writer exists, Parquet + Zstd of the normalized events (normalized ratio), with CPU time.
Report hardware, versions, settings and data mix with every result (spec 13.1).

## 6. What to send back for D-02

| Measure | Value |
|---|---|
| Measurement period (dates, days) | |
| Average MB/s and EPS | |
| Busy-hour MB/s and EPS (which hour) | |
| Peak per-second MB/s and EPS (p99, max) | |
| Event size p50 / p90 / p99 / max (bytes) | |
| Number of routers; top-10 router share of events | |
| Collapsed "message repeated" events per hour | |

## 7. Forward path measured on the development laptop (Step 1.8)

These are laptop numbers: Docker Desktop with 8 vCPU and 7.5 GiB, shared by every component. **They are
not server numbers, and 4 GB/min is not claimed.** Details are in ADR 0020.

| Offered rate | Lines | Result |
|---|---:|---|
| 2,000 MB/min | 3.6 million | 0 discards |
| 2,200 MB/min | 3.6 million | 0 discards |
| **2,400 MB/min** | 3.6 million | **0 discards: highest clean step** |
| 2,600 MB/min | 3.6 million | 102,801 discards, all counted |

Each run lasted under 30 seconds and the queues helped, so this is not a long-run capacity. The rate must be
measured on the pilot VM or server (D-35). No disk size is assumed here. The forward queue stays at 50 GB
(D-24), on its own filesystem of at least 55 GB.

## 8. Ingest worker and segment writer measured on the development laptop (Step 1.9)

Laptop numbers again: 8 vCPU shared by Kafka, PostgreSQL, rsyslog, the worker and two writer shards. **They
are not server numbers.** At the real sample's 274 bytes per line, 2 GB/min is about 121,700 lines/s.
Details are in ADR 0021 and `docs/measurements/2026-11-25-ingest-pipeline.md`.

| Stage | Measured | Share of 2 GB/min |
|---|---:|---:|
| Worker processing path, offline, 4 threads, mimalloc | 378,691 lines/s | 311% |
| Worker with Kafka transactions | about 50,000 lines/s | about 41% |
| Writer, 2 shards | 58,660 to 68,275 rows/s | about 48 to 56% |

In the worker, 73% of the time is producing and committing the Kafka transaction. The worker must overlap
parsing with its commit before Step 1.12 measures capacity on the pilot server (D-35).

Parquet format v2 measured 22.0 to 22.2 bytes per row on the real sample, all columns included, with
`raw_message` at 6.6 to 6.7. It measured 98.9 bytes per row on fictional data, whose lines are all distinct.
The real sample compresses far better because 80.7% of its lines repeat an earlier line, so this ratio has to
be confirmed on a busy hour before it is used for sizing (D-20).

