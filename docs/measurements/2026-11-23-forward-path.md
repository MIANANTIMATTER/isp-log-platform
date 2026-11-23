# Forward path measurements (2026-11-23)

**Scope:** rsyslog 8.2604, `isp-forward`, Kafka 4.3.2 and a sender on one development laptop (Docker
Desktop, 8 vCPU, 7.5 GiB). Input was TCP, except the rsyslog restart scenario, which used UDP. Everything ran
in throwaway containers on an internal network. Synthetic runs used fictional data. The real sample stayed
in memory-only containers that were destroyed afterwards, and only counts were recorded.

**How far to trust it:** these numbers compare designs on one machine. **They are not server numbers, and
4 GB/min is not claimed.** The decision and the full tables are in
[ADR 0020](../adr/0020-forward-receiver-and-ingest-id.md).

## Results

| Measurement | Result |
|---|---|
| Full-size synthetic suite | 22 of 23 scenarios passed |
| The one failure | Crash under load found 8 Kafka copies with a shared ingest id. Lost lines were all counted, with 0 unexplained |
| Archive with forward on versus off | Passed in all 5 overload and health conditions, at 2 GB/min |
| Highest rate step with 0 discards | **2,400 MB/min** for 3.6 million lines (22 s) |
| Next step, 2,600 MB/min | 102,801 discards, all counted |
| Real sample | 920,806 lines, byte-identical to the archive, 0 discards, 0 retry copies, 0 unexplained |
| Real sample with repeat reduction on | 918,869 archived lines, all in Kafka, 0 unexplained |

## Queue designs

2.4 million lines at 2 GB/min, stalled receiver.

| Design | Archive p99 | Main queue peak | Result |
|---|---:|---:|---|
| No forward (two baselines) | 8.0 to 127.7 ms | 4,222 to 20,577 | Baseline |
| One action queue with disk | 879.9 ms | 70,000 | Fails: reaches the delay mark |
| Same, default delay marks | 982.5 ms | 70,000 | Fails |
| Memory only | 12.7 ms | 3,694 | No outage capacity |
| **Memory gate, then disk queue** | **44.1 ms** | **6,408** | **Chosen** |
| Disk queue on a too-small filesystem | 10,313.6 ms | 70,000 | 436,415 lines lost uncounted |

Splitting the disk queue into 2, 4 or 6 parallel shards did not raise its absorption enough to justify the
extra configuration.

## Raw results

`2026-11-23-forward-path-raw/` holds the machine output from fictional data. The benches are in
`scripts/bench/forward/`. Results from the real sample are kept outside the repository.
