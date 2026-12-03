# Failure coverage: spec §11.3 and Step 1.11a

Which test proves each required failure behaviour. **Forward** is `scripts/e2e_forward.py` (`make test-e2e`),
**pipeline** is `scripts/e2e_pipeline.py` (`make test-pipeline`), **catalog** is the PostgreSQL integration test
(`crates/catalog/tests/postgres.rs`). All use fictional data in throwaway containers. Every e2e scenario ends
with reconciliation: each archive line has exactly one output, with 0 unexplained.

State on 2026-11-28, after Step 1.11a2. Quick profile in every part; the full-size suite runs once, at 1.12e
(working rule 3).

## Spec §11.3

| Failure | Required behaviour | Covered by | Status |
|---|---|---|---|
| Collector restart or loss | Restart or reconnect; source gaps visible in counters | Forward `receiver-crash`, `receiver-restart`, `rsyslog-restart`, `rsyslog-restart-undrained` (the gap is found exactly); pipeline `receiver-kill`, `device-silent` (`DeviceSilent` alert) | Covered |
| Kafka broker loss | Replication and ISR handle the documented fault model | Forward `kafka-down`; pipeline `kafka-restart` (Kafka killed while idle: strict) and `kafka-crash` (killed mid-transaction: no loss and no copies; may end in a detected stall, ADR 0021). On the single server Kafka keeps one copy (`replication_factor: 1`, an accepted risk: ADR 0003, ADR 0014), so the fault model is a broker restart without loss | Covered for the single-node model |
| Parser crash | Replay from the durable buffer; no silent offset advance | Pipeline `worker-kill`, `rebalance`; offsets and output commit in one Kafka transaction (ADR 0021) | Covered |
| Writer crash mid-file | Temp file not searchable; recovery reconciles safely | Pipeline `writer-kill`; catalog `a_crash_before_registration_is_recovered`, `reconciliation_never_registers_an_uncommitted_checkpoint` | Covered |
| Disk full | Backpressure, alerts and safe admission; no RAM exhaustion | Pipeline `disk-full`, `write-failure` (writer and quarantine store pause, nothing lost); forward `buffer-full`, `queue-filesystem` (rsyslog's spool) | Covered |
| PostgreSQL unavailable | Nothing searchable without a catalog commit | Pipeline `postgres-down` | Covered |
| Network interruption | Backoff, bounded queues, visible lag and replay | Forward `connection-reset`, `kafka-down`; pipeline `long-outage` (Step 1.11a2: 2 minutes, replayed from rsyslog's disk queue, `PipelineDown` fires and resolves) | Covered |
| Corrupt segment or index | Checksum and read validation; quarantine and rebuild the index | Catalog `a_corrupt_file_is_caught_by_checksum_verification`, `a_corrupt_unregistered_segment_is_never_registered`, `a_missing_file_leaves_search_and_returns_when_restored`, `an_unmounted_volume_cannot_empty_search`; pipeline `hostile-input` runs `isp-catalog reconcile --verify-checksums` | Covered |
| Restore | Restore catalog, config and segments against a defined RPO and RTO | Not tested yet. Backup and restore are not part of Step 1.11; the RPO and RTO are to be agreed with the ISP (spec §11.4), and the archive's own backup and retention wait for D-08 | **Open** |

## Step 1.11a list

| Required | Covered by | Result |
|---|---|---|
| rsyslog restart with `pre-restart-check.sh` | Forward `rsyslog-restart` | The check passes, then the restart loses nothing |
| rsyslog restart without it | Forward `rsyslog-restart-undrained` | The check refuses; a forced restart's gap is found exactly |
| Forward queue full | Forward `buffer-full` | Every discard is counted by rsyslog and reconciled |
| Forward-queue replay after a long outage | Pipeline `long-outage` | 50,000 of 50,000 lines exactly once, 0 discards, disk queue peak 36,736 lines |
| Clock-skew burst | Pipeline `hostile-input` | 500 of 500 quarantined as `CLOCK_SKEW` (enforce mode) |
| Oversized and binary lines | Pipeline `hostile-input` | Binary: 200 of 200 `INVALID_UTF8`. Over 8 KiB: rsyslog splits each line into pieces; all are archived and quarantined |
| A router sending garbage | Pipeline `hostile-input` | 200 of 200 `UNSUPPORTED_FORMAT` |
| NAT-pool mismatch storm | Pipeline `hostile-input` | 5,000 of 5,000 `NAT_POOL_MISMATCH`; the `NatPoolMismatch` email names the device |
| Never silent loss | Every scenario | 0 unexplained against the archive; `reconcile-range` also reconciles in `range`, `hostile-input` and `long-outage` |
| No partial segment searchable | Pipeline `writer-kill`, `disk-full`, `write-failure`, `postgres-down`, `hostile-input`; catalog tests above | Covered |

Found by these tests and fixed: the quarantine store stopped for good on the first `INVALID_UTF8` record
(migration 11, ADR 0023 note from 1.11a1).
