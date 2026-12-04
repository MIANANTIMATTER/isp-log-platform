# Runbook: Kafka topics and log replay

**Purpose:** create and check the topics, replay archive files into Kafka, and prove nothing changed.

**Who:** a platform administrator. `isp-kafka` never deletes a topic or changes an existing one.

## 1. Required broker settings

Add these to the broker's `server.properties`. Without them, the flush policy silently does nothing
(ADR 0019).

```properties
log.flush.scheduler.interval.ms=200
log.flush.interval.ms=9223372036854775807
auto.create.topics.enable=false
unclean.leader.election.enable=false
```

## 2. Set the disk budget

In `platform.yaml`, set `kafka.disk_budget_gib` to the space Kafka may use on its volume, leaving at
least 20% free. Retention stops at this size even if 24 hours have not passed.

## 3. Create and check topics

```bash
isp-kafka topics --config configs/platform.yaml          # report only
isp-kafka topics --config configs/platform.yaml --apply  # create what is missing
```

| Status | Meaning | What to do |
|---|---|---|
| `ok` | Matches the configuration | Nothing |
| `created` | Created by this run | Nothing |
| `missing` | Does not exist | Run with `--apply` |
| `drift: ...` | Exists but differs | Review it. Change it by hand only with an approved plan |

Exit code 3 means at least one topic is missing or has drifted.

## 4. Spread a very busy router

If one router carries a large share of traffic, set this in `devices.yaml` and raise `config_version`:

```yaml
    partitioning:
      key_buckets: 96
```

## 5. Replay archive files

Use this to feed real logs through the pipeline until live routers are connected. Input files are only
read.

```bash
isp-kafka replay --config configs/platform.yaml --inventory configs/devices.yaml \
  --tenant <tenant-id> --input <archive-directory>
isp-kafka verify --config configs/platform.yaml --input <archive-directory>
```

`verify` passes only if the topic holds exactly the same lines as the files, including duplicates. It
needs a topic that holds nothing else.

**Real logs:** replay them only into a throwaway local broker with in-memory storage, and destroy it
afterwards (ADR 0015). Never put them in the persistent development volume.

## 6. Counters

| Output | Meaning |
|---|---|
| `acknowledged` | Records the broker confirmed |
| `failed` | Records not delivered. Must be 0 |
| `backpressure_waits` | Times the producer waited for queue space. Normal in bursts; nothing is dropped |

These counters are also on `isp-forward`'s `/metrics` (Step 1.10a, `docs/runbooks/metrics.md`), read by `isp-monitor`.

## 7. Development

```bash
make dev-up            # PostgreSQL and Kafka on loopback
make test-integration  # catalog and Kafka tests, including a broker crash
make dev-down          # stop them and keep their data
```

## Rollback

Nothing in this step touches production. Topics are created only by an explicit `--apply`. If a topic
was created by mistake, remove it by hand with Kafka's own tools after checking that it holds no data
you need.
