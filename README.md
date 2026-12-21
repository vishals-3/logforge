# logforge

[![CI](https://github.com/vishals-3/logforge/actions/workflows/ci.yml/badge.svg)](https://github.com/vishals-3/logforge/actions/workflows/ci.yml)

A partitioned, replicated append-only log broker core in dependency-free
Python 3.11+ — the layer underneath Kafka / Redpanda-style systems, built
from the algorithms with deterministic, injected time:

- **Partitions & segments**: key-hash partitioning (CRC32, stable per key),
  round-robin for null keys, rolling segments by size/record count,
  CRC32-framed records verified on fetch
- **Replication**: one leader per partition, followers fetch in explicit
  `replicate()` ticks, **ISR** membership by lag + fetch freshness,
  **high watermark** = min LEO over the ISR — consumers only see committed
  records, `acks=all` is rejected below `min_insync`
- **Failover**: election among live ISR members (highest LEO wins);
  no ISR member alive ⇒ partition goes offline instead of losing data
  (unclean election is opt-in); divergent uncommitted tails are truncated
  and offsets reused cleanly
- **Idempotent producers**: `(producer_id, sequence)` deduplication per
  partition — retries return the original offset, gaps are rejected
- **Consumer groups**: range + round-robin assignors, generation fencing
  (zombie members can't commit), committed offsets and lag
- **Compaction & retention**: latest-per-key over sealed segments with
  sparse stable offsets, tombstone lifecycle (visible one pass, dropped
  the next), time/size retention over sealed segments

```python
from logforge import Cluster

c = Cluster(brokers=(0, 1, 2))
c.create_topic("events", partitions=6, replication_factor=3, min_insync=2)
r = c.produce("events", b"user-42", b"clicked", producer_id=7, sequence=0)
c.replicate()                       # followers fetch; HW advances
batch = c.fetch("events", r.partition, offset=0)   # committed records only
c.fail_broker(c.leader("events", r.partition))     # ISR failover, no loss
```

## Measured (this machine, `bench/bench.py`, 60k records)

| workload | result |
|---|---|
| produce + replicate, 6 partitions RF3, 100B values | ~178k rec/s |
| fetch committed | ~622k rec/s |
| compaction, 60k rec / 5k keys | 53k removed (88.3%) in 17 ms |

## Tests

12 tests: HW gating, min-ISR rejection, failover preserving committed
records, uncommitted-tail truncation, offline-instead-of-data-loss,
producer dedupe/gap, ISR lag eviction, group assignors + fencing,
compaction/tombstones, retention, CRC corruption, partitioning + lag.

```bash
python3 -m unittest discover -s tests -v
python3 bench/bench.py
```

## Honest limits

Single-process deterministic simulation (no socket protocol, replication
is tick-driven), no cross-partition transactions, no tiered storage or
quotas. The point is the broker semantics — ISR/HW, election safety,
idempotence, fencing, compaction — in a form that can be tested exactly.

MIT licensed. See [ARCHITECTURE.md](ARCHITECTURE.md).
