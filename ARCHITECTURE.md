# logforge architecture

## Safety argument

A record is *committed* once its offset is below the high watermark,
HW = min LEO over the ISR. Every ISR member therefore holds every
committed record. Clean election only promotes a live ISR member, so
the new leader holds all committed records; anything past its LEO was
never visible to a committed reader and is truncated. If no ISR member
is alive the partition refuses writes (`PartitionOffline`) rather than
elect a stale replica — availability is sacrificed for durability,
exactly Kafka's default (`unclean.leader.election.enable=false`).
`acks=all` additionally requires `|ISR| >= min_insync` at produce time,
so an acknowledged write is on at least `min_insync` brokers before the
producer is told it succeeded (once replicated; `ProduceResult.committed`
reports whether the HW already covers it).

## ISR dynamics

A follower is in the ISR iff its lag (leader LEO − follower LEO) is
within `max_lag_records` and it fetched within `replica_lag_time_ms`
(injected clock). Lagging followers are evicted so they don't pin the
HW; they rejoin on catch-up. On clean election, surviving ISR members
stay in sync; on unclean election only the winner is trusted until
followers re-replicate.

## Idempotence

Per partition, `producer_id -> (last_sequence, {sequence: offset})`.
A retry with a seen sequence returns the original offset with
`duplicate=True` and appends nothing; a sequence other than
`last + 1` raises `OutOfOrderSequence`. This is Kafka's idempotent
producer without transactions: at-least-once retries become
effectively-once appends within a partition.

## Consumer groups

Join/leave triggers a rebalance and bumps the generation. Range
assignor gives contiguous partition ranges per topic; round-robin
spreads partitions evenly. Offset commits must carry the current
generation and own the partition, otherwise `FencedGeneration` — a
paused/zombie member from before a rebalance cannot move offsets.

## Compaction & retention

Compaction scans sealed segments, keeps the highest-offset record per
key, and preserves offsets (the log becomes sparse; fetch skips gaps).
Tombstones (null value) are kept through the first compaction that sees
them so consumers observe the delete, then dropped. Retention drops
whole sealed segments by age or total size; the active segment is never
dropped. Neither operation touches the HW or producer state.

## Layout

- `src/logforge/broker.py` — Cluster, partitions/segments, replication,
  election, groups, compaction (single module, stdlib only)
- `tests/test_logforge.py` — 12 tests, deterministic (injected time)
- `bench/bench.py` — produce/replicate, fetch, compaction throughput
