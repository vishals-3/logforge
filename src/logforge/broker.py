"""logforge — the broker core underneath Kafka/Redpanda-style systems.

Modelled, deterministically and with injected time (int64 ms):

* Topics split into partitions; each partition is an append-only log of
  CRC32-framed records in rolling segments, replicated to N brokers.
* One leader per partition. Followers fetch from the leader in explicit
  ``replicate()`` ticks. The in-sync replica set (ISR) is followers whose
  lag is within bounds and who fetched recently; the high watermark (HW)
  is the minimum log-end-offset over the ISR. Consumers only see records
  below the HW, so an acknowledged (acks=all) record survives any single
  broker loss as long as an ISR member remains.
* Leader election picks the ISR member with the highest LEO. With no ISR
  member alive the partition goes offline rather than risk data loss,
  unless unclean election is explicitly enabled. Divergent follower tails
  are truncated to the new leader's log on rejoin.
* Idempotent producers: (producer_id, sequence) per partition is
  deduplicated — a retried produce returns the original offset instead of
  appending twice; a sequence gap is rejected.
* Consumer groups: range and round-robin assignors, generation fencing
  (a zombie member from an old generation cannot commit offsets),
  committed-offset store and per-partition lag.
* Log compaction over sealed segments keeps the latest record per key
  (offsets stay sparse and stable); tombstones survive one compaction
  pass and are dropped by the next. Time/size retention drops sealed
  segments.

Honest limits: single-process simulation, no socket protocol, no
transactions (exactly-once across partitions), no tiered storage.
"""
from __future__ import annotations

import zlib
from dataclasses import dataclass, field


class UnknownTopic(Exception):
    pass


class PartitionOffline(Exception):
    pass


class NotEnoughReplicas(Exception):
    pass


class OutOfOrderSequence(Exception):
    pass


class FencedGeneration(Exception):
    pass


class CorruptRecord(Exception):
    pass


@dataclass
class Record:
    offset: int
    key: bytes | None
    value: bytes | None          # None value == tombstone
    timestamp_ms: int
    producer_id: int = -1
    sequence: int = -1
    crc: int = 0

    def size(self) -> int:
        return 24 + len(self.key or b"") + len(self.value or b"")

    def compute_crc(self) -> int:
        return zlib.crc32((self.key or b"") + b"\x00" + (self.value or b""))


@dataclass
class ProduceResult:
    partition: int
    offset: int
    committed: bool              # offset < HW at return time
    duplicate: bool = False


@dataclass
class FetchResult:
    records: list
    high_watermark: int
    log_end_offset: int


@dataclass
class _Segment:
    base_offset: int
    records: list = field(default_factory=list)
    size_bytes: int = 0
    max_timestamp_ms: int = 0
    sealed: bool = False
    compacted_once: bool = False


@dataclass
class _Replica:
    broker: int
    leo: int = 0                 # log end offset on this replica
    last_fetch_ms: int = 0
    alive: bool = True


class _Partition:
    def __init__(self, topic, index, replicas, cfg):
        self.topic, self.index, self.cfg = topic, index, cfg
        self.replicas = [_Replica(b) for b in replicas]
        self.leader = replicas[0]
        self.isr = set(replicas)
        self.segments = [_Segment(0)]
        self.hw = 0
        self.next_offset = 0
        self.producer_state = {}   # pid -> (last_sequence, {seq: offset})
        self.offline = False

    # -- log helpers -----------------------------------------------------
    def _active(self):
        return self.segments[-1]

    def append(self, rec: Record):
        seg = self._active()
        if seg.records and (seg.size_bytes + rec.size() > self.cfg["segment_bytes"]
                            or len(seg.records) >= self.cfg["segment_records"]):
            seg.sealed = True
            seg = _Segment(rec.offset)
            self.segments.append(seg)
        seg.records.append(rec)
        seg.size_bytes += rec.size()
        seg.max_timestamp_ms = max(seg.max_timestamp_ms, rec.timestamp_ms)
        self.next_offset = rec.offset + 1

    def records_from(self, offset, limit):
        out = []
        for seg in self.segments:
            for rec in seg.records:
                if rec.offset >= offset:
                    out.append(rec)
                    if len(out) >= limit:
                        return out
        return out

    def all_records(self):
        return [r for seg in self.segments for r in seg.records]

    def truncate_to(self, offset):
        """Drop records with offset >= `offset` (divergent tail)."""
        kept = [r for r in self.all_records() if r.offset < offset]
        self.segments = [_Segment(kept[0].offset if kept else offset)]
        seg = self.segments[0]
        for rec in kept:
            seg.records.append(rec)
            seg.size_bytes += rec.size()
            seg.max_timestamp_ms = max(seg.max_timestamp_ms, rec.timestamp_ms)
        self.next_offset = offset
        self.hw = min(self.hw, offset)


class Cluster:
    def __init__(self, brokers=(0, 1, 2)):
        self.brokers = list(brokers)
        self.alive = {b: True for b in self.brokers}
        self.now_ms = 0
        self.topics = {}           # name -> list[_Partition]
        self._rr = {}              # topic -> round-robin cursor (null keys)
        self.groups = {}           # group -> dict(members, generation, assignment, offsets)

    def advance(self, ms: int):
        self.now_ms += ms

    # -- topics ----------------------------------------------------------
    def create_topic(self, name, partitions=3, replication_factor=3,
                     min_insync=2, segment_bytes=1 << 20, segment_records=1000,
                     max_lag_records=1000, replica_lag_time_ms=10_000,
                     unclean_election=False):
        if name in self.topics:
            raise ValueError(f"topic {name} exists")
        cfg = dict(min_insync=min_insync, segment_bytes=segment_bytes,
                   segment_records=segment_records,
                   max_lag_records=max_lag_records,
                   replica_lag_time_ms=replica_lag_time_ms,
                   unclean_election=unclean_election)
        parts = []
        for i in range(partitions):
            replicas = [self.brokers[(i + j) % len(self.brokers)]
                        for j in range(replication_factor)]
            parts.append(_Partition(name, i, replicas, cfg))
        self.topics[name] = parts
        self._rr[name] = 0
        return parts

    def _parts(self, topic):
        if topic not in self.topics:
            raise UnknownTopic(topic)
        return self.topics[topic]

    def partition_for(self, topic, key):
        parts = self._parts(topic)
        if key is not None:
            return zlib.crc32(key) % len(parts)
        p = self._rr[topic] % len(parts)
        self._rr[topic] += 1
        return p

    # -- produce ---------------------------------------------------------
    def produce(self, topic, key, value, partition=None, producer_id=-1,
                sequence=-1, acks="all"):
        parts = self._parts(topic)
        if partition is None:
            partition = self.partition_for(topic, key)
        part = parts[partition]
        if part.offline or not self.alive[part.leader]:
            raise PartitionOffline(f"{topic}-{partition}")
        if acks == "all" and len(part.isr) < part.cfg["min_insync"]:
            raise NotEnoughReplicas(
                f"{topic}-{partition}: ISR {sorted(part.isr)} < min_insync "
                f"{part.cfg['min_insync']}")
        if producer_id >= 0:
            last_seq, seen = part.producer_state.get(producer_id, (-1, {}))
            if sequence in seen:                    # retry: dedupe
                return ProduceResult(partition, seen[sequence],
                                     seen[sequence] < part.hw, duplicate=True)
            if sequence != last_seq + 1:
                raise OutOfOrderSequence(
                    f"pid {producer_id}: expected {last_seq + 1}, got {sequence}")
        rec = Record(part.next_offset, key, value, self.now_ms,
                     producer_id, sequence)
        rec.crc = rec.compute_crc()
        part.append(rec)
        for rep in part.replicas:
            if rep.broker == part.leader:
                rep.leo = part.next_offset
                rep.last_fetch_ms = self.now_ms
        if producer_id >= 0:
            last_seq, seen = part.producer_state.get(producer_id, (-1, {}))
            seen[sequence] = rec.offset
            part.producer_state[producer_id] = (sequence, seen)
        self._advance_hw(part)
        return ProduceResult(partition, rec.offset, rec.offset < part.hw)

    # -- replication / ISR / HW ------------------------------------------
    def replicate(self, max_records_per_follower=10_000):
        """One replication tick: every live follower fetches from its leader."""
        for parts in self.topics.values():
            for part in parts:
                if part.offline or not self.alive[part.leader]:
                    continue
                for rep in part.replicas:
                    if rep.broker == part.leader or not self.alive[rep.broker]:
                        continue
                    if rep.leo > part.next_offset:   # divergent tail
                        rep.leo = part.next_offset
                    rep.leo = min(part.next_offset,
                                  rep.leo + max_records_per_follower)
                    rep.last_fetch_ms = self.now_ms
                self._update_isr(part)
                self._advance_hw(part)

    def _update_isr(self, part):
        isr = {part.leader}
        for rep in part.replicas:
            if rep.broker == part.leader or not self.alive[rep.broker]:
                continue
            lag = part.next_offset - rep.leo
            fresh = self.now_ms - rep.last_fetch_ms <= part.cfg["replica_lag_time_ms"]
            if lag <= part.cfg["max_lag_records"] and fresh:
                isr.add(rep.broker)
        part.isr = isr

    def _advance_hw(self, part):
        leos = [rep.leo for rep in part.replicas if rep.broker in part.isr]
        if leos:
            part.hw = max(part.hw, min(leos))

    def high_watermark(self, topic, partition):
        return self._parts(topic)[partition].hw

    def isr(self, topic, partition):
        return sorted(self._parts(topic)[partition].isr)

    def leader(self, topic, partition):
        return self._parts(topic)[partition].leader

    # -- fetch ------------------------------------------------------------
    def fetch(self, topic, partition, offset=0, max_records=100,
              read_committed=True):
        part = self._parts(topic)[partition]
        limit = part.hw if read_committed else part.next_offset
        recs = [r for r in part.records_from(offset, max_records * 2)
                if r.offset < limit][:max_records]
        for rec in recs:
            if rec.crc != rec.compute_crc():
                raise CorruptRecord(f"{topic}-{partition}@{rec.offset}")
        return FetchResult(recs, part.hw, part.next_offset)

    # -- failure / election ------------------------------------------------
    def fail_broker(self, broker):
        self.alive[broker] = False
        for parts in self.topics.values():
            for part in parts:
                if broker in part.isr:
                    part.isr.discard(broker)
                if part.leader == broker:
                    self._elect(part)
                self._advance_hw(part)

    def recover_broker(self, broker):
        self.alive[broker] = True
        for parts in self.topics.values():
            for part in parts:
                for rep in part.replicas:
                    if rep.broker == broker:
                        rep.last_fetch_ms = self.now_ms
                if part.offline:
                    self._elect(part)

    def _elect(self, part):
        candidates = [rep for rep in part.replicas
                      if self.alive[rep.broker] and rep.broker in part.isr]
        unclean = False
        if not candidates and part.cfg["unclean_election"]:
            candidates = [rep for rep in part.replicas if self.alive[rep.broker]]
            unclean = True
        if not candidates:
            part.offline = True
            return
        winner = max(candidates, key=lambda r: r.leo)
        part.leader = winner.broker
        part.offline = False
        # Clean election: surviving ISR members stay in sync. Unclean:
        # only the winner is trusted until followers re-replicate.
        part.isr = {winner.broker} if unclean else {r.broker for r in candidates}
        # Anything past the winner's LEO was never committed; truncate it
        # so offsets are reused cleanly by the new leader.
        if part.next_offset > winner.leo:
            part.truncate_to(winner.leo)
        self._advance_hw(part)

    # -- compaction / retention --------------------------------------------
    def compact(self, topic):
        """Keep latest record per key across sealed segments.

        Returns records removed. Tombstones survive the first pass that
        sees them (so downstream consumers observe the delete) and are
        dropped by a later pass. Offsets are preserved (sparse log).
        """
        removed = 0
        for part in self._parts(topic):
            sealed = [s for s in part.segments if s.sealed]
            if not sealed:
                continue
            latest = {}
            for seg in sealed:
                for rec in seg.records:
                    if rec.key is not None:
                        latest[rec.key] = rec.offset
            for seg in sealed:
                kept = []
                for rec in seg.records:
                    if rec.key is None or latest[rec.key] == rec.offset:
                        if rec.value is None and seg.compacted_once:
                            removed += 1
                            continue
                        kept.append(rec)
                    else:
                        removed += 1
                seg.records = kept
                seg.size_bytes = sum(r.size() for r in kept)
                seg.compacted_once = True
        return removed

    def apply_retention(self, topic, retention_ms=None, retention_bytes=None):
        removed = 0
        for part in self._parts(topic):
            while len(part.segments) > 1:
                seg = part.segments[0]
                too_old = (retention_ms is not None
                           and self.now_ms - seg.max_timestamp_ms > retention_ms)
                total = sum(s.size_bytes for s in part.segments)
                too_big = retention_bytes is not None and total > retention_bytes
                if too_old or too_big:
                    removed += len(seg.records)
                    part.segments.pop(0)
                else:
                    break
        return removed

    # -- consumer groups -----------------------------------------------------
    def join_group(self, group, member, topics, assignor="range"):
        g = self.groups.setdefault(group, dict(members={}, generation=0,
                                               assignment={}, offsets={}))
        g["members"][member] = list(topics)
        self._rebalance(g, assignor)
        return g["generation"], list(g["assignment"].get(member, []))

    def leave_group(self, group, member, assignor="range"):
        g = self.groups[group]
        g["members"].pop(member, None)
        self._rebalance(g, assignor)

    def _rebalance(self, g, assignor):
        g["generation"] += 1
        members = sorted(g["members"])
        assignment = {m: [] for m in members}
        if members:
            tps = sorted({(t, p.index) for m in members
                          for t in g["members"][m] for p in self._parts(t)})
            if assignor == "roundrobin":
                for i, tp in enumerate(tps):
                    assignment[members[i % len(members)]].append(tp)
            else:  # range: contiguous ranges per topic
                by_topic = {}
                for t, idx in tps:
                    by_topic.setdefault(t, []).append(idx)
                for t, idxs in by_topic.items():
                    per, extra = divmod(len(idxs), len(members))
                    start = 0
                    for i, m in enumerate(members):
                        n = per + (1 if i < extra else 0)
                        assignment[m].extend((t, j) for j in idxs[start:start + n])
                        start += n
        g["assignment"] = assignment

    def commit_offset(self, group, member, generation, topic, partition, offset):
        g = self.groups[group]
        if generation != g["generation"]:
            raise FencedGeneration(
                f"member {member} gen {generation} != current {g['generation']}")
        if (topic, partition) not in g["assignment"].get(member, []):
            raise FencedGeneration(f"{member} does not own {topic}-{partition}")
        g["offsets"][(topic, partition)] = offset

    def committed_offset(self, group, topic, partition):
        return self.groups[group]["offsets"].get((topic, partition), 0)

    def lag(self, group, topic, partition):
        return (self.high_watermark(topic, partition)
                - self.committed_offset(group, topic, partition))
