import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from logforge import (Cluster, NotEnoughReplicas, OutOfOrderSequence,
                      FencedGeneration, CorruptRecord, PartitionOffline)


def cluster(**topic_kw):
    c = Cluster(brokers=(0, 1, 2))
    c.create_topic("events", partitions=3, replication_factor=3, **topic_kw)
    return c


class TestLogForge(unittest.TestCase):
    def test_hw_advances_only_with_isr_replication(self):
        c = cluster()
        for i in range(5):
            r = c.produce("events", b"k", str(i).encode(), partition=0)
            self.assertFalse(r.committed)          # followers haven't fetched
        self.assertEqual(c.fetch("events", 0).records, [])
        self.assertEqual(len(c.fetch("events", 0, read_committed=False).records), 5)
        c.replicate()
        self.assertEqual(c.high_watermark("events", 0), 5)
        self.assertEqual([r.value for r in c.fetch("events", 0).records],
                         [str(i).encode() for i in range(5)])

    def test_acks_all_rejected_below_min_insync(self):
        c = cluster(min_insync=2)
        c.produce("events", b"k", b"v", partition=0)
        c.replicate()
        leader = c.leader("events", 0)
        for b in (0, 1, 2):
            if b != leader:
                c.fail_broker(b)
        self.assertEqual(c.isr("events", 0), [leader])
        with self.assertRaises(NotEnoughReplicas):
            c.produce("events", b"k", b"v2", partition=0, acks="all")
        c.produce("events", b"k", b"v2", partition=0, acks=1)  # still allowed

    def test_leader_failover_preserves_committed(self):
        c = cluster()
        for i in range(10):
            c.produce("events", b"k", str(i).encode(), partition=1)
        c.replicate()
        old = c.leader("events", 1)
        c.fail_broker(old)
        self.assertNotEqual(c.leader("events", 1), old)
        self.assertEqual(len(c.fetch("events", 1).records), 10)
        c.produce("events", b"k", b"after", partition=1)
        c.replicate()
        self.assertEqual(c.fetch("events", 1, offset=10).records[0].value, b"after")

    def test_uncommitted_tail_truncated_on_election(self):
        c = cluster(min_insync=1)
        for i in range(3):
            c.produce("events", b"k", str(i).encode(), partition=0)
        c.replicate()                                # HW = 3
        c.produce("events", b"k", b"lost", partition=0, acks=1)  # leader only
        c.fail_broker(c.leader("events", 0))
        vals = [r.value for r in c.fetch("events", 0, read_committed=False).records]
        self.assertEqual(vals, [b"0", b"1", b"2"])   # divergent tail gone
        r = c.produce("events", b"k", b"new", partition=0)
        self.assertEqual(r.offset, 3)                # offset reused cleanly

    def test_no_isr_alive_goes_offline_not_data_loss(self):
        c = cluster()
        c.produce("events", b"k", b"v", partition=2)
        c.replicate()
        for b in (0, 1, 2):
            c.fail_broker(b)
        with self.assertRaises(PartitionOffline):
            c.produce("events", b"k", b"v", partition=2)
        c.recover_broker(0); c.recover_broker(1); c.recover_broker(2)
        c.replicate()
        self.assertEqual(len(c.fetch("events", 2).records), 1)

    def test_idempotent_producer_dedupes_retry(self):
        c = cluster()
        r1 = c.produce("events", b"k", b"v", partition=0, producer_id=7, sequence=0)
        r2 = c.produce("events", b"k", b"v", partition=0, producer_id=7, sequence=0)
        self.assertTrue(r2.duplicate)
        self.assertEqual(r1.offset, r2.offset)
        c.replicate()
        self.assertEqual(len(c.fetch("events", 0).records), 1)
        with self.assertRaises(OutOfOrderSequence):
            c.produce("events", b"k", b"v", partition=0, producer_id=7, sequence=5)

    def test_lagging_follower_leaves_isr(self):
        c = cluster(max_lag_records=5)
        for i in range(20):
            c.produce("events", b"k", b"v", partition=0)
        c.replicate(max_records_per_follower=3)      # followers 17 behind
        self.assertEqual(c.isr("events", 0), [c.leader("events", 0)])
        c.replicate()                                # catch up
        self.assertEqual(len(c.isr("events", 0)), 3)

    def test_consumer_group_assignors_and_fencing(self):
        c = cluster()
        gen1, a1 = c.join_group("g", "m1", ["events"])
        self.assertEqual(len(a1), 3)
        gen2, a2 = c.join_group("g", "m2", ["events"])
        self.assertGreater(gen2, gen1)
        owned = a2 + c.groups["g"]["assignment"]["m1"]
        self.assertEqual(sorted(owned), [("events", 0), ("events", 1), ("events", 2)])
        with self.assertRaises(FencedGeneration):    # zombie generation
            c.commit_offset("g", "m1", gen1, "events", a1[0][1], 5)
        tp = c.groups["g"]["assignment"]["m1"][0]
        c.commit_offset("g", "m1", gen2, tp[0], tp[1], 5)
        self.assertEqual(c.committed_offset("g", tp[0], tp[1]), 5)
        # round-robin spreads evenly too
        c.join_group("g2", "a", ["events"], assignor="roundrobin")
        _, ab = c.join_group("g2", "b", ["events"], assignor="roundrobin")
        self.assertIn(len(ab), (1, 2))

    def test_compaction_keeps_latest_and_tombstone_lifecycle(self):
        c = Cluster(brokers=(0,))
        c.create_topic("kv", partitions=1, replication_factor=1, min_insync=1,
                       segment_records=4)
        for k, v in [(b"a", b"1"), (b"b", b"1"), (b"a", b"2"), (b"c", b"1"),
                     (b"a", b"3"), (b"b", None), (b"d", b"1"), (b"e", b"1"),
                     (b"f", b"1")]:
            c.produce("kv", k, v, partition=0)
        c.replicate()
        removed = c.compact("kv")
        self.assertEqual(removed, 3)                 # a=1, a=2, b=1 superseded
        recs = c.fetch("kv", 0, max_records=100).records
        by_key = {r.key: r.value for r in recs}
        self.assertEqual(by_key[b"a"], b"3")
        self.assertIn(b"b", by_key)                  # tombstone visible once
        self.assertIsNone(by_key[b"b"])
        c.compact("kv")                              # second pass drops it
        by_key = {r.key: r.value for r in c.fetch("kv", 0, max_records=100).records}
        self.assertNotIn(b"b", by_key)

    def test_retention_drops_old_sealed_segments(self):
        c = Cluster(brokers=(0,))
        c.create_topic("t", partitions=1, replication_factor=1, min_insync=1,
                       segment_records=2)
        for i in range(6):
            c.produce("t", b"k", str(i).encode(), partition=0)
            c.advance(1000)
        c.replicate()
        removed = c.apply_retention("t", retention_ms=2500)
        self.assertGreater(removed, 0)
        vals = [r.value for r in c.fetch("t", 0, max_records=100).records]
        self.assertEqual(vals[-1], b"5")             # active segment kept

    def test_crc_corruption_detected(self):
        c = cluster()
        c.produce("events", b"k", b"v", partition=0)
        c.replicate()
        part = c.topics["events"][0]
        part.segments[0].records[0].value = b"tampered"
        with self.assertRaises(CorruptRecord):
            c.fetch("events", 0)

    def test_key_partitioning_stable_and_lag(self):
        c = cluster()
        p1 = c.partition_for("events", b"user-42")
        self.assertEqual(p1, c.partition_for("events", b"user-42"))
        for i in range(4):
            c.produce("events", b"user-42", b"v")
        c.replicate()
        gen, owned = c.join_group("g", "m", ["events"])
        self.assertEqual(c.lag("g", "events", p1), 4)
        c.commit_offset("g", "m", gen, "events", p1, 4)
        self.assertEqual(c.lag("g", "events", p1), 0)


if __name__ == "__main__":
    unittest.main()
