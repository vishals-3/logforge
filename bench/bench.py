import os
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from logforge import Cluster


def main(n=60_000):
    c = Cluster(brokers=(0, 1, 2))
    c.create_topic("events", partitions=6, replication_factor=3)
    t0 = time.perf_counter()
    for i in range(n):
        c.produce("events", f"user-{i % 5000}".encode(), b"x" * 100)
        if i % 1000 == 999:
            c.replicate()
    c.replicate()
    produce_s = time.perf_counter() - t0

    t0 = time.perf_counter()
    fetched = 0
    for p in range(6):
        off = 0
        while True:
            r = c.fetch("events", p, offset=off, max_records=1000)
            if not r.records:
                break
            fetched += len(r.records)
            off = r.records[-1].offset + 1
    fetch_s = time.perf_counter() - t0

    # compaction: 5000 keys x ~12 versions in sealed segments
    c2 = Cluster(brokers=(0,))
    c2.create_topic("kv", partitions=1, replication_factor=1, min_insync=1,
                    segment_records=2000)
    for i in range(n):
        c2.produce("kv", f"k{i % 5000}".encode(), b"y" * 50, partition=0)
    c2.replicate()
    t0 = time.perf_counter()
    removed = c2.compact("kv")
    compact_s = time.perf_counter() - t0

    print(f"produce+replicate {n} rec (6p, RF3): {n/produce_s:,.0f} rec/s")
    print(f"fetch committed   {fetched} rec:      {fetched/fetch_s:,.0f} rec/s")
    print(f"compact {n} rec -> removed {removed} in {compact_s*1000:.0f} ms "
          f"({removed/n:.1%} reclaimed)")


if __name__ == "__main__":
    main(int(sys.argv[1]) if len(sys.argv) > 1 else 60_000)
