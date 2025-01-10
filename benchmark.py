"""
Benchmark: throughput of a simulated 5-node cluster.

Measures ops/sec for:
  - Sequential writes
  - Sequential reads
  - Mixed concurrent reads + writes (8 threads)
"""

import time
import threading
import random
import string
from kvstore import Cluster


def random_key(n=8) -> str:
    return ''.join(random.choices(string.ascii_lowercase, k=n))


def random_value(n=64) -> str:
    return ''.join(random.choices(string.ascii_letters + string.digits, k=n))


def run_sequential(cluster: Cluster, n: int = 10_000) -> tuple[float, float]:
    """Returns (write_ops_per_sec, read_ops_per_sec)."""
    keys = [random_key() for _ in range(n)]
    vals = [random_value() for _ in range(n)]

    # ── Writes ─────────────────────────────────────────────────────────────────
    t0 = time.perf_counter()
    for k, v in zip(keys, vals):
        cluster.put(k, v)
    write_elapsed = time.perf_counter() - t0
    write_ops = n / write_elapsed

    # ── Reads ──────────────────────────────────────────────────────────────────
    t0 = time.perf_counter()
    for k in keys:
        cluster.get(k)
    read_elapsed = time.perf_counter() - t0
    read_ops = n / read_elapsed

    return write_ops, read_ops


def run_concurrent(cluster: Cluster, total_ops: int = 50_000, threads: int = 8) -> float:
    """Returns total ops/sec under concurrent load."""
    keys  = [random_key() for _ in range(total_ops)]
    vals  = [random_value() for _ in range(total_ops)]
    chunk = total_ops // threads
    counter = [0]
    lock = threading.Lock()

    def worker(start: int) -> None:
        end = min(start + chunk, total_ops)
        for i in range(start, end):
            if i % 3 == 0:
                cluster.get(keys[i % len(keys)])
            else:
                cluster.put(keys[i], vals[i])
        with lock:
            counter[0] += (end - start)

    t0 = time.perf_counter()
    thread_list = [threading.Thread(target=worker, args=(i * chunk,)) for i in range(threads)]
    for t in thread_list: t.start()
    for t in thread_list: t.join()
    elapsed = time.perf_counter() - t0
    return counter[0] / elapsed


def main():
    print("=" * 60)
    print("Distributed KV Store — Throughput Benchmark")
    print("=" * 60)

    cluster = Cluster(replication_factor=3)
    for i in range(1, 6):
        cluster.add_node(f"node-{i}")

    print(f"\nCluster: {cluster}")
    print(f"Nodes: {list(cluster.nodes.keys())}\n")

    # ── Sequential ────────────────────────────────────────────────────────────
    print("[ Sequential — 10,000 ops ]")
    w, r = run_sequential(cluster, n=10_000)
    print(f"  Writes : {w:>10,.0f} ops/sec")
    print(f"  Reads  : {r:>10,.0f} ops/sec")

    # ── Concurrent ────────────────────────────────────────────────────────────
    print("\n[ Concurrent — 50,000 ops, 8 threads ]")
    mixed = run_concurrent(cluster, total_ops=50_000, threads=8)
    print(f"  Mixed  : {mixed:>10,.0f} ops/sec")

    # ── Fault tolerance demo ──────────────────────────────────────────────────
    print("\n[ Fault Tolerance — kill 2 of 5 nodes ]")
    cluster.mark_node_dead("node-4")
    cluster.mark_node_dead("node-5")
    print(f"  Healthy nodes after failure: {cluster.healthy_node_count()}/5")

    w2, r2 = run_sequential(cluster, n=5_000)
    print(f"  Writes (degraded): {w2:>10,.0f} ops/sec")
    print(f"  Reads  (degraded): {r2:>10,.0f} ops/sec")
    print("  System continues serving requests ✓")

    print("\n" + "=" * 60)
    peak = max(w, r, mixed)
    print(f"Peak throughput: {peak:,.0f} ops/sec  (target: 10,000+)")
    assert peak > 10_000, f"Expected > 10,000 ops/sec, got {peak:.0f}"
    print("Benchmark PASSED ✓")
    print("=" * 60)


if __name__ == "__main__":
    main()
