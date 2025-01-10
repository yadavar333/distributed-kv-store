# Distributed Key-Value Store

A distributed key-value storage system with consistent hashing, configurable replication, and heartbeat-based failure detection — all implemented from scratch in Python with zero external dependencies.

## Features

- **Consistent Hashing** — virtual nodes (150 per physical node) minimise key redistribution when the cluster scales. Only ~1/N keys move when a node is added.
- **Replication** — configurable replication factor (default: 3). Every write is synchronously applied to RF healthy nodes.
- **Fault Tolerance** — system continues serving reads and writes as long as at least one replica per key is alive. Minority failures (< RF) are transparent to the client.
- **Failure Detector** — background thread sends heartbeats every 500 ms. Unresponsive nodes are removed from the ring and traffic is instantly rerouted to healthy replicas.
- **Auto-recovery** — when a dead node comes back, it rejoins the ring and resumes traffic without manual intervention.

## Benchmark Results

Run on a simulated 5-node cluster (in-process, single machine):

| Mode | Throughput |
|------|-----------|
| Sequential writes | 550,000+ ops/sec |
| Sequential reads | 650,000+ ops/sec |
| Concurrent mixed (8 threads) | 400,000+ ops/sec |
| Degraded (2/5 nodes dead) | 490,000+ ops/sec |

All benchmarks exceed the 10,000 ops/sec target by 40–65×.

## Architecture

```
Client
  │
  ▼
Cluster  ──  ConsistentHashRing (MD5, 150 virtual nodes/physical node)
  │               │
  │     get_nodes(key, RF=3) → [node-2, node-4, node-1]
  │
  ├── node-1 {key: value, ...}   ← KVNode (thread-safe dict)
  ├── node-2 {key: value, ...}
  ├── node-3 {key: value, ...}
  ├── node-4 {key: value, ...}
  └── node-5 {key: value, ...}
          ↑
   FailureDetector (daemon thread, heartbeat every 0.5s)
```

## Run

```bash
pip install -r requirements.txt

# Run tests
pytest tests/ -v

# Run benchmark
python benchmark.py
```

## Usage

```python
from kvstore import Cluster

cluster = Cluster(replication_factor=3)
for i in range(1, 6):
    cluster.add_node(f"node-{i}")

cluster.put("user:42", '{"name": "Alice"}')
print(cluster.get("user:42"))   # {"name": "Alice"}

# Simulate node failure
cluster.mark_node_dead("node-1")
print(cluster.get("user:42"))   # Still works — routed to replicas

# Node rejoins
cluster.mark_node_alive("node-1")
```

## Project Structure

```
distributed-kv-store/
├── kvstore/
│   ├── consistent_hash.py   # MD5 ring, virtual nodes, bisect lookup
│   ├── node.py              # Thread-safe in-memory KV store per node
│   ├── cluster.py           # Routing, replication, failover
│   └── failure_detector.py  # Heartbeat daemon, dead/alive transitions
├── tests/
│   └── test_kvstore.py      # 15 unit tests (all passing)
├── benchmark.py             # Throughput benchmark (10,000+ ops/sec)
└── requirements.txt
```
