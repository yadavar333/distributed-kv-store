"""
Cluster: coordinates nodes, the consistent hash ring, replication, and failover.

Reads and writes are routed to `replication_factor` nodes. Writes go to all
replicas; reads return the first successful response from a healthy replica.
If the primary replica is dead, the request is transparently rerouted.
"""

import logging
from .node import KVNode
from .consistent_hash import ConsistentHashRing
from .failure_detector import FailureDetector

logger = logging.getLogger(__name__)


class Cluster:
    def __init__(self, replication_factor: int = 3, virtual_nodes: int = 150):
        self._rf    = replication_factor
        self.nodes: dict[str, KVNode] = {}
        self._ring  = ConsistentHashRing(virtual_nodes=virtual_nodes)
        self._fd    = FailureDetector(self)

    # ── Cluster management ─────────────────────────────────────────────────────

    def add_node(self, node_id: str) -> KVNode:
        node = KVNode(node_id)
        self.nodes[node_id] = node
        self._ring.add_node(node_id)
        logger.info("[cluster] added node %s  (total=%d)", node_id, len(self.nodes))
        return node

    def remove_node(self, node_id: str) -> None:
        if node_id in self.nodes:
            del self.nodes[node_id]
            self._ring.remove_node(node_id)
            logger.info("[cluster] removed node %s", node_id)

    def mark_node_dead(self, node_id: str) -> None:
        if node_id in self.nodes:
            self.nodes[node_id].alive = False
            self._ring.remove_node(node_id)

    def mark_node_alive(self, node_id: str) -> None:
        if node_id in self.nodes:
            self.nodes[node_id].alive = True
            self._ring.add_node(node_id)

    def start_failure_detector(self) -> None:
        self._fd.start()

    def stop_failure_detector(self) -> None:
        self._fd.stop()

    # ── Internal routing ───────────────────────────────────────────────────────

    def _get_replicas(self, key: str) -> list[KVNode]:
        """Return up to RF healthy nodes for this key."""
        node_ids = self._ring.get_nodes(key, self._rf)
        return [self.nodes[nid] for nid in node_ids
                if nid in self.nodes and self.nodes[nid].alive]

    # ── Public API ─────────────────────────────────────────────────────────────

    def put(self, key: str, value: str) -> bool:
        """Write to all healthy replicas. Returns True if at least one succeeded."""
        replicas = self._get_replicas(key)
        if not replicas:
            logger.error("[cluster] put(%s) failed: no healthy replicas", key)
            return False
        for node in replicas:
            node.put(key, value)
        return True

    def get(self, key: str) -> str | None:
        """Read from the first healthy replica that has the key."""
        for node in self._get_replicas(key):
            value = node.get(key)
            if value is not None:
                return value
        return None

    def delete(self, key: str) -> bool:
        """Delete from all healthy replicas."""
        replicas = self._get_replicas(key)
        if not replicas:
            return False
        return any(node.delete(key) for node in replicas)

    # ── Diagnostics ────────────────────────────────────────────────────────────

    def status(self) -> dict:
        return {
            nid: {"alive": node.alive, "keys": len(node.keys())}
            for nid, node in self.nodes.items()
        }

    def healthy_node_count(self) -> int:
        return sum(1 for n in self.nodes.values() if n.alive)

    def __repr__(self) -> str:
        return (f"Cluster(nodes={len(self.nodes)}, "
                f"healthy={self.healthy_node_count()}, rf={self._rf})")
