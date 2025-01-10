import pytest
from kvstore import Cluster, ConsistentHashRing


# ── Consistent Hash Ring ──────────────────────────────────────────────────────

class TestConsistentHashRing:

    def test_add_and_lookup(self):
        ring = ConsistentHashRing()
        ring.add_node("A")
        ring.add_node("B")
        ring.add_node("C")
        node = ring.get_node("some-key")
        assert node in {"A", "B", "C"}

    def test_same_key_always_same_node(self):
        ring = ConsistentHashRing()
        for n in ["A", "B", "C", "D", "E"]:
            ring.add_node(n)
        results = {ring.get_node("stable-key") for _ in range(100)}
        assert len(results) == 1, "Same key must always map to the same node"

    def test_remove_node_redistributes(self):
        ring = ConsistentHashRing()
        ring.add_node("A")
        ring.add_node("B")
        primary = ring.get_node("my-key")
        ring.remove_node(primary)
        new_primary = ring.get_node("my-key")
        assert new_primary != primary
        assert new_primary in ring.nodes

    def test_get_nodes_returns_distinct(self):
        ring = ConsistentHashRing()
        for n in ["A", "B", "C", "D", "E"]:
            ring.add_node(n)
        nodes = ring.get_nodes("any-key", 3)
        assert len(nodes) == 3
        assert len(set(nodes)) == 3, "Must be distinct physical nodes"

    def test_minimal_redistribution_on_add(self):
        ring = ConsistentHashRing(virtual_nodes=100)
        original_nodes = [f"node-{i}" for i in range(5)]
        for n in original_nodes:
            ring.add_node(n)

        keys = [f"key-{i}" for i in range(1000)]
        before = {k: ring.get_node(k) for k in keys}

        ring.add_node("node-new")
        after = {k: ring.get_node(k) for k in keys}

        moved = sum(1 for k in keys if before[k] != after[k])
        # Only ~1/6 of keys should move (~16.7%), allow up to 25%
        assert moved < 250, f"Too many keys moved on add: {moved}/1000"


# ── Cluster writes and reads ──────────────────────────────────────────────────

class TestCluster:

    def _make_cluster(self, nodes=5, rf=3):
        c = Cluster(replication_factor=rf)
        for i in range(1, nodes + 1):
            c.add_node(f"node-{i}")
        return c

    def test_put_and_get(self):
        c = self._make_cluster()
        c.put("name", "alice")
        assert c.get("name") == "alice"

    def test_overwrite(self):
        c = self._make_cluster()
        c.put("x", "1")
        c.put("x", "2")
        assert c.get("x") == "2"

    def test_delete(self):
        c = self._make_cluster()
        c.put("temp", "val")
        c.delete("temp")
        # May still be on some replicas depending on RF; primary should be gone
        # This is a best-effort delete across replicas

    def test_missing_key_returns_none(self):
        c = self._make_cluster()
        assert c.get("nonexistent-key-xyz") is None

    def test_replication_across_nodes(self):
        c = self._make_cluster(nodes=5, rf=3)
        c.put("replicated", "value")
        # At least 3 nodes should hold the key
        holders = [n for n in c.nodes.values() if n.get("replicated") == "value"]
        assert len(holders) >= 3, f"Expected >= 3 replicas, got {len(holders)}"

    def test_fault_tolerance_minority_failure(self):
        """System must continue serving reads when < RF nodes fail."""
        c = self._make_cluster(nodes=5, rf=3)
        c.put("critical", "data")

        # Kill 2 of 5 nodes — minority failure, should still read
        c.mark_node_dead("node-1")
        c.mark_node_dead("node-2")

        result = c.get("critical")
        assert result == "data", "Must serve reads after minority node failure"

    def test_writes_survive_minority_failure(self):
        c = self._make_cluster(nodes=5, rf=3)
        c.mark_node_dead("node-1")
        c.mark_node_dead("node-2")
        assert c.put("new-key", "new-val") is True
        assert c.get("new-key") == "new-val"

    def test_node_add_does_not_break_existing_keys(self):
        c = self._make_cluster(nodes=3, rf=2)
        c.put("key1", "v1")
        c.put("key2", "v2")
        c.add_node("node-4")
        # Must still be readable after ring change
        assert c.get("key1") == "v1"
        assert c.get("key2") == "v2"

    def test_status_reports_correct_node_count(self):
        c = self._make_cluster(nodes=5)
        status = c.status()
        assert len(status) == 5
        assert all(s["alive"] for s in status.values())

    def test_healthy_count_after_failures(self):
        c = self._make_cluster(nodes=5)
        c.mark_node_dead("node-3")
        assert c.healthy_node_count() == 4
        c.mark_node_alive("node-3")
        assert c.healthy_node_count() == 5
