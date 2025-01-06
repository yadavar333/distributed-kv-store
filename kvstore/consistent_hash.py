"""
Consistent hashing ring.

Each physical node is mapped to `virtual_nodes` positions on a 2^32 ring.
This minimises data movement when nodes are added or removed: only the keys
between the predecessor and the new node need to be remapped.
"""

import hashlib
import bisect


class ConsistentHashRing:
    def __init__(self, virtual_nodes: int = 150):
        self._virtual_nodes = virtual_nodes
        self._ring: dict[int, str] = {}   # position → node_id
        self._sorted_keys: list[int] = []

    # ── Internal helpers ───────────────────────────────────────────────────────

    @staticmethod
    def _hash(key: str) -> int:
        return int(hashlib.md5(key.encode()).hexdigest(), 16) % (2 ** 32)

    def _virtual_key(self, node_id: str, replica: int) -> str:
        return f"{node_id}#vn{replica}"

    # ── Node management ────────────────────────────────────────────────────────

    def add_node(self, node_id: str) -> None:
        for i in range(self._virtual_nodes):
            pos = self._hash(self._virtual_key(node_id, i))
            self._ring[pos] = node_id
            bisect.insort(self._sorted_keys, pos)

    def remove_node(self, node_id: str) -> None:
        for i in range(self._virtual_nodes):
            pos = self._hash(self._virtual_key(node_id, i))
            if pos in self._ring:
                del self._ring[pos]
                idx = bisect.bisect_left(self._sorted_keys, pos)
                if idx < len(self._sorted_keys) and self._sorted_keys[idx] == pos:
                    self._sorted_keys.pop(idx)

    # ── Key → node lookup ──────────────────────────────────────────────────────

    def get_node(self, key: str) -> str | None:
        if not self._ring:
            return None
        pos = self._hash(key)
        idx = bisect.bisect(self._sorted_keys, pos) % len(self._sorted_keys)
        return self._ring[self._sorted_keys[idx]]

    def get_nodes(self, key: str, n: int) -> list[str]:
        """Return up to n distinct physical nodes responsible for `key`."""
        if not self._ring:
            return []
        pos   = self._hash(key)
        start = bisect.bisect(self._sorted_keys, pos) % len(self._sorted_keys)
        seen: set[str] = set()
        result: list[str] = []
        for offset in range(len(self._sorted_keys)):
            idx  = (start + offset) % len(self._sorted_keys)
            node = self._ring[self._sorted_keys[idx]]
            if node not in seen:
                seen.add(node)
                result.append(node)
            if len(result) == n:
                break
        return result

    @property
    def nodes(self) -> set[str]:
        return set(self._ring.values())

    def __len__(self) -> int:
        return len(self.nodes)
