"""
A single key-value store node.

Each node holds an in-memory dict and tracks a `alive` flag.
The failure detector flips `alive` when heartbeats stop arriving.
"""

import threading
import time


class KVNode:
    def __init__(self, node_id: str):
        self.node_id  = node_id
        self.alive    = True
        self._store:  dict[str, str]  = {}
        self._lock    = threading.RLock()
        self._last_heartbeat = time.monotonic()

    # ── Storage operations ─────────────────────────────────────────────────────

    def put(self, key: str, value: str) -> None:
        with self._lock:
            self._store[key] = value

    def get(self, key: str) -> str | None:
        with self._lock:
            return self._store.get(key)

    def delete(self, key: str) -> bool:
        with self._lock:
            return self._store.pop(key, None) is not None

    def keys(self) -> list[str]:
        with self._lock:
            return list(self._store.keys())

    # ── Heartbeat ──────────────────────────────────────────────────────────────

    def heartbeat(self) -> None:
        self._last_heartbeat = time.monotonic()

    def last_heartbeat_age(self) -> float:
        return time.monotonic() - self._last_heartbeat

    # ── Replication helpers ────────────────────────────────────────────────────

    def replicate_from(self, other: "KVNode") -> None:
        """Copy all entries from `other` into this node (used on re-join)."""
        with other._lock, self._lock:
            self._store.update(other._store)

    def __repr__(self) -> str:
        status = "ALIVE" if self.alive else "DEAD"
        return f"KVNode({self.node_id}, {status}, keys={len(self._store)})"
