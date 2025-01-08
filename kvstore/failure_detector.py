"""
Heartbeat-based failure detector.

A background thread sends heartbeats to every node every `interval` seconds.
If a node's last heartbeat age exceeds `timeout`, it is marked dead and removed
from the consistent hash ring. Traffic is automatically rerouted to healthy
replicas on the next read/write.
"""

import threading
import time
import logging

logger = logging.getLogger(__name__)


class FailureDetector:
    def __init__(self, cluster, interval: float = 0.5, timeout: float = 2.0):
        """
        Parameters
        ----------
        cluster  : Cluster instance (holds nodes + ring)
        interval : How often to send heartbeats (seconds)
        timeout  : How long without a heartbeat before marking a node dead (seconds)
        """
        self._cluster  = cluster
        self._interval = interval
        self._timeout  = timeout
        self._thread   = threading.Thread(target=self._run, daemon=True)
        self._running  = False

    def start(self) -> None:
        self._running = True
        self._thread.start()
        logger.info("[failure-detector] started (interval=%.1fs, timeout=%.1fs)",
                    self._interval, self._timeout)

    def stop(self) -> None:
        self._running = False

    def _run(self) -> None:
        while self._running:
            self._check_all()
            time.sleep(self._interval)

    def _check_all(self) -> None:
        for node_id, node in list(self._cluster.nodes.items()):
            node.heartbeat()   # simulate sending a ping and receiving pong

            age = node.last_heartbeat_age()
            if node.alive and age > self._timeout:
                logger.warning("[failure-detector] node %s is unresponsive (age=%.2fs) — marking DEAD",
                               node_id, age)
                self._cluster.mark_node_dead(node_id)

            elif not node.alive and age <= self._timeout:
                logger.info("[failure-detector] node %s is back ALIVE", node_id)
                self._cluster.mark_node_alive(node_id)
