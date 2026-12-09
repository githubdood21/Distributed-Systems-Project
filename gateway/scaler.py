"""Background partition sizer and consumer-lag scaler."""
from __future__ import annotations

import logging
import threading

import config
from kafka_client import KafkaGatewayClient
from store import GatewayStore

log = logging.getLogger("gateway.scaler")


class ScaleCoordinator:
    def __init__(self, store: GatewayStore, kafka: KafkaGatewayClient) -> None:
        self._store = store
        self._kafka = kafka
        self._stop_event = threading.Event()
        self._thread: threading.Thread | None = None

    def start(self) -> None:
        self._thread = threading.Thread(target=self._loop, name="scale-coordinator", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop_event.set()
        if self._thread is not None:
            self._thread.join(timeout=3.0)

    def _loop(self) -> None:
        while not self._stop_event.wait(timeout=config.SCALER_INTERVAL_S):
            try:
                self._tick()
            except Exception as exc:
                log.debug("Scaler tick error: %s", exc)

    def _tick(self) -> None:
        hosts = self._store.get_online_hosts()
        if not hosts:
            return

        total_max_slots = sum(max(0, h["max_slots"]) for h in hosts)
        if total_max_slots > 1:
            self._kafka.ensure_task_partitions(total_max_slots)

        lag = self._kafka.get_tasks_consumer_lag()
        pending = lag if lag is not None else self._store.count_pending_jobs()
        if pending <= 0:
            return

        total_active = sum(max(0, h["active_workers"]) for h in hosts)
        deficit = pending - total_active
        if deficit <= 0:
            return

        # Distribute needed workers across hosts with free capacity
        for host in sorted(hosts, key=lambda h: h["active_workers"]):
            if deficit <= 0:
                break
            free_slots = max(0, host["max_slots"] - host["active_workers"])
            if free_slots <= 0:
                continue
            add_count = min(deficit, free_slots)
            desired = host["active_workers"] + add_count
            self._kafka.produce_scale_command(
                host_id=host["host_id"],
                cluster_id=host["cluster_id"],
                desired_workers=desired,
            )
            log.info(
                "Requested scale-up on %s (%s): desired_workers=%d (pending=%d)",
                host["host_id"],
                host["cluster_id"],
                desired,
                pending,
            )
            deficit -= add_count
