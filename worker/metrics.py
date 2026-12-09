"""Background heartbeat & container-accurate system usage reporter for `worker-metrics`."""
from __future__ import annotations

import json
import logging
import threading
import time

import psutil
from confluent_kafka import Producer

import config

log = logging.getLogger("worker.metrics")


def _read_cgroup_cpu_usec() -> int | None:
    """Read total container CPU time (microseconds) from Linux cgroup v2."""
    try:
        with open("/sys/fs/cgroup/cpu.stat", "r", encoding="utf-8") as f:
            for line in f:
                if line.startswith("usage_usec "):
                    return int(line.split()[1])
    except OSError:
        pass
    return None


def _read_container_ram_percent() -> float:
    """Read container RAM % relative to cgroup memory.max (falls back to psutil)."""
    try:
        with open("/sys/fs/cgroup/memory.current", "r", encoding="utf-8") as f:
            current = int(f.read().strip())
        with open("/sys/fs/cgroup/memory.max", "r", encoding="utf-8") as f:
            limit_raw = f.read().strip()
        if limit_raw != "max":
            limit = int(limit_raw)
            if limit > 0:
                return round(min(100.0, (current / limit) * 100.0), 1)
    except (OSError, ValueError):
        pass
    return round(psutil.virtual_memory().percent, 1)


class MetricsReporter:
    def __init__(self, producer: Producer, avx2: bool) -> None:
        self._producer = producer
        self._avx2 = avx2
        self._status = "idle"
        self._lock = threading.Lock()
        self._stop_event = threading.Event()
        self._thread: threading.Thread | None = None
        self._last_cpu_usec: int | None = _read_cgroup_cpu_usec()
        self._last_wall: float = time.monotonic()

    def _sample_cpu_percent(self) -> float:
        now = time.monotonic()
        cur_usec = _read_cgroup_cpu_usec()
        if cur_usec is not None and self._last_cpu_usec is not None:
            dt = now - self._last_wall
            if dt >= 0.05:
                delta_usec = max(0, cur_usec - self._last_cpu_usec)
                pct = (delta_usec / (dt * 1_000_000.0)) * 100.0
                self._last_cpu_usec = cur_usec
                self._last_wall = now
                return round(min(100.0, pct), 1)
        return round(psutil.cpu_percent(interval=None), 1)

    def set_status(self, status: str, publish_now: bool = True) -> None:
        with self._lock:
            self._status = status
        if publish_now:
            self.publish_once()

    def start(self) -> None:
        psutil.cpu_percent(interval=None)
        self._last_cpu_usec = _read_cgroup_cpu_usec()
        self._last_wall = time.monotonic()
        self._thread = threading.Thread(target=self._loop, name="metrics-reporter", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop_event.set()
        if self._thread is not None:
            self._thread.join(timeout=2.0)

    def publish_once(self) -> None:
        with self._lock:
            current_status = self._status
            cpu_pct = self._sample_cpu_percent()
            ram_pct = _read_container_ram_percent()

        payload = {
            "type": "worker",
            "worker_id": config.WORKER_ID,
            "cluster_id": config.CLUSTER_ID,
            "cpu_percent": cpu_pct,
            "ram_percent": ram_pct,
            "status": current_status,
            "avx2": self._avx2,
            "ts": int(time.time()),
        }
        try:
            self._producer.produce(
                topic=config.METRICS_TOPIC,
                key=config.WORKER_ID.encode("utf-8"),
                value=json.dumps(payload).encode("utf-8"),
            )
            self._producer.poll(0)
        except Exception as exc:
            log.debug("Metrics publish skipped: %s", exc)

    def _loop(self) -> None:
        self.publish_once()
        while not self._stop_event.wait(timeout=config.METRICS_INTERVAL_S):
            self.publish_once()
