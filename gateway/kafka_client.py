"""Kafka producer, AdminClient topic management, and background consumers.

Lazily connects to the Kafka broker so the FastAPI gateway starts immediately
and never spams or stalls when Kafka is temporarily offline.
"""
from __future__ import annotations

import json
import logging
import socket
import threading
import time
from typing import Any

from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewPartitions, NewTopic

import config
from store import GatewayStore

log = logging.getLogger("gateway.kafka")


def _broker_reachable(bootstrap_servers: str, timeout: float = 0.5) -> bool:
    first = bootstrap_servers.split(",")[0].strip()
    if ":" in first:
        host, port_str = first.rsplit(":", 1)
        port = int(port_str)
    else:
        host, port = first, 9092
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


class KafkaGatewayClient:
    def __init__(self, store: GatewayStore) -> None:
        self._store = store
        self._stop_event = threading.Event()
        self._lock = threading.Lock()
        self._threads: list[threading.Thread] = []
        self._admin: AdminClient | None = None
        self._producer: Producer | None = None
        self._consumers_started = False
        self._offline_logged = False

    def _ensure_connected(self) -> bool:
        with self._lock:
            if self._producer is not None and self._admin is not None:
                return True
            if not _broker_reachable(config.KAFKA_BOOTSTRAP_SERVERS):
                if not self._offline_logged:
                    log.warning(
                        "Kafka broker %s is not reachable yet — gateway running without Kafka (will auto-connect when broker is up).",
                        config.KAFKA_BOOTSTRAP_SERVERS,
                    )
                    self._offline_logged = True
                return False

            self._offline_logged = False
            common = {
                "bootstrap.servers": config.KAFKA_BOOTSTRAP_SERVERS,
                "socket.timeout.ms": 2000,
                "reconnect.backoff.ms": 1000,
                "reconnect.backoff.max.ms": 10000,
            }
            self._admin = AdminClient(common)
            self._producer = Producer(
                {
                    **common,
                    "message.max.bytes": 5_242_880,
                    "message.timeout.ms": 2500,
                }
            )
            log.info("Connected to Kafka broker at %s", config.KAFKA_BOOTSTRAP_SERVERS)
            return True

    def start(self) -> None:
        t = threading.Thread(target=self._bootstrap_loop, name="kafka-bootstrap", daemon=True)
        t.start()
        self._threads.append(t)

    def _bootstrap_loop(self) -> None:
        while not self._stop_event.is_set():
            if self._ensure_connected():
                self.ensure_topics()
                if not self._consumers_started:
                    self._consumers_started = True
                    for name, target in [
                        ("results-consumer", self._consume_results_loop),
                        ("metrics-consumer", self._consume_metrics_loop),
                    ]:
                        ct = threading.Thread(target=target, name=name, daemon=True)
                        ct.start()
                        self._threads.append(ct)
                return
            self._stop_event.wait(timeout=5.0)

    def stop(self) -> None:
        self._stop_event.set()
        for t in self._threads:
            t.join(timeout=2.0)
        if self._producer is not None:
            try:
                self._producer.flush(timeout=2.0)
            except Exception:
                pass

    def ensure_topics(self) -> bool:
        if not self._ensure_connected() or self._admin is None:
            return False
        desired = [
            NewTopic(config.TASKS_TOPIC, num_partitions=1, replication_factor=1),
            NewTopic(config.RESULTS_TOPIC, num_partitions=1, replication_factor=1),
            NewTopic(config.METRICS_TOPIC, num_partitions=1, replication_factor=1),
            NewTopic(config.CONTROL_TOPIC, num_partitions=1, replication_factor=1),
        ]
        try:
            futures = self._admin.create_topics(desired, request_timeout=4.0)
            for topic, fut in futures.items():
                try:
                    fut.result(timeout=4.0)
                    log.info("Created Kafka topic: %s", topic)
                except Exception as exc:
                    if "TOPIC_ALREADY_EXISTS" in str(exc):
                        continue
                    log.debug("Topic %s create notice: %s", topic, exc)
            return True
        except Exception as exc:
            log.warning("Kafka topic setup notice: %s", exc)
            return False

    def ensure_task_partitions(self, target_partitions: int) -> None:
        if target_partitions <= 1 or not self._ensure_connected() or self._admin is None:
            return
        try:
            md = self._admin.list_topics(topic=config.TASKS_TOPIC, timeout=3.0)
            topic_md = md.topics.get(config.TASKS_TOPIC)
            if not topic_md or topic_md.error is not None:
                return
            current = len(topic_md.partitions)
            if target_partitions > current:
                futs = self._admin.create_partitions(
                    [NewPartitions(config.TASKS_TOPIC, target_partitions)],
                    request_timeout=4.0,
                )
                futs[config.TASKS_TOPIC].result(timeout=4.0)
                log.info(
                    "Scaled %s partitions: %d -> %d",
                    config.TASKS_TOPIC,
                    current,
                    target_partitions,
                )
        except Exception as exc:
            log.debug("Partition scale check skipped: %s", exc)

    def get_tasks_consumer_lag(self) -> int | None:
        """Estimate total lag for WORKER_CONSUMER_GROUP on TASKS_TOPIC."""
        if not self._ensure_connected():
            return None
        consumer: Consumer | None = None
        try:
            consumer = Consumer(
                {
                    "bootstrap.servers": config.KAFKA_BOOTSTRAP_SERVERS,
                    "group.id": config.WORKER_CONSUMER_GROUP,
                    "enable.auto.commit": False,
                }
            )
            md = consumer.list_topics(topic=config.TASKS_TOPIC, timeout=2.0)
            topic_md = md.topics.get(config.TASKS_TOPIC)
            if not topic_md or topic_md.error is not None:
                return None

            tps = [TopicPartition(config.TASKS_TOPIC, pid) for pid in topic_md.partitions]
            committed = consumer.committed(tps, timeout=2.0)
            total_lag = 0
            for tp in committed:
                low, high = consumer.get_watermark_offsets(tp, timeout=2.0)
                pos = tp.offset if tp.offset >= 0 else low
                total_lag += max(0, high - pos)
            return total_lag
        except Exception as exc:
            log.debug("Could not read consumer lag: %s", exc)
            return None
        finally:
            if consumer is not None:
                try:
                    consumer.close()
                except Exception:
                    pass

    def produce_task(self, job_id: str, image_b64: str, lang: str = "eng") -> bool:
        payload = json.dumps({"job_id": job_id, "image_b64": image_b64, "lang": lang})
        return self._produce_json(config.TASKS_TOPIC, payload, key=job_id)

    def produce_scale_command(self, host_id: str, cluster_id: str, desired_workers: int) -> bool:
        payload = json.dumps(
            {
                "host_id": host_id,
                "cluster_id": cluster_id,
                "desired_workers": desired_workers,
            }
        )
        return self._produce_json(config.CONTROL_TOPIC, payload, key=host_id)

    def _produce_json(self, topic: str, payload: str, key: str | None = None) -> bool:
        if not self._ensure_connected() or self._producer is None:
            return False

        delivered = {"ok": False}

        def _on_delivery(err: Any, _msg: Any) -> None:
            if err is not None:
                log.error("Kafka delivery failed for %s: %s", topic, err)
            else:
                delivered["ok"] = True

        try:
            self._producer.produce(
                topic=topic,
                key=key.encode("utf-8") if key else None,
                value=payload.encode("utf-8"),
                on_delivery=_on_delivery,
            )
            remaining = self._producer.flush(timeout=2.5)
            return remaining == 0 and delivered["ok"]
        except Exception as exc:
            log.error("Kafka produce error on %s: %s", topic, exc)
            return False

    def _consume_results_loop(self) -> None:
        consumer = Consumer(
            {
                "bootstrap.servers": config.KAFKA_BOOTSTRAP_SERVERS,
                "group.id": "gateway-results-reader",
                "auto.offset.reset": "earliest",
            }
        )
        consumer.subscribe([config.RESULTS_TOPIC])
        try:
            while not self._stop_event.is_set():
                msg = consumer.poll(timeout=1.0)
                if msg is None or msg.error():
                    continue
                try:
                    data = json.loads(msg.value().decode("utf-8"))
                    job_id = data.get("job_id")
                    if not job_id:
                        continue
                    self._store.update_job_result(
                        job_id=job_id,
                        status=data.get("status", "done"),
                        worker_id=data.get("worker_id"),
                        text=data.get("text"),
                        error=data.get("error"),
                    )
                    log.info("Updated job %s -> %s", job_id, data.get("status"))
                except Exception as exc:
                    log.warning("Failed to parse result message: %s", exc)
        finally:
            consumer.close()

    def _consume_metrics_loop(self) -> None:
        consumer = Consumer(
            {
                "bootstrap.servers": config.KAFKA_BOOTSTRAP_SERVERS,
                "group.id": f"gateway-metrics-{int(time.time())}",
                "auto.offset.reset": "latest",
            }
        )
        consumer.subscribe([config.METRICS_TOPIC])
        try:
            while not self._stop_event.is_set():
                msg = consumer.poll(timeout=1.0)
                if msg is None or msg.error():
                    continue
                try:
                    data = json.loads(msg.value().decode("utf-8"))
                    self._store.record_metric(data)
                except Exception as exc:
                    log.warning("Failed to parse metric message: %s", exc)
        finally:
            consumer.close()
