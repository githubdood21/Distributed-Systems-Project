"""OCR worker entry point: synchronous 1-task-at-a-time Kafka consumer loop."""
from __future__ import annotations

import base64
import json
import logging
import signal
import sys
import time

from confluent_kafka import Consumer, Producer

import config
from metrics import MetricsReporter
from ocr_engine import TesseractEngine, has_avx2

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s [%(name)s] %(message)s")
log = logging.getLogger("worker")

_shutdown = False


def _handle_signal(signum: int, _frame: object) -> None:
    global _shutdown
    log.info("Received signal %s — shutting down cleanly...", signum)
    _shutdown = True


def _publish_result(
    producer: Producer,
    job_id: str,
    status: str,
    text: str | None = None,
    error: str | None = None,
) -> None:
    payload = {
        "job_id": job_id,
        "worker_id": config.WORKER_ID,
        "status": status,
        "text": text,
        "error": error,
    }
    producer.produce(
        topic=config.RESULTS_TOPIC,
        key=job_id.encode("utf-8"),
        value=json.dumps(payload).encode("utf-8"),
    )
    producer.flush(timeout=5.0)


def main() -> None:
    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    avx2 = has_avx2()
    engine = TesseractEngine(default_lang=config.DEFAULT_LANG)

    log.info(
        "Starting OCR worker=%s cluster=%s avx2=%s broker=%s idle_timeout=%ss",
        config.WORKER_ID,
        config.CLUSTER_ID,
        avx2,
        config.BOOTSTRAP_SERVERS,
        config.IDLE_TIMEOUT_SECONDS,
    )
    if not avx2:
        log.warning("AVX2 CPU flag not detected — OCR performance may be degraded.")

    producer = Producer(
        {
            "bootstrap.servers": config.BOOTSTRAP_SERVERS,
            "message.max.bytes": 5_242_880,
        }
    )
    consumer = Consumer(
        {
            "bootstrap.servers": config.BOOTSTRAP_SERVERS,
            "group.id": config.CONSUMER_GROUP,
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
            "max.poll.interval.ms": 300_000,
        }
    )
    consumer.subscribe([config.TASKS_TOPIC])

    metrics = MetricsReporter(producer=producer, avx2=avx2)
    metrics.start()

    last_activity = time.monotonic()

    try:
        while not _shutdown:
            msg = consumer.poll(timeout=1.0)
            if msg is None:
                if (
                    config.IDLE_TIMEOUT_SECONDS > 0
                    and (time.monotonic() - last_activity) >= config.IDLE_TIMEOUT_SECONDS
                ):
                    log.info(
                        "Idle for %.0fs (>= %.0fs) — exiting cleanly.",
                        time.monotonic() - last_activity,
                        config.IDLE_TIMEOUT_SECONDS,
                    )
                    break
                continue

            if msg.error():
                log.warning("Consumer error: %s", msg.error())
                continue

            metrics.set_status("busy")
            job_id = "unknown"
            try:
                task = json.loads(msg.value().decode("utf-8"))
                job_id = str(task.get("job_id", "unknown"))
                image_b64 = task["image_b64"]
                lang = task.get("lang") or config.DEFAULT_LANG

                log.info("Processing job=%s (lang=%s)", job_id, lang)
                t0 = time.monotonic()
                image_bytes = base64.b64decode(image_b64)
                extracted = engine.extract(image_bytes, lang=lang)
                elapsed = time.monotonic() - t0

                _publish_result(producer, job_id=job_id, status="done", text=extracted)
                metrics.publish_once()
                log.info("Completed job=%s in %.2fs (%d chars)", job_id, elapsed, len(extracted))
            except Exception as exc:
                log.exception("Failed job=%s: %s", job_id, exc)
                if job_id != "unknown":
                    _publish_result(producer, job_id=job_id, status="failed", error=str(exc))
            finally:
                consumer.commit(message=msg, asynchronous=False)
                last_activity = time.monotonic()
                metrics.set_status("idle", publish_now=False)
    finally:
        metrics.stop()
        try:
            producer.flush(timeout=3.0)
        except Exception:
            pass
        consumer.close()
        log.info("Worker %s stopped.", config.WORKER_ID)


if __name__ == "__main__":
    main()
    sys.exit(0)
