# Task 2 — Python OCR Worker & Docker Image

**Owner:** Member 1  
**Owned Files:** `worker/` (`main.py`, `ocr_engine.py`, `metrics.py`, `config.py`, `requirements.txt`, `Dockerfile`)  
**Prerequisite:** [Task 0 — Local Setup & Shared Contracts](./00-setup-and-contracts.md)

---

## Checklist

### 1. Worker Configuration (`worker/config.py`)
- [ ] Read `KAFKA_BOOTSTRAP_SERVERS`, `WORKER_ID` (default: container hostname), `CLUSTER_ID`, `IDLE_TIMEOUT_SECONDS` (default: `60`), and `METRICS_INTERVAL_S` (default: `5`) from environment variables.

### 2. OCR Engine & Hardware Guard (`worker/ocr_engine.py`)
- [ ] Implement `TesseractEngine(OcrEngine)` using `pytesseract` + `Pillow` (`Image.open(io.BytesIO(image_bytes))`).
- [ ] Add a startup AVX2 capability check (reading `/proc/cpuinfo` on Linux) and log/report `avx2: true/false` in metrics.

### 3. Metrics Heartbeat Thread (`worker/metrics.py`)
- [ ] Publish a worker heartbeat to `worker-metrics` every 5 s matching the Task 0 schema:
  `{ "type": "worker", "worker_id", "cluster_id", "cpu_percent", "ram_percent", "status": "idle" | "busy", "avx2", "ts" }`.
- [ ] Support clean shutdown when the main worker loop exits.

### 4. Synchronous 1-Task-at-a-Time Loop & Idle Exit (`worker/main.py`)
- [ ] Configure `confluent_kafka.Consumer` in group `ocr-workers` with:
  - `enable.auto.commit: False`
  - `max.poll.interval.ms: 300000` (5 min, so slow OCR does not trigger false rebalances)
  - `auto.offset.reset: "earliest"`
- [ ] Process **1 message per poll**:
  1. Set status to `"busy"`.
  2. Base64-decode `image_b64` and call `engine.extract(image_bytes)`.
  3. Publish `{ job_id, worker_id, status: "done", text }` to `ocr-results` (or `status: "failed", error` on exception).
  4. Flush producer and call `consumer.commit(msg)`.
  5. Reset `last_task_time` and set status back to `"idle"`.
- [ ] Track idle duration: if no message is received for `> IDLE_TIMEOUT_SECONDS` (60 s), stop the metrics thread, call `consumer.close()`, and exit cleanly (`sys.exit(0)`).

### 5. Containerization (`worker/Dockerfile`)
- [ ] Create a slim Linux `Dockerfile` (`python:3.11-slim`) installing `tesseract-ocr`, `tesseract-ocr-eng`, and `worker/requirements.txt`.
- [ ] Set `CMD ["python", "main.py"]`.

---

## Independent Verification (Definition of Done)
- [ ] `docker build -t ocr-worker ./worker` succeeds cleanly.
- [ ] Running `docker run --rm --cpus=1 --memory=2g -e KAFKA_BOOTSTRAP_SERVERS=host.docker.internal:9092 -e IDLE_TIMEOUT_SECONDS=15 ocr-worker`:
  - Publishes heartbeats to `worker-metrics`.
  - Extracts text from a test message pushed to `ocr-tasks` and publishes it to `ocr-results`.
  - Self-exits cleanly after 15 s idle and is automatically removed by `--rm`.
