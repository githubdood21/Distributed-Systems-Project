# Task 1 — Kafka Broker Config & FastAPI Gateway

**Owner:** Member 1  
**Owned Files:** `docker-compose.yml`, `gateway/` (`main.py`, `kafka_client.py`, `scaler.py`, `store.py`, `config.py`, `requirements.txt`, `.env.example`)  
**Prerequisite:** [Task 0 — Local Setup & Shared Contracts](./00-setup-and-contracts.md)

---

## Checklist

### 1. Kafka Broker Configuration (`docker-compose.yml`)
- [x] Switch to official `apache/kafka:3.9.0` (KRaft mode) with `KAFKA_MESSAGE_MAX_BYTES=5242880` (5 MB) and dual listeners (`localhost:9092` for host, `host.docker.internal:29092` for Docker containers).
- [ ] Configure `KAFKA_ADVERTISED_LISTENERS` with the host's Tailscale IP (`100.x.y.z:9092`) when running multi-machine demos.

### 2. Gateway Configuration & Dependencies (`gateway/`)
- [x] Fill `gateway/requirements.txt` (`fastapi`, `uvicorn`, `python-multipart`, `confluent-kafka`, `python-dotenv`).
- [x] Fill `gateway/.env.example` with `KAFKA_BOOTSTRAP_SERVERS=localhost:9092` and optional `API_KEY`.
- [x] Implement `gateway/config.py` loading `.env` settings and topic names (`ocr-tasks`, `ocr-results`, `worker-metrics`, `worker-control`).

### 3. Job & Cluster Registry Store (`gateway/store.py`)
- [x] Implement SQLite store for jobs (`job_id`, `filename`, `status`, `worker_id`, `text`, `error`, `created_at`).
- [x] Maintain live in-memory registries for discovered hosts (`host_id`, `cluster_id`, `max_slots`, `active_workers`, `last_seen`) and workers (`worker_id`, `cluster_id`, `status`, `cpu_percent`, `ram_percent`, `avx2`, `last_seen`), expiring entries after 15 s without a heartbeat.

### 4. Kafka Client & Admin (`gateway/kafka_client.py`)
- [x] On startup (lazily in background), ensure the 4 topics exist via `confluent_kafka.admin.AdminClient`.
- [x] Implement `produce_task(job_id, image_b64, lang)` (using `key=job_id` for round-robin partition spread on `ocr-tasks`).
- [x] Implement `produce_scale_command(host_id, cluster_id, desired_workers)` on `worker-control`.
- [x] Implement background consumers for `ocr-results` (updates job status/text) and `worker-metrics` (updates host/worker registry).

### 5. Partition Sizing & Lag-Based Scaler (`gateway/scaler.py`)
- [x] Whenever total advertised `sum(max_slots)` exceeds current `ocr-tasks` partition count, call `AdminClient.create_partitions()` to match `sum(max_slots)`.
- [x] Periodically (every 2.5 s) compute consumer group lag for `ocr-workers` on `ocr-tasks`.
- [x] If `lag > total_active_workers`, distribute `desired_workers` across online hosts (capped at each host's `max_slots`) and publish commands to `worker-control`.

### 6. REST Endpoints (`gateway/main.py`)
- [x] Implement `POST /api/images`, `GET /api/jobs`, `GET /api/jobs/{job_id}`, `GET /api/workers`, and `GET /api/health` matching the Task 0 contract.
- [x] Enable CORS for local Vite dev (`http://localhost:5173`).

---

## Independent Verification (Definition of Done)
- [x] `uvicorn main:app --reload` starts cleanly and auto-creates the 4 Kafka topics.
- [x] Uploading an image returns `202` with a `job_id` and publishes a valid JSON message to `ocr-tasks`.
- [x] Worker heartbeats and results appear in `GET /api/workers` and update `GET /api/jobs/{job_id}` to `status: "done"`.
- [ ] Verify Host Agent capacity heartbeat triggers automatic `ocr-tasks` partition scaling to `max_slots` (with Task 3).
