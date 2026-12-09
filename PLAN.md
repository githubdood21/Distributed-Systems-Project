# Distributed OCR System — Project Plan

## 1. Overview

A distributed image processing (OCR) pipeline where:
- A minimal **React** web frontend uploads images and displays extracted text results.
- A lightweight **Python FastAPI gateway** bridges HTTP requests from the browser to **Apache Kafka**, tracks discovered workers, and stores job results.
- **Apache Kafka** acts as both the **message backbone and load balancer** — distributing tasks across workers via consumer groups and partitions.
- One or more **Python worker nodes** run on separate machines/containers, each hosting an OCR model. Each node processes **1 OCR task at a time** (synchronous pull → OCR → publish → commit) for simplicity and predictable resource usage.

### Course Goals Demonstrated
| Concept | Where it shows up |
|---------|-------------------|
| Message queuing / pub-sub | Kafka topics (`ocr-tasks`, `ocr-results`, `worker-metrics`, `worker-control`) |
| Load distribution | Kafka consumer groups + partitions sized to total host capacity |
| Dynamic node discovery & autoscaling | Host Agents advertise capacity; FastAPI scales `0 → N` worker containers on demand (`> 60 s` idle self-delete) |
| Decoupling | Frontend ↔ Gateway ↔ Workers are fully async; no direct node-to-node HTTP for work |
| Fault tolerance | If a worker dies, its heartbeat times out and Kafka rebalances its partition to another consumer |
| Metrics / observability | Workers & Host Agents publish CPU/RAM/AVX2/capacity metrics every 5 s to `worker-metrics` |

---

## 2. Architecture

```mermaid
flowchart LR
    UI[React UI] -->|Upload / Poll| GW["FastAPI Gateway<br/>HTTP ↔ Kafka + Scaler"]
    GW -->|ocr-tasks| K[("Apache Kafka<br/>tasks · results<br/>metrics · control")]
    K -->|ocr-results & metrics| GW
    GW -.->|worker-control| HA["Host Agent<br/>Docker SDK (max 8 slots)"]
    HA -.->|"spawn --rm (0..N)"| W["Worker Containers<br/>1 AVX2 P-core · 2 GB<br/>1 task · >60s idle exit"]
    K -->|1 partition / task| W
    W -->|results & heartbeats| K
```

### Key Architectural Decisions
1. **No central "general manager" backend:** FastAPI is strictly a thin HTTP ↔ Kafka bridge and result/status cache. It never decides which worker gets which task — **Kafka handles all load balancing** via consumer group `ocr-workers`.
2. **Pull, not push:** Workers make **outbound** connections to Kafka only. No inbound ports on worker machines, and no static list of worker IPs in `.env`.
3. **1 OCR task at a time per node:** Each worker runs a single-threaded synchronous loop (`poll() → OCR → produce result → commit()`), matching its 1-core hardware limit.

---

## 3. Components in Detail

### 3.1 Frontend (React + Vite)
**Scope:** Deliberately minimal single-page app.
- Upload form (drag-drop or file picker, supports PNG/JPG/TIFF).
- Job list with status badges: `queued → processing → done / failed`, plus extracted text.
- Simple **Workers panel** showing discovered active nodes, CPU/RAM usage, and idle/busy status.
- Polls `GET /api/jobs` and `GET /api/workers` every 2–3 s.

### 3.2 Python FastAPI Gateway (HTTP bridge + Scale Coordinator)
**Role:** Exists because web browsers cannot speak Kafka's binary TCP protocol, and to coordinate on-demand container scaling without races across hosts. It does **not** assign individual tasks to specific workers — Kafka still handles all task distribution. It:
1. Accepts image uploads (`POST /api/images`) and produces a task message to `ocr-tasks` (keyed by `job_id` for round-robin partition spread).
2. Consumes `ocr-results` and updates the job record in SQLite / memory.
3. Consumes `worker-metrics` to maintain a **live worker & host capacity registry**.
4. Uses `confluent_kafka.admin.AdminClient` to ensure `ocr-tasks` has partitions matching total advertised host capacity (e.g. `8` partitions for an 8-slot host).
5. Monitors queued `ocr-tasks` lag vs. active workers and sends scale-up requests (`desired_workers`) to the **Host Agent** (via `worker-control` topic or local HTTP) when work is queued.
6. Exposes `GET /api/jobs/{id}`, `GET /api/jobs`, and `GET /api/workers` for the frontend.

**Tech:** Python 3.10+, FastAPI, Uvicorn, `confluent-kafka`, SQLite (or in-memory dict for v1).

### 3.3 Apache Kafka (Message Backbone & Load Balancer)
**Role:** Distributes tasks across workers and carries results/heartbeats/scale signals.

| Topic | Producer | Consumer | Partitions | Message shape |
|-------|----------|----------|------------|---------------|
| `ocr-tasks` | FastAPI Gateway | Python workers (group `ocr-workers`) | Scaled to `sum(max_slots)` | `{ job_id, image_b64, lang }` |
| `ocr-results` | Python workers | FastAPI Gateway | 1 | `{ job_id, worker_id, status, text?, error? }` |
| `worker-metrics` | Workers & Host Agents | FastAPI Gateway | 1 | Worker `{ worker_id, cluster_id, cpu_percent, ram_percent, status, avx2, ts }` / Host `{ host_id, cluster_id, max_slots, active_workers, ts }` |
| `worker-control` | FastAPI Gateway | Host Agents | 1 | `{ host_id, cluster_id, desired_workers }` |

**Setup:** Single-broker **Docker Compose** in KRaft mode (`bitnami/kafka:3.7`, no ZooKeeper).

### 3.4 Node Discovery, On-Demand Scaling & `.env` Configuration
Because workers **connect out** to Kafka rather than listening for HTTP calls, **you do not need worker IP addresses or per-worker API keys in `.env`**.

- **Host Agent (`host_agent.py` with Docker SDK):**
  - Runs on each Docker host (or the single host machine) and advertises its configured capacity in `.env`, e.g. on a 16-core / 32 GB server: `MAX_WORKERS=8` and `P_CORE_LIST=0,1,2,3,4,5,6,7` (leaving headroom for OS/Kafka and excluding Intel E-cores).
  - Starts with **0 worker containers running** by default.
  - Listens for FastAPI's `desired_workers` signal (via `worker-control` or local HTTP) and spawns containers on demand using `--cpus=1`, `--memory=2g`, `--cpuset-cpus=<free P-core>`, and `--rm`.
- **Auto-deletion on idle (`> 60 s`):**
  - Each worker tracks `last_task_time`. If `consumer.poll()` returns no work for **more than 1 minute**, the worker calls `consumer.close()` (triggering a clean Kafka rebalance) and exits (`sys.exit(0)`). Docker's `--rm` flag automatically deletes the container and frees its P-core slot.
- **Partition sizing:**
  - The FastAPI gateway ensures `ocr-tasks` has `sum(max_slots)` partitions (e.g. `8` partitions for an 8-slot host) via `AdminClient.create_partitions()`, so containers spinning up from `0 → N` immediately receive partitions.
- **Cluster organization (`machine1 → cluster-1`, `machine2 → cluster-2`):**
  - Each host machine belongs to a named cluster configured in `.env` (`CLUSTER_ID=cluster-1` on `machine1`, `CLUSTER_ID=cluster-2` on `machine2`).
  - Both the Host Agent and its spawned worker containers tag their heartbeats with `cluster_id` so FastAPI and the UI can group active nodes and capacity by cluster.
- **Minimal `.env` setup:**
  - **Gateway `.env`:** `KAFKA_BOOTSTRAP_SERVERS=localhost:9092` (plus optional `API_KEY` if you want to gate the public upload endpoint).
  - **Host Agent `.env`:** `KAFKA_BOOTSTRAP_SERVERS=<tailscale-ip>:9092`, `HOST_ID=machine1`, `CLUSTER_ID=cluster-1`, `MAX_WORKERS=8`, `P_CORE_LIST=0,1,2,3,4,5,6,7`.

### 3.5 Python Worker Nodes
**Role:** Each worker is a single-process Python container/VM that:
1. Connects to Kafka as a consumer in group `ocr-workers` with `enable.auto.commit=False`.
2. Polls **1 message** from `ocr-tasks`.
3. Decodes the image, runs OCR (`OcrEngine.extract()`), and publishes the result to `ocr-results`.
4. Commits the Kafka offset (`consumer.commit()`) only after the result is published — guaranteeing **1 OCR task at a time per node**.
5. Runs a lightweight background thread publishing heartbeats + CPU/RAM metrics to `worker-metrics` every 5 s.

**Hard Resource & CPU Constraints (per worker node):**
- **OS:** Linux (Ubuntu 22.04 LTS / Debian slim container).
- **CPU:** **1 core** (`cpus: "1.0"` / `--cpus=1`), **AVX2-compatible P-cores only** — **no Intel E-cores** (hard limiter for consistent LSTM OCR inference performance; pin to P-cores via `taskset` / `--cpuset-cpus` on hybrid Intel hosts).
- **RAM:** **2 GB** (`mem_limit: 2g` / `--memory=2g`).
- **Concurrency:** **1 OCR task at a time** per worker (no internal task queue or worker thread pool).

**Networking & Demo Serving (Tailscale + Nginx + Cloudflared):**
- **Tailscale mesh:** All host machines (`machine1` / `cluster-1`, `machine2` / `cluster-2`, etc.) join a Tailscale network for zero-config LAN discovery with stable `100.x.y.z` IPs — no dynamic IP or strict NAT/port-forwarding issues.
- **Nginx + Cloudflared:** For the live demo, **Nginx** serves the built React static bundle and reverse-proxies `/api/*` to the FastAPI gateway, while **Cloudflared** exposes Nginx over a public HTTPS tunnel with zero inbound ports open.

**OCR engine — black-box interface:**
```python
# ocr_engine.py
from abc import ABC, abstractmethod

class OcrEngine(ABC):
    @abstractmethod
    def extract(self, image_bytes: bytes) -> str:
        """Accept raw image bytes (PNG/JPG/TIFF), return extracted text."""
```
Using `TesseractEngine` (Tesseract 5 via `pytesseract`) under this interface keeps the worker swappable (e.g. EasyOCR later) without touching Kafka or the gateway.

---

## 4. Image Distribution

| Option | How | Trade-off |
|--------|-----|-----------|
| **A. Base64 in Kafka message (v1)** | Gateway base64-encodes uploaded image → puts in `ocr-tasks` JSON | Zero extra infra; works cleanly for images < 5 MB (set `KAFKA_CFG_MESSAGE_MAX_BYTES=5242880`). |
| **B. MinIO object store (stretch)** | Gateway uploads to MinIO, sends object key in Kafka | Keeps Kafka messages tiny; adds one Docker container. |

---

## 5. Data Flow (end-to-end)

```
1. Host Agent boots on each cluster → advertises capacity (`max_slots`, `cluster_id`) on `worker-metrics` every 5 s (0 workers running).
2. FastAPI gateway sees advertised capacity → ensures `ocr-tasks` has `sum(max_slots)` partitions.
3. User drops an image on the React UI (served via Nginx + Cloudflared) → POST /api/images to FastAPI gateway.
4. Gateway stores job (status=queued), publishes { job_id, image_b64, lang } to `ocr-tasks`, and signals `desired_workers` on `worker-control`.
5. Host Agent spawns `--rm` worker container(s) on free AVX2 P-cores (1 core, 2 GB RAM each).
6. Kafka assigns 1 partition per worker; worker polls 1 task, runs Tesseract OCR (1 task at a time), publishes result to `ocr-results`, commits offset.
7. Gateway consumes `ocr-results`, updates job (status=done, text=...).
8. React UI polls GET /api/jobs/{id} → renders extracted text.
9. After > 60 s idle, worker calls `consumer.close()` and exits; Docker `--rm` deletes the container and frees the P-core.
```

Failure path: if OCR throws, the worker publishes `{ job_id, worker_id, status: "failed", error: "..." }` and commits. If a worker crashes mid-OCR before committing, its heartbeat expires and Kafka rebalances the uncommitted message to another worker.

---

## 6. Technology Stack (final)

| Layer | Tech | Why |
|-------|------|-----|
| Frontend | React 18 + Vite + TypeScript | Minimal overhead, single page, fast build |
| API Gateway | Python 3.10+ + FastAPI + Uvicorn | Thin HTTP ↔ Kafka bridge + AdminClient; same language as workers |
| Kafka client (Python) | `confluent-kafka` | Official `librdkafka` binding, supports `AdminClient` for partition scaling |
| Message broker | Apache Kafka 3.7 (KRaft mode, Docker) | No ZooKeeper, acts as both queue and load balancer |
| Image storage | Base64 in message (v1) → MinIO (stretch) | Simple v1, upgradeable later |
| State / DB | SQLite (or in-memory dict) | Zero-config job + worker registry |
| OCR engine | **Tesseract 5** via `pytesseract` | CPU-only, fits easily in 2 GB RAM / 1 AVX2 core |
| Worker metrics | `psutil` (Python) | CPU, RAM, status heartbeats for discovery & UI |
| Worker runtime | Docker container / Linux VM | **1 AVX2 P-core (no Intel E-cores)**, **2 GB RAM**, 1 task at a time |
| Networking | **Tailscale** + **Nginx** + **Cloudflared** | Tailscale mesh for cluster LAN discovery; Nginx serves React + proxies `/api` via Cloudflared |

---

## 7. Implementation Phases

### Phase 0 — Planning, Setup & Cleanup
- [x] Update `PLAN.md` and `README.md` with the FastAPI + Host Agent + Kafka-load-balanced architecture.
- [x] Scaffold `gateway/`, `host_agent/`, `worker/Dockerfile`, and `frontend/nginx.conf` + `Dockerfile`.
- [x] Update `docker-compose.yml` to official `apache/kafka:3.9.0` with `KAFKA_MESSAGE_MAX_BYTES=5242880` and dual listeners (`localhost:9092`, `host.docker.internal:29092`), plus `start-dev.bat` / `stop-dev.bat`.
- [x] Fill in `gateway/.env.example` (`host_agent/.env.example` remains for Task 3).

### Phase 1 — FastAPI Gateway & Host Agent (Bridge + On-Demand Scaling)
- [x] Implement `POST /api/images` → produce to `ocr-tasks`.
- [x] Implement background consumer on `ocr-results` → update job store.
- [x] Implement background consumer on `worker-metrics` → track active workers & host capacity; scale `ocr-tasks` partitions to `sum(max_slots)` via `AdminClient`.
- [x] Implement scale coordinator (`ocr-tasks` lag → `desired_workers` signal to Host Agent).
- [ ] Implement `host_agent.py` (Docker SDK) to spawn `--rm` worker containers on free P-cores up to `MAX_WORKERS`.
- [x] Implement `GET /api/jobs`, `GET /api/jobs/{id}`, `GET /api/workers`, and `GET /api/health`.

### Phase 2 — Python Worker
- [x] Implement synchronous 1-task-at-a-time consumer loop (`enable.auto.commit=False`, commit after result published, `max.poll.interval.ms=300000`).
- [x] Implement **60 s idle self-exit** (`consumer.close()` + `sys.exit(0)` so `--rm` deletes the container).
- [x] Implement `OcrEngine` + `TesseractEngine` and startup AVX2 check.
- [x] Implement `metrics.py` cgroup v2 CPU/RAM heartbeat publisher to `worker-metrics`.
- [x] Containerize with `Dockerfile` enforcing 1 core / 2 GB RAM (`--cpus=1 --memory=2g`).

### Phase 3 — Frontend (React)
- [x] Upload form with drag-drop + click-to-browse and result polling (`POST /api/images`, `GET /api/jobs/{id}`).
- [x] Live multi-worker CPU usage graph and `BUSY / IDLE` status panel (`GET /api/workers`).
- [ ] Multi-job history list (`GET /api/jobs`) + production `nginx.conf` & `Dockerfile`.

### Phase 4 — Integration & Demo
- [ ] Start 2–4 worker containers, verify automatic partition scaling and parallel 1-task-per-node execution.
- [ ] Kill a worker mid-task → verify heartbeat expiry + Kafka partition rebalance + task completion.
- [ ] Optional demo over Tailscale + Cloudflared.

---

## 8. Risks & Mitigations

| Risk | Mitigation |
|------|-----------|
| Kafka has fewer partitions than workers | Gateway auto-scales `ocr-tasks` partitions via `AdminClient` whenever a new worker heartbeat is discovered. |
| Slow OCR triggers consumer rebalance | Set `max.poll.interval.ms=300000` (5 min) and process 1 message per poll (`poll()` → OCR → `commit()`). |
| Intel E-cores degrade OCR throughput | Enforce P-core pinning (`--cpuset-cpus` / `taskset`) and verify AVX2 support at worker startup. |
| Base64 images exceed Kafka 1 MB default | Set `KAFKA_CFG_MESSAGE_MAX_BYTES=5242880` (5 MB) on the broker. |
| Partition imbalance if one image is much slower | Acknowledge as a Kafka partition-assignment trade-off vs. work-stealing queues in the course write-up. |
