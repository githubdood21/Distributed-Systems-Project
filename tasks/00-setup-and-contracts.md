# Task 0 — Local Setup, Tailscale & Shared Contracts

**Owner:** All 3 team members (complete before starting individual tracks)  
**Goal:** Every member has a working local dev environment (Docker, Kafka, Python, Node, Tailscale) and builds against the exact same REST API and Kafka JSON contracts.

---

## 1. Prerequisites Checklist (Every Machine)

- [ ] **Git:** Clone the repo and pull `main`.
- [ ] **Docker Desktop / Docker Engine:** Verify `docker --version` and `docker compose version`.
- [ ] **Python 3.10+:** Verify `python --version` (for `gateway/`, `host_agent/`, `worker/`).
- [ ] **Node.js 18+:** Verify `node --version` and `npm --version` (for `frontend/`).
- [ ] **Tailscale:** Install Tailscale and join the team's shared Tailnet.
  - Verify your node gets a stable `100.x.y.z` IP (`tailscale ip -4`).
  - Note the Kafka host machine's Tailscale IP for multi-machine testing.

---

## 2. Start Local Kafka (For Independent Development)

Each member can run a local Kafka broker while developing their own track:

```powershell
docker compose up -d
```

Verify the broker is healthy:

```powershell
docker compose exec kafka kafka-topics.sh --bootstrap-server localhost:9092 --list
```

Stop it anytime with `docker compose down` (add `-v` to wipe topics/data).

---

## 3. Shared Contracts (Do Not Break Without Team Agreement)

### A. REST API Contract (`FastAPI Gateway` ↔ `React UI`)

| Method & Path | Request | Response |
|---|---|---|
| `POST /api/images` | `multipart/form-data` with field `file` (PNG/JPG/TIFF) and optional `lang` (default `"eng"`) | `202 Accepted` → `{ "job_id": str, "status": "queued" }` |
| `GET /api/jobs` | — | `200 OK` → `[ { "job_id": str, "filename": str, "status": "queued" \| "processing" \| "done" \| "failed", "worker_id"?: str, "text"?: str, "error"?: str, "created_at": int } ]` |
| `GET /api/jobs/{job_id}` | — | `200 OK` → single job object (or `404`) |
| `GET /api/workers` | — | `200 OK` → `{ "clusters": [ { "cluster_id": str, "host_id": str, "max_slots": int, "active_workers": int, "workers": [ { "worker_id": str, "status": "idle" \| "busy", "cpu_percent": float, "ram_percent": float, "avx2": bool, "last_seen": int } ] } ] }` |

### B. Kafka Topic & JSON Schemas

- **`ocr-tasks`** (key: `job_id`, partitions: `sum(max_slots)`)
  ```json
  { "job_id": "a1b2c3d4", "image_b64": "<base64-string>", "lang": "eng" }
  ```
- **`ocr-results`** (partitions: `1`)
  ```json
  { "job_id": "a1b2c3d4", "worker_id": "cluster-1-w1", "status": "done", "text": "Extracted text...", "error": null }
  ```
- **`worker-metrics`** (partitions: `1`)
  - Host capacity heartbeat (every 5 s from `host_agent`):
    ```json
    { "type": "host", "host_id": "machine1", "cluster_id": "cluster-1", "max_slots": 8, "active_workers": 2, "ts": 1732360000 }
    ```
  - Worker heartbeat (every 5 s from each `worker`):
    ```json
    { "type": "worker", "worker_id": "cluster-1-w1", "cluster_id": "cluster-1", "cpu_percent": 94.2, "ram_percent": 14.5, "status": "busy", "avx2": true, "ts": 1732360000 }
    ```
- **`worker-control`** (partitions: `1`)
  ```json
  { "host_id": "machine1", "cluster_id": "cluster-1", "desired_workers": 3 }
  ```

---

## 4. Team Assignment Overview

- **Member 1 (You):** [Task 1 — Gateway & Kafka](./01-gateway-and-kafka.md) + [Task 2 — OCR Worker](./02-ocr-worker.md)
- **Member 2:** [Task 3 — Host Agent & Clusters](./03-host-agent-and-clusters.md)
- **Member 3:** [Task 4 — Frontend & Nginx](./04-frontend-and-nginx.md)
- **Whole Team:** [Task 5 — Integration & Demo](./05-integration-and-demo.md)
