# Distributed OCR System

A distributed image-processing (OCR) pipeline for a course project on distributed systems.

- A **React** frontend lets you upload images, view extracted text, and see discovered worker nodes and host capacity.
- A lightweight **Python FastAPI gateway** bridges browser HTTP requests to Kafka, tracks live workers/hosts, auto-scales topic partitions, and coordinates on-demand worker scaling.
- A **Host Agent** (Python + Docker SDK) runs on each Docker host, advertises available slots (e.g. `MAX_WORKERS=8` on a 16-core / 32 GB server), and spawns/removes worker containers on demand.
- **Apache Kafka** acts as both the message backbone and load balancer — distributing tasks across workers via consumer groups and partitions.
- **Python worker containers** run on demand (**1 AVX2 P-core, 2 GB RAM each**), process **1 OCR task at a time**, and self-delete after **> 60 s idle**.

> 📄 Full architecture details and roadmap live in [PLAN.md](./PLAN.md).

---

## System Schema (At a Glance)

```mermaid
flowchart LR
    UI["React UI<br/>(Browser)"] -->|"HTTP: POST /api/images<br/>GET /api/jobs, /api/workers"| GW["FastAPI Gateway<br/>(HTTP ↔ Kafka + Scale Coordinator)"]

    GW -->|"Produce task (job_id key)"| KT[("Kafka: ocr-tasks<br/>N partitions = max slots")]
    GW -.->|"AdminClient: scale<br/>partitions to max slots"| KT
    GW -.->|"Scale signal (desired workers)"| HA["Host Agent<br/>(Docker SDK · max_slots=8)"]
    HA -->|"Spawn on demand (--rm)<br/>1 AVX2 P-core · 2 GB RAM"| W1["Worker 1<br/>(auto-deletes >60s idle)"]
    HA -->|"Spawn on demand (--rm)<br/>1 AVX2 P-core · 2 GB RAM"| W2["Worker 2<br/>(auto-deletes >60s idle)"]

    KT -->|"1 partition / 1 task at a time"| W1
    KT -->|"1 partition / 1 task at a time"| W2

    W1 -->|"Publish OCR result"| KR[("Kafka: ocr-results")]
    W2 -->|"Publish OCR result"| KR
    KR -->|"Consume & store"| GW

    W1 -->|"Heartbeat every 5s"| KM[("Kafka: worker-metrics")]
    W2 -->|"Heartbeat every 5s"| KM
    HA -->|"Host capacity heartbeat"| KM
    KM -->|"Discovery & capacity"| GW
```

### Message & Resource Schema

| Component / Topic | Purpose | Key Schema / Constraints |
|---|---|---|
| `ocr-tasks` | Task queue & load balancing | `{ "job_id": str, "image_b64": str, "lang": "eng" }` · Partitions scaled to `sum(max_slots)` |
| `ocr-results` | Completed or failed OCR jobs | `{ "job_id": str, "worker_id": str, "status": "done" \| "failed", "text"?: str, "error"?: str }` |
| `worker-metrics` | Node discovery & host capacity | `{ "worker_id": str, "cluster_id": str, "cpu_percent": float, "ram_percent": float, "status": "idle" \| "busy", "avx2": true, "ts": int }` + host `{ "host_id": str, "cluster_id": str, "max_slots": int, "active_workers": int }` |
| `worker-control` | On-demand scale commands | `{ "host_id": str, "cluster_id": str, "desired_workers": int }` (FastAPI → Host Agent) |
| **Worker Container** | Ephemeral OCR executor | **1 core (AVX2 P-core only, no Intel E-cores)** · **2 GB RAM** · **1 task at a time** · **auto-deletes after > 60 s idle** |

**How node discovery & scaling work:** Host Agents and workers make **outbound** connections to Kafka over Tailscale (`100.x.y.z`) and announce capacity/heartbeats on `worker-metrics` — no worker IPs or per-worker API keys are needed in `.env`. FastAPI sizes `ocr-tasks` partitions to `sum(max_slots)` and signals `desired_workers` on `worker-control` so Host Agents spawn `--rm` worker containers on demand.

> 📄 Detailed Macedonian technical specification: [docs/Detalen_Opis_OCR_MK.docx](./docs/Detalen_Opis_OCR_MK.docx) · Vector diagram: [docs/arhitektura_schema.svg](./docs/arhitektura_schema.svg)

---

## Prerequisites

- **Docker Desktop** (or Docker Engine) — runs Kafka and resource-capped worker containers
- **Python 3.10+** — FastAPI gateway and worker nodes
- **Node.js 18+** — React + Vite frontend
- **Tesseract OCR 5.x** — required inside worker environments (`apt install tesseract-ocr` on Linux)
- **Hardware (Worker Nodes):** x86_64 CPU with **AVX2** support; **no Intel E-cores** (pin to P-cores on hybrid CPUs)

---

## Quick Start (Planned Setup)

### 1. Start Kafka
```powershell
docker compose up -d
```

### 2. Configure `.env`
Only the Kafka broker address and host slot limits are needed — no worker IP list:
- **Gateway `.env`:** `KAFKA_BOOTSTRAP_SERVERS=localhost:9092`
- **Host Agent `.env`:** `KAFKA_BOOTSTRAP_SERVERS=<tailscale-ip>:9092`, `HOST_ID=machine1`, `CLUSTER_ID=cluster-1`, `MAX_WORKERS=8`, `P_CORE_LIST=0,1,2,3,4,5,6,7`

### 3. Run Gateway, Host Agent, and Frontend
- **Gateway:** `uvicorn main:app` (exposes `/api/images`, `/api/jobs`, `/api/workers` and coordinates scaling)
- **Host Agent:** `python host_agent.py` (spawns `--rm` worker containers on demand with `--cpus=1 --memory=2g --cpuset-cpus=<P-core>`)
- **Frontend:** `cd frontend && npm install && npm run dev` (for local dev; served via **Nginx** in production/demo)

---

## Networking & Clusters for Multi-Machine Demos
- **Tailscale (Cluster LAN Discovery):** `machine1` (`cluster-1`), `machine2` (`cluster-2`), etc. join a Tailscale mesh so every host gets a stable `100.x.y.z` IP without dynamic IP or strict NAT issues.
- **Nginx + Cloudflared (Public Demo):** **Nginx** serves the built React UI and reverse-proxies `/api/*` to FastAPI; **Cloudflared** exposes Nginx over a public HTTPS tunnel with zero inbound firewall ports.
