# Task 3 — Host Agent, Cluster Setup & Networking

**Owner:** Member 2  
**Owned Files:** `host_agent/` (`host_agent.py`, `config.py`, `requirements.txt`, `.env.example`) + Tailscale & Cloudflared demo configuration  
**Prerequisite:** [Task 0 — Local Setup & Shared Contracts](./00-setup-and-contracts.md)

---

## Checklist

### 1. Host Agent Configuration (`host_agent/`)
- [ ] Fill `host_agent/requirements.txt` (`docker`, `confluent-kafka`, `python-dotenv`).
- [ ] Fill `host_agent/.env.example`:
  ```env
  KAFKA_BOOTSTRAP_SERVERS=localhost:9092
  HOST_ID=machine1
  CLUSTER_ID=cluster-1
  MAX_WORKERS=8
  P_CORE_LIST=0,1,2,3,4,5,6,7
  WORKER_IMAGE=ocr-worker
  IDLE_TIMEOUT_SECONDS=60
  ```
- [ ] Implement `host_agent/config.py` parsing `P_CORE_LIST` into a list of allowed AVX2 P-core IDs and validating `MAX_WORKERS <= len(P_CORE_LIST)`.

### 2. Capacity Heartbeat & Container Tracking (`host_agent/host_agent.py`)
- [ ] Connect to the local Docker daemon via `docker.from_env()`.
- [ ] Track currently running worker containers spawned by this Host Agent (labelled with `managed_by=ocr-host-agent` and `p_core=<id>`) so exited `--rm` containers automatically free their P-core slots.
- [ ] Publish host capacity to `worker-metrics` every 5 s:
  `{ "type": "host", "host_id", "cluster_id", "max_slots", "active_workers", "ts" }`.

### 3. On-Demand Container Spawning (`worker-control`)
- [ ] Consume `worker-control` and filter messages matching this host's `host_id` (and `cluster_id`).
- [ ] When `desired_workers > current_running_workers`, spawn `min(desired_workers, MAX_WORKERS) - current_running_workers` new containers with:
  - `image=WORKER_IMAGE`
  - `auto_remove=True` (`--rm`)
  - `nano_cpus=1_000_000_000` (`--cpus=1`)
  - `mem_limit="2g"` (`--memory=2g`)
  - `cpuset_cpus=str(free_p_core)` (strictly avoiding Intel E-cores)
  - Environment vars: `KAFKA_BOOTSTRAP_SERVERS`, `WORKER_ID=<cluster_id>-w<n>`, `CLUSTER_ID`, `IDLE_TIMEOUT_SECONDS`.
- [ ] Start with **0 worker containers** running by default (scale-from-0).

### 4. Multi-Cluster Tailscale & Cloudflared Setup
- [ ] Verify Tailscale connectivity between `machine1` (`cluster-1`) and `machine2` (`cluster-2`) — confirm `machine2` can reach Kafka on `<machine1-tailscale-ip>:9092`.
- [ ] Document/verify the `cloudflared tunnel --url http://localhost:80` command pointing at the Nginx frontend container for the live demo.

---

## Independent Verification (Definition of Done)
- [ ] Starting `python host_agent.py` publishes `max_slots` heartbeats to `worker-metrics` with `active_workers: 0`.
- [ ] Sending `{ "host_id": "machine1", "cluster_id": "cluster-1", "desired_workers": 2 }` to `worker-control` (tested with a dummy `alpine sleep 20` image or `ocr-worker`) spawns 2 containers pinned to distinct P-cores (`docker inspect` confirms `CpusetCpus`, `Memory=2GB`, `AutoRemove=true`).
- [ ] Once the containers exit, `active_workers` returns to `0` and the P-core slots are reusable.
