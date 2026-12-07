# Task 5 — End-to-End Integration & Live Demo

**Owner:** Whole Team (Members 1, 2, and 3)  
**Prerequisite:** Tasks 1, 2, 3, and 4 verified independently.

---

## Integration Test Checklist

### 1. Single-Host End-to-End (`machine1` / `cluster-1`)
- [ ] Start Kafka (`docker compose up -d`), FastAPI Gateway, Host Agent (`MAX_WORKERS=8`), and Nginx Frontend.
- [ ] Confirm UI shows `cluster-1` with `0 / 8` active workers.
- [ ] Upload 1 image → verify Host Agent spawns 1 worker container (`--rm`, 1 AVX2 P-core, 2 GB RAM), OCR completes, and extracted text appears in UI.
- [ ] Wait > 60 s with no new uploads → verify worker self-exits, container is auto-deleted, and UI returns to `0 / 8`.

### 2. Parallel Burst & Partition Load Balancing
- [ ] Upload 6–8 images simultaneously → verify multiple worker containers spin up (up to `MAX_WORKERS`) and process tasks in parallel (1 task at a time per container), with distinct `worker_id` values shown in the job list.

### 3. Fault Tolerance Demo
- [ ] Upload a batch of images and forcefully kill one running worker container mid-OCR (`docker kill <container>`).
- [ ] Verify Kafka rebalances the uncommitted task to another worker and all uploaded images still finish with `status: "done"` (zero lost tasks).

### 4. Multi-Cluster Tailscale + Cloudflared Demo
- [ ] Start a second Host Agent on `machine2` (`CLUSTER_ID=cluster-2`) pointing at `machine1`'s Tailscale IP (`100.x.y.z:9092`).
- [ ] Confirm UI shows both `cluster-1` and `cluster-2` and tasks distribute across both machines.
- [ ] Expose Nginx via `cloudflared tunnel --url http://localhost:80` and verify uploading an image from a phone/external browser works end-to-end.
