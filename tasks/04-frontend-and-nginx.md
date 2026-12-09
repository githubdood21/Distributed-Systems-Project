# Task 4 — React Frontend & Nginx Reverse Proxy

**Owner:** Member 3  
**Owned Files:** `frontend/` (`src/`, `nginx.conf`, `Dockerfile`, `vite.config.ts`)  
**Prerequisite:** [Task 0 — Local Setup & Shared Contracts](./00-setup-and-contracts.md)

---

## Checklist

### 1. API Client & Types (`frontend/src/App.tsx`, `frontend/vite.config.ts`)
- [x] Define TypeScript interfaces matching the Task 0 REST API contract (`JobResponse`, `ClusterMetric`, `WorkerMetric`).
- [x] Wire upload (`POST /api/images`), job polling (`GET /api/jobs/{id}`), and worker metrics (`GET /api/workers`) using relative `/api/...` paths.
- [x] Add a Vite dev proxy in `frontend/vite.config.ts` forwarding `/api` → `http://127.0.0.1:8000` (FastAPI).

### 2. Image Upload Form (`frontend/src/App.tsx`)
- [x] Build drag-and-drop + clickable file picker upload area supporting PNG, JPG, TIFF, and WEBP (<= 3.75 MB).
- [x] POST files as `multipart/form-data` (`file` field) to `/api/images` and show immediate queued job feedback.

### 3. Live Job List & Extracted Text Viewer
- [x] Auto-poll `GET /api/jobs/{job_id}` every 2 s and render editable/copyable extracted text (or error message).
- [ ] Add a multi-job history list polling `GET /api/jobs` showing previous jobs, status badges, and which `worker_id` processed each one.

### 4. Clusters & Workers Dashboard (`frontend/src/components/WorkersMetricsPanel.tsx`)
- [x] Auto-poll `GET /api/workers` every 1.5 s.
- [x] Group display by cluster (`cluster-1`, `cluster-2`, etc.), showing active slots, **BUSY / IDLE** badge, live **CPU %** SVG graph, RAM %, and AVX2 badge (supports 1 or many workers).

### 5. Nginx Config & Production Dockerfile (`frontend/nginx.conf`, `frontend/Dockerfile`)
- [ ] Write `frontend/nginx.conf`:
  - Serve `/usr/share/nginx/html` with `try_files $uri /index.html;`.
  - Reverse-proxy `location /api/` → FastAPI gateway (`proxy_pass http://host.docker.internal:8000;` or configurable upstream), with `client_max_body_size 10M;`.
- [ ] Write a multi-stage `frontend/Dockerfile` (Node build stage → `nginx:alpine` serving stage).

---

## Independent Verification (Definition of Done)
- [x] `npm run dev` and `npm run build` succeed cleanly and extract text end-to-end with live worker CPU graph.
- [ ] `docker build -t ocr-frontend ./frontend` builds cleanly and `docker run -p 8080:80 ocr-frontend` serves the React app via Nginx and forwards `/api/*` requests to FastAPI.
