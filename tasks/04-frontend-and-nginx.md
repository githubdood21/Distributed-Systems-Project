# Task 4 — React Frontend & Nginx Reverse Proxy

**Owner:** Member 3  
**Owned Files:** `frontend/` (`src/`, `nginx.conf`, `Dockerfile`, `vite.config.ts`)  
**Prerequisite:** [Task 0 — Local Setup & Shared Contracts](./00-setup-and-contracts.md)

---

## Checklist

### 1. API Client & Types (`frontend/src/api.ts`)
- [ ] Define TypeScript interfaces matching the Task 0 REST API contract (`Job`, `ClusterStatus`, `WorkerStatus`).
- [ ] Implement API helpers calling relative paths (`/api/images`, `/api/jobs`, `/api/jobs/{id}`, `/api/workers`) so the app works identically behind Vite dev proxy and Nginx production proxy.
- [ ] Add a Vite dev proxy in `frontend/vite.config.ts` forwarding `/api` → `http://localhost:8000` (FastAPI).

### 2. Image Upload Form (`frontend/src/components/UploadForm.tsx`)
- [ ] Build a clean drag-and-drop + file picker upload area supporting PNG, JPG, and TIFF (single or multiple images).
- [ ] POST files as `multipart/form-data` to `/api/images` and show immediate upload feedback.

### 3. Live Job List & Extracted Text Viewer (`frontend/src/components/JobList.tsx`)
- [ ] Auto-poll `GET /api/jobs` every 2–3 s.
- [ ] Render each job with filename, status badge (`queued` / `processing` / `done` / `failed`), `worker_id` that processed it, and a clean expandable/copyable extracted text box (or error message if failed).

### 4. Clusters & Workers Dashboard (`frontend/src/components/ClustersPanel.tsx`)
- [ ] Auto-poll `GET /api/workers` every 3–5 s.
- [ ] Group display by cluster (`cluster-1`, `cluster-2`, etc.), showing `active_workers / max_slots` capacity bar and a compact table of active workers (`worker_id`, `idle`/`busy`, `cpu_percent`, `ram_percent`, `avx2`).

### 5. Nginx Config & Production Dockerfile (`frontend/nginx.conf`, `frontend/Dockerfile`)
- [ ] Write `frontend/nginx.conf`:
  - Serve `/usr/share/nginx/html` with `try_files $uri /index.html;`.
  - Reverse-proxy `location /api/` → FastAPI gateway (`proxy_pass http://host.docker.internal:8000;` or configurable upstream), with `client_max_body_size 10M;`.
- [ ] Write a multi-stage `frontend/Dockerfile` (Node build stage → `nginx:alpine` serving stage).

---

## Independent Verification (Definition of Done)
- [ ] `npm run dev` renders the full UI cleanly (can be tested against mocked JSON before Gateway is ready).
- [ ] `docker build -t ocr-frontend ./frontend` builds cleanly and `docker run -p 8080:80 ocr-frontend` serves the React app via Nginx and forwards `/api/*` requests to FastAPI.
