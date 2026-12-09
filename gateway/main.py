"""FastAPI Gateway: HTTP <-> Kafka bridge, job store, and scale coordinator."""
from __future__ import annotations

import asyncio
import base64
import logging
import uuid
from contextlib import asynccontextmanager

from fastapi import FastAPI, File, Form, Header, HTTPException, UploadFile
from fastapi.middleware.cors import CORSMiddleware

import config
from kafka_client import KafkaGatewayClient
from scaler import ScaleCoordinator
from store import GatewayStore

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s [%(name)s] %(message)s")
log = logging.getLogger("gateway")

store = GatewayStore()
kafka_client = KafkaGatewayClient(store)
scaler = ScaleCoordinator(store, kafka_client)


@asynccontextmanager
async def lifespan(_app: FastAPI):
    kafka_client.start()
    scaler.start()
    log.info("FastAPI Gateway started (Kafka=%s)", config.KAFKA_BOOTSTRAP_SERVERS)
    try:
        yield
    finally:
        scaler.stop()
        kafka_client.stop()
        log.info("FastAPI Gateway stopped")


app = FastAPI(title="Distributed OCR Gateway", version="1.0.0", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["http://localhost:5173", "http://localhost:4173", "http://127.0.0.1:5173"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/api/health")
def health() -> dict:
    return {"status": "ok", "kafka_bootstrap_servers": config.KAFKA_BOOTSTRAP_SERVERS}


@app.post("/api/images", status_code=202)
async def upload_image(
    file: UploadFile = File(...),
    lang: str = Form("eng"),
    x_api_key: str | None = Header(default=None),
) -> dict:
    if config.API_KEY and x_api_key != config.API_KEY:
        raise HTTPException(status_code=401, detail="Invalid or missing API key.")

    if not file.content_type or not file.content_type.startswith("image/"):
        raise HTTPException(status_code=400, detail="Uploaded file must be an image (PNG/JPG/TIFF/WEBP).")

    raw = await file.read()
    if not raw:
        raise HTTPException(status_code=400, detail="Uploaded image is empty.")
    if len(raw) > config.MAX_IMAGE_BYTES:
        raise HTTPException(
            status_code=413,
            detail=f"Image exceeds max size of {config.MAX_IMAGE_BYTES // 1_000_000} MB.",
        )

    job_id = uuid.uuid4().hex[:12]
    filename = file.filename or f"{job_id}.img"
    store.create_job(job_id=job_id, filename=filename)

    image_b64 = base64.b64encode(raw).decode("ascii")
    published = await asyncio.to_thread(kafka_client.produce_task, job_id, image_b64, lang)
    if not published:
        log.warning("Job %s saved to DB, but Kafka broker was unreachable.", job_id)

    return {
        "job_id": job_id,
        "filename": filename,
        "status": "queued",
        "kafka_published": published,
    }


@app.get("/api/jobs")
def list_jobs() -> list[dict]:
    return store.list_jobs()


@app.get("/api/jobs/{job_id}")
def get_job(job_id: str) -> dict:
    job = store.get_job(job_id)
    if job is None:
        raise HTTPException(status_code=404, detail="Job not found.")
    return job


@app.get("/api/workers")
def list_workers() -> dict:
    return {"clusters": store.get_clusters_snapshot()}
