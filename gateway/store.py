"""SQLite job store and in-memory live cluster/worker registry."""
from __future__ import annotations

from contextlib import closing
import sqlite3
import threading
import time
from typing import Any

import config


class GatewayStore:
    def __init__(self, db_path: str = config.DB_PATH) -> None:
        self._db_path = db_path
        self._db_lock = threading.Lock()
        self._reg_lock = threading.Lock()
        self._hosts: dict[str, dict[str, Any]] = {}
        self._workers: dict[str, dict[str, Any]] = {}
        self._init_db()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self._db_path, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        return conn

    def _init_db(self) -> None:
        with self._db_lock, closing(self._connect()) as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS jobs (
                    job_id TEXT PRIMARY KEY,
                    filename TEXT NOT NULL,
                    status TEXT NOT NULL,
                    worker_id TEXT,
                    text TEXT,
                    error TEXT,
                    created_at INTEGER NOT NULL
                )
                """
            )
            conn.commit()

    # --- Jobs ---

    def create_job(self, job_id: str, filename: str) -> dict[str, Any]:
        now = int(time.time())
        with self._db_lock, closing(self._connect()) as conn:
            conn.execute(
                """
                INSERT INTO jobs (job_id, filename, status, worker_id, text, error, created_at)
                VALUES (?, ?, ?, NULL, NULL, NULL, ?)
                """,
                (job_id, filename, "queued", now),
            )
            conn.commit()
        return {
            "job_id": job_id,
            "filename": filename,
            "status": "queued",
            "worker_id": None,
            "text": None,
            "error": None,
            "created_at": now,
        }

    def update_job_result(
        self,
        job_id: str,
        status: str,
        worker_id: str | None = None,
        text: str | None = None,
        error: str | None = None,
    ) -> None:
        with self._db_lock, closing(self._connect()) as conn:
            conn.execute(
                """
                UPDATE jobs
                SET status = ?, worker_id = COALESCE(?, worker_id), text = ?, error = ?
                WHERE job_id = ?
                """,
                (status, worker_id, text, error, job_id),
            )
            conn.commit()

    def get_job(self, job_id: str) -> dict[str, Any] | None:
        with self._db_lock, closing(self._connect()) as conn:
            row = conn.execute(
                "SELECT job_id, filename, status, worker_id, text, error, created_at FROM jobs WHERE job_id = ?",
                (job_id,),
            ).fetchone()
            return dict(row) if row else None

    def list_jobs(self, limit: int = 100) -> list[dict[str, Any]]:
        with self._db_lock, closing(self._connect()) as conn:
            rows = conn.execute(
                """
                SELECT job_id, filename, status, worker_id, text, error, created_at
                FROM jobs
                ORDER BY created_at DESC
                LIMIT ?
                """,
                (limit,),
            ).fetchall()
            return [dict(r) for r in rows]

    def count_pending_jobs(self) -> int:
        with self._db_lock, closing(self._connect()) as conn:
            row = conn.execute(
                "SELECT COUNT(*) AS cnt FROM jobs WHERE status IN ('queued', 'processing')"
            ).fetchone()
            return int(row["cnt"]) if row else 0

    # --- Host & Worker Registry ---

    def record_metric(self, payload: dict[str, Any]) -> None:
        now = int(time.time())
        metric_type = payload.get("type")
        with self._reg_lock:
            if metric_type == "host" or ("host_id" in payload and "max_slots" in payload):
                host_id = str(payload.get("host_id", "")).strip()
                if not host_id:
                    return
                self._hosts[host_id] = {
                    "host_id": host_id,
                    "cluster_id": str(payload.get("cluster_id", "default")),
                    "max_slots": int(payload.get("max_slots", 0)),
                    "active_workers": int(payload.get("active_workers", 0)),
                    "last_seen": now,
                }
            elif metric_type == "worker" or "worker_id" in payload:
                worker_id = str(payload.get("worker_id", "")).strip()
                if not worker_id:
                    return
                self._workers[worker_id] = {
                    "worker_id": worker_id,
                    "cluster_id": str(payload.get("cluster_id", "default")),
                    "status": str(payload.get("status", "idle")),
                    "cpu_percent": float(payload.get("cpu_percent", 0.0)),
                    "ram_percent": float(payload.get("ram_percent", 0.0)),
                    "avx2": bool(payload.get("avx2", False)),
                    "last_seen": now,
                }

    def _prune_stale_locked(self, now: int) -> None:
        cutoff = now - config.HEARTBEAT_TTL_S
        self._hosts = {k: v for k, v in self._hosts.items() if v["last_seen"] >= cutoff}
        self._workers = {k: v for k, v in self._workers.items() if v["last_seen"] >= cutoff}

    def get_online_hosts(self) -> list[dict[str, Any]]:
        now = int(time.time())
        with self._reg_lock:
            self._prune_stale_locked(now)
            return [dict(h) for h in self._hosts.values()]

    def get_clusters_snapshot(self) -> list[dict[str, Any]]:
        now = int(time.time())
        with self._reg_lock:
            self._prune_stale_locked(now)
            workers_by_cluster: dict[str, list[dict[str, Any]]] = {}
            for w in self._workers.values():
                workers_by_cluster.setdefault(w["cluster_id"], []).append(dict(w))

            clusters: list[dict[str, Any]] = []
            seen_clusters: set[str] = set()

            for h in self._hosts.values():
                cid = h["cluster_id"]
                seen_clusters.add(cid)
                c_workers = workers_by_cluster.get(cid, [])
                clusters.append(
                    {
                        "cluster_id": cid,
                        "host_id": h["host_id"],
                        "max_slots": h["max_slots"],
                        "active_workers": max(h["active_workers"], len(c_workers)),
                        "workers": c_workers,
                    }
                )

            # Include standalone workers whose Host Agent hasn't reported yet
            for cid, c_workers in workers_by_cluster.items():
                if cid not in seen_clusters:
                    clusters.append(
                        {
                            "cluster_id": cid,
                            "host_id": "standalone",
                            "max_slots": len(c_workers),
                            "active_workers": len(c_workers),
                            "workers": c_workers,
                        }
                    )

            clusters.sort(key=lambda c: c["cluster_id"])
            return clusters
