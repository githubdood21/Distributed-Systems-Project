"""Worker configuration loaded from environment variables."""
import os
import socket

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "host.docker.internal:29092")
TASKS_TOPIC = os.getenv("TASKS_TOPIC", "ocr-tasks")
RESULTS_TOPIC = os.getenv("RESULTS_TOPIC", "ocr-results")
METRICS_TOPIC = os.getenv("METRICS_TOPIC", "worker-metrics")
CONSUMER_GROUP = os.getenv("CONSUMER_GROUP", "ocr-workers")

WORKER_ID = os.getenv("WORKER_ID", socket.gethostname())
CLUSTER_ID = os.getenv("CLUSTER_ID", "cluster-1")
DEFAULT_LANG = os.getenv("OCR_LANG", "eng")

METRICS_INTERVAL_S = float(os.getenv("METRICS_INTERVAL_S", "2"))
# Set to 0 to keep worker running indefinitely (e.g. during manual local testing).
IDLE_TIMEOUT_SECONDS = float(os.getenv("IDLE_TIMEOUT_SECONDS", "60"))
