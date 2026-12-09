"""Gateway configuration loaded from environment / .env."""
import os
from dotenv import load_dotenv

load_dotenv()

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TASKS_TOPIC = os.getenv("TASKS_TOPIC", "ocr-tasks")
RESULTS_TOPIC = os.getenv("RESULTS_TOPIC", "ocr-results")
METRICS_TOPIC = os.getenv("METRICS_TOPIC", "worker-metrics")
CONTROL_TOPIC = os.getenv("CONTROL_TOPIC", "worker-control")
WORKER_CONSUMER_GROUP = os.getenv("WORKER_CONSUMER_GROUP", "ocr-workers")

DB_PATH = os.getenv("DB_PATH", "gateway.db")
API_KEY = os.getenv("API_KEY", "").strip()

HEARTBEAT_TTL_S = int(os.getenv("HEARTBEAT_TTL_S", "15"))
SCALER_INTERVAL_S = float(os.getenv("SCALER_INTERVAL_S", "2.5"))
# Raw image size cap (~3.75 MB raw -> ~5 MB base64, fitting Kafka 5 MB limit)
MAX_IMAGE_BYTES = int(os.getenv("MAX_IMAGE_BYTES", str(3_750_000)))
