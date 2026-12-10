"""Central configuration, read from environment variables.

Every service reads the same .env file (see .env.example), so there is
one place to change hosts, ports and credentials.
"""
import os


def _env(name: str, default: str) -> str:
    return os.environ.get(name, default)


# Object storage (MinIO locally, S3 on AWS)
S3_ENDPOINT = _env("S3_ENDPOINT", "http://minio:9000")  # empty string = real AWS S3
S3_ACCESS_KEY = _env("MINIO_USER", "pulselake")
S3_SECRET_KEY = _env("MINIO_PASSWORD", "pulselake-secret")
BUCKET = _env("LAKE_BUCKET", "pulselake")

BRONZE_ROOT = _env("BRONZE_ROOT", f"s3a://{BUCKET}/bronze")
SILVER_ROOT = _env("SILVER_ROOT", f"s3a://{BUCKET}/silver/events")
QUARANTINE_ROOT = _env("QUARANTINE_ROOT", f"s3a://{BUCKET}/quarantine")

# Source
GHARCHIVE_URL = _env("GHARCHIVE_URL", "https://data.gharchive.org")

# Warehouse (PostgreSQL)
WH_HOST = _env("WH_HOST", "warehouse")
WH_PORT = int(_env("WH_PORT", "5432"))
WH_DB = _env("WH_DB", "warehouse")
WH_USER = _env("WH_USER", "pulselake")
WH_PASSWORD = _env("WH_PASSWORD", "pulselake")


def warehouse_dsn() -> str:
    return (f"host={WH_HOST} port={WH_PORT} dbname={WH_DB} "
            f"user={WH_USER} password={WH_PASSWORD}")


# MongoDB
MONGO_URI = _env("MONGO_URI", "mongodb://pulselake:pulselake@mongo:27017/?authSource=admin")
MONGO_DB = _env("MONGO_DB", "pulselake")

# Kafka
KAFKA_BOOTSTRAP = _env("KAFKA_BOOTSTRAP", "kafka:9092")
KAFKA_TOPIC = _env("KAFKA_TOPIC", "github.events")
KAFKA_DLQ_TOPIC = _env("KAFKA_DLQ_TOPIC", "github.events.dlq")

# Data quality thresholds
QUARANTINE_WARN_RATE = float(_env("QUARANTINE_WARN_RATE", "0.01"))
QUARANTINE_BLOCK_RATE = float(_env("QUARANTINE_BLOCK_RATE", "0.05"))
