#!/usr/bin/env python3
"""Idempotent infrastructure initializer for Postgres schema, MinIO bucket, and RabbitMQ queues."""

from datetime import datetime, timezone
import json
import os
import sys
import time

import boto3
from botocore.config import Config as BotoConfig
from botocore.exceptions import ClientError
import pika
import psycopg2


SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS processed_files (
    file_id TEXT PRIMARY KEY,
    file_key TEXT NOT NULL,
    pod_name TEXT NOT NULL,
    start_ts TIMESTAMPTZ NOT NULL,
    end_ts TIMESTAMPTZ NOT NULL,
    row_count INTEGER NOT NULL,
    status TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS etl_records (
    id BIGSERIAL PRIMARY KEY,
    file_id TEXT NOT NULL REFERENCES processed_files(file_id) ON DELETE CASCADE,
    row_number INTEGER NOT NULL,
    transaction_id TEXT NOT NULL,
    customer_id TEXT NOT NULL,
    region TEXT NOT NULL,
    category TEXT NOT NULL,
    amount NUMERIC(12, 2) NOT NULL,
    currency TEXT NOT NULL,
    status TEXT NOT NULL,
    event_ts TIMESTAMPTZ NOT NULL,
    CONSTRAINT uq_etl_records_file_row UNIQUE (file_id, row_number)
);

CREATE INDEX IF NOT EXISTS idx_etl_records_file_id ON etl_records (file_id);
CREATE INDEX IF NOT EXISTS idx_processed_files_pod_name ON processed_files (pod_name);
"""


def log_event(event: str, **fields: object) -> None:
    payload = {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "level": fields.pop("level", "INFO"),
        "component": "init-infra",
        "event": event,
        **fields,
    }
    print(json.dumps(payload), flush=True)


def retry_until_ready(name: str, fn, timeout_sec: int = 180, interval_sec: int = 3) -> None:
    deadline = time.monotonic() + timeout_sec
    last_err = None
    while time.monotonic() < deadline:
        try:
            fn()
            return
        except Exception as exc:  # noqa: BLE001
            last_err = exc
            log_event("waiting_for_dependency", dependency=name, error=str(exc))
            time.sleep(interval_sec)
    raise RuntimeError(f"Timed out waiting for {name}: {last_err}")


def init_postgres() -> None:
    conn = psycopg2.connect(
        host=os.environ["POSTGRES_HOST"],
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        connect_timeout=5,
    )
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute(SCHEMA_SQL)
        log_event("postgres_initialized", database=os.environ["POSTGRES_DB"])
    finally:
        conn.close()


def init_minio() -> None:
    bucket = os.getenv("MINIO_BUCKET", "incoming")
    s3 = boto3.client(
        "s3",
        endpoint_url=os.environ["MINIO_ENDPOINT"],
        aws_access_key_id=os.environ["MINIO_ACCESS_KEY"],
        aws_secret_access_key=os.environ["MINIO_SECRET_KEY"],
        region_name=os.getenv("MINIO_REGION", "us-east-1"),
        config=BotoConfig(signature_version="s3v4", s3={"addressing_style": "path"}, connect_timeout=5),
    )
    try:
        s3.head_bucket(Bucket=bucket)
        log_event("minio_bucket_exists", bucket=bucket)
    except ClientError as exc:
        code = str(exc.response.get("Error", {}).get("Code", ""))
        if code in ("404", "NoSuchBucket", "NotFound"):
            s3.create_bucket(Bucket=bucket)
            log_event("minio_bucket_created", bucket=bucket)
        else:
            raise


def init_rabbitmq() -> None:
    queue = os.getenv("RABBITMQ_QUEUE", "etl.jobs")
    dlq = os.getenv("RABBITMQ_DLQ", "etl.dlq")
    credentials = pika.PlainCredentials(
        os.environ["RABBITMQ_USER"],
        os.environ["RABBITMQ_PASS"],
    )
    params = pika.ConnectionParameters(
        host=os.environ["RABBITMQ_HOST"],
        port=int(os.getenv("RABBITMQ_PORT", "5672")),
        virtual_host=os.getenv("RABBITMQ_VHOST", "/"),
        credentials=credentials,
        socket_timeout=5,
    )
    conn = pika.BlockingConnection(params)
    try:
        ch = conn.channel()
        ch.queue_declare(queue=queue, durable=True)
        ch.queue_declare(queue=dlq, durable=True)
        log_event("rabbitmq_queues_initialized", queue=queue, dlq=dlq)
    finally:
        if conn.is_open:
            conn.close()


def main() -> int:
    try:
        retry_until_ready("postgres", init_postgres)
        retry_until_ready("minio", init_minio)
        retry_until_ready("rabbitmq", init_rabbitmq)
        log_event("init_completed")
        return 0
    except Exception as exc:  # noqa: BLE001
        log_event("init_failed", level="ERROR", error=str(exc))
        return 1


if __name__ == "__main__":
    sys.exit(main())
