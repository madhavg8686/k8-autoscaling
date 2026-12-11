#!/usr/bin/env python3
"""Synthetic CSV generator, MinIO uploader, and RabbitMQ job producer."""

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
import csv
from datetime import datetime, timezone
import io
import json
import os
import random
import sys
import threading
import time
import uuid

import boto3
from botocore.config import Config as BotoConfig
from botocore.exceptions import ClientError
import pika


REGIONS = ["na", "NA", "eu", "EU", "apac", "APAC", "latam"]
CATEGORIES = ["electronics", "apparel", "groceries", "software", "home", "travel"]
CURRENCIES = ["usd", "USD", "eur", "EUR", "gbp", "GBP"]
STATUSES = ["completed", "COMPLETED", "pending", "refunded", "Completed"]

_thread_local = threading.local()


def log_event(event: str, **fields: object) -> None:
    payload = {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "level": fields.pop("level", "INFO"),
        "component": "producer",
        "event": event,
        **fields,
    }
    print(json.dumps(payload), flush=True)


def get_s3_client(endpoint: str, access_key: str, secret_key: str, region: str):
    if not hasattr(_thread_local, "s3"):
        _thread_local.s3 = boto3.client(
            "s3",
            endpoint_url=endpoint,
            aws_access_key_id=access_key,
            aws_secret_access_key=secret_key,
            region_name=region,
            config=BotoConfig(signature_version="s3v4", s3={"addressing_style": "path"}),
        )
    return _thread_local.s3


def ensure_bucket(endpoint: str, access_key: str, secret_key: str, region: str, bucket: str) -> None:
    s3 = get_s3_client(endpoint, access_key, secret_key, region)
    try:
        s3.head_bucket(Bucket=bucket)
    except ClientError as exc:
        code = str(exc.response.get("Error", {}).get("Code", ""))
        if code in ("404", "NoSuchBucket", "NotFound"):
            s3.create_bucket(Bucket=bucket)
            log_event("bucket_created", bucket=bucket)
        else:
            raise


def generate_csv_bytes(target_bytes: int, seed_offset: int) -> tuple[bytes, int]:
    """Generate a synthetic CSV payload of at least target_bytes."""
    rng = random.Random(f"{time.time_ns()}-{seed_offset}")
    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(
        [
            "transaction_id",
            "customer_id",
            "region",
            "category",
            "amount",
            "currency",
            "status",
            "event_ts",
        ]
    )

    row_count = 0
    now = datetime.now(timezone.utc)
    while buf.tell() < target_bytes:
        row_count += 1
        tx_id = f"tx-{uuid.uuid4()}"
        cust_id = f" cust-{rng.randint(1000, 99999)} "
        region = rng.choice(REGIONS)
        category = f" {rng.choice(CATEGORIES)} "
        amount = f"{rng.uniform(5.0, 2500.0):.2f}"
        currency = rng.choice(CURRENCIES)
        status = rng.choice(STATUSES)
        event_ts = now.isoformat()
        writer.writerow([tx_id, cust_id, region, category, amount, currency, status, event_ts])

    return buf.getvalue().encode("utf-8"), row_count


def upload_one_file(
    index: int,
    target_bytes: int,
    endpoint: str,
    access_key: str,
    secret_key: str,
    region: str,
    bucket: str,
) -> dict:
    file_id = str(uuid.uuid4())
    key = f"etl-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}-{index:05d}-{file_id}.csv"
    csv_bytes, row_count = generate_csv_bytes(target_bytes, index)

    s3 = get_s3_client(endpoint, access_key, secret_key, region)
    s3.put_object(
        Bucket=bucket,
        Key=key,
        Body=csv_bytes,
        ContentType="text/csv",
    )

    return {
        "file_id": file_id,
        "bucket": bucket,
        "key": key,
        "enqueued_at": datetime.now(timezone.utc).isoformat(),
        "bytes": len(csv_bytes),
        "rows": row_count,
    }


def open_rabbitmq_channel(
    host: str, port: int, user: str, password: str, vhost: str, queue: str, dlq: str
):
    credentials = pika.PlainCredentials(user, password)
    params = pika.ConnectionParameters(
        host=host,
        port=port,
        virtual_host=vhost,
        credentials=credentials,
        heartbeat=60,
        blocked_connection_timeout=30,
    )
    conn = pika.BlockingConnection(params)
    ch = conn.channel()
    ch.queue_declare(queue=queue, durable=True)
    ch.queue_declare(queue=dlq, durable=True)
    ch.confirm_delivery()
    return conn, ch


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Generate CSVs, upload to MinIO, and enqueue RabbitMQ ETL jobs.")
    parser.add_argument("--count", type=int, default=200, help="Number of CSV files to generate (default: 200)")
    parser.add_argument("--size-kb", type=int, default=50, help="Approximate size per CSV in KiB (default: 50)")
    parser.add_argument("--bucket", default=os.getenv("MINIO_BUCKET", "incoming"), help="Target MinIO bucket")
    parser.add_argument("--queue", default=os.getenv("RABBITMQ_QUEUE", "etl.jobs"), help="Target RabbitMQ queue")
    parser.add_argument("--dlq", default=os.getenv("RABBITMQ_DLQ", "etl.dlq"), help="Dead-letter queue name")
    parser.add_argument("--concurrency", type=int, default=8, help="Concurrent MinIO upload threads (default: 8)")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    if args.count <= 0 or args.size_kb <= 0:
        print("--count and --size-kb must be positive integers", file=sys.stderr)
        return 2

    minio_endpoint = os.getenv("MINIO_ENDPOINT", "http://localhost:9000")
    minio_access_key = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
    minio_secret_key = os.getenv("MINIO_SECRET_KEY", "minioadmin")
    minio_region = os.getenv("MINIO_REGION", "us-east-1")

    rmq_host = os.getenv("RABBITMQ_HOST", "localhost")
    rmq_port = int(os.getenv("RABBITMQ_PORT", "5672"))
    rmq_user = os.getenv("RABBITMQ_USER", "guest")
    rmq_pass = os.getenv("RABBITMQ_PASS", "guest")
    rmq_vhost = os.getenv("RABBITMQ_VHOST", "/")

    target_bytes = args.size_kb * 1024
    start_time = time.monotonic()

    ensure_bucket(minio_endpoint, minio_access_key, minio_secret_key, minio_region, args.bucket)
    conn, channel = open_rabbitmq_channel(
        rmq_host, rmq_port, rmq_user, rmq_pass, rmq_vhost, args.queue, args.dlq
    )

    log_event(
        "producer_started",
        count=args.count,
        size_kb=args.size_kb,
        bucket=args.bucket,
        queue=args.queue,
        minio_endpoint=minio_endpoint,
        rabbitmq_host=rmq_host,
        rabbitmq_port=rmq_port,
    )

    published = 0
    total_bytes = 0
    total_rows = 0

    try:
        with ThreadPoolExecutor(max_workers=max(1, args.concurrency)) as pool:
            futures = [
                pool.submit(
                    upload_one_file,
                    i,
                    target_bytes,
                    minio_endpoint,
                    minio_access_key,
                    minio_secret_key,
                    minio_region,
                    args.bucket,
                )
                for i in range(1, args.count + 1)
            ]

            for future in as_completed(futures):
                uploaded = future.result()
                message = {
                    "file_id": uploaded["file_id"],
                    "bucket": uploaded["bucket"],
                    "key": uploaded["key"],
                    "enqueued_at": uploaded["enqueued_at"],
                }
                channel.basic_publish(
                    exchange="",
                    routing_key=args.queue,
                    body=json.dumps(message),
                    properties=pika.BasicProperties(
                        delivery_mode=pika.DeliveryMode.Persistent,
                        content_type="application/json",
                    ),
                    mandatory=True,
                )
                published += 1
                total_bytes += uploaded["bytes"]
                total_rows += uploaded["rows"]

                if published % 25 == 0 or published == args.count:
                    log_event(
                        "producer_progress",
                        published=published,
                        total=args.count,
                        total_bytes=total_bytes,
                        total_rows=total_rows,
                    )
    finally:
        if conn.is_open:
            conn.close()

    elapsed = round(time.monotonic() - start_time, 2)
    log_event(
        "producer_completed",
        published=published,
        total_bytes=total_bytes,
        total_rows=total_rows,
        elapsed_seconds=elapsed,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
