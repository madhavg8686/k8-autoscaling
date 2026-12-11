#!/usr/bin/env python3
"""Queue-driven ETL worker consuming RabbitMQ jobs, transforming MinIO CSVs, and loading Postgres."""

import csv
from datetime import datetime, timezone
import io
import json
import os
import signal
import socket
import sys
import time

import boto3
from botocore.config import Config as BotoConfig
import pika
from pika.exceptions import AMQPConnectionError, ChannelClosedByBroker, StreamLostError
import psycopg2
from psycopg2 import OperationalError as PgOperationalError
from psycopg2.extras import execute_values


class NonRetryablePayloadError(ValueError):
    """Raised when a message payload cannot be parsed or lacks required fields."""


class WorkerState:
    def __init__(self) -> None:
        self.shutdown_requested = False


def log_event(event: str, **fields: object) -> None:
    payload = {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "level": fields.pop("level", "INFO"),
        "component": "worker",
        "pod_name": os.getenv("HOSTNAME", socket.gethostname()),
        "event": event,
        **fields,
    }
    print(json.dumps(payload), flush=True)


def build_s3_client():
    return boto3.client(
        "s3",
        endpoint_url=os.environ["MINIO_ENDPOINT"],
        aws_access_key_id=os.environ["MINIO_ACCESS_KEY"],
        aws_secret_access_key=os.environ["MINIO_SECRET_KEY"],
        region_name=os.getenv("MINIO_REGION", "us-east-1"),
        config=BotoConfig(
            signature_version="s3v4",
            s3={"addressing_style": "path"},
            connect_timeout=10,
            read_timeout=30,
        ),
    )


def connect_postgres():
    conn = psycopg2.connect(
        host=os.environ["POSTGRES_HOST"],
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        connect_timeout=10,
    )
    conn.autocommit = False
    return conn


def ensure_postgres(pg_conn):
    if pg_conn is None or pg_conn.closed:
        return connect_postgres()
    try:
        with pg_conn.cursor() as cur:
            cur.execute("SELECT 1")
        pg_conn.rollback()
        return pg_conn
    except PgOperationalError:
        try:
            pg_conn.close()
        except Exception:  # noqa: BLE001
            pass
        return connect_postgres()


def connect_rabbitmq(queue: str, dlq: str):
    credentials = pika.PlainCredentials(
        os.environ["RABBITMQ_USER"],
        os.environ["RABBITMQ_PASS"],
    )
    params = pika.ConnectionParameters(
        host=os.environ["RABBITMQ_HOST"],
        port=int(os.getenv("RABBITMQ_PORT", "5672")),
        virtual_host=os.getenv("RABBITMQ_VHOST", "/"),
        credentials=credentials,
        heartbeat=60,
        blocked_connection_timeout=30,
        socket_timeout=10,
    )
    conn = pika.BlockingConnection(params)
    ch = conn.channel()
    ch.queue_declare(queue=queue, durable=True)
    ch.queue_declare(queue=dlq, durable=True)
    ch.basic_qos(prefetch_count=1)
    ch.confirm_delivery()
    return conn, ch


def sleep_with_heartbeats(rmq_conn: pika.BlockingConnection, duration_sec: float) -> None:
    """Sleep in short slices via BlockingConnection.sleep so AMQP heartbeats stay healthy."""
    if duration_sec <= 0:
        return
    remaining = duration_sec
    while remaining > 0:
        step = min(1.0, remaining)
        rmq_conn.sleep(step)
        remaining -= step


def parse_and_transform_csv(file_id: str, raw_bytes: bytes) -> list[tuple]:
    """Parse CSV bytes and normalize each row into DB-ready tuples."""
    text = raw_bytes.decode("utf-8")
    reader = csv.DictReader(io.StringIO(text))
    required_cols = {
        "transaction_id",
        "customer_id",
        "region",
        "category",
        "amount",
        "currency",
        "status",
        "event_ts",
    }
    if not reader.fieldnames or not required_cols.issubset(set(reader.fieldnames)):
        raise ValueError(f"Missing required CSV columns; got {reader.fieldnames}")

    rows: list[tuple] = []
    for idx, raw in enumerate(reader, start=1):
        tx_id = (raw.get("transaction_id") or "").strip()
        cust_id = (raw.get("customer_id") or "").strip().lower()
        region = (raw.get("region") or "").strip().upper()
        category = (raw.get("category") or "").strip().lower()
        currency = (raw.get("currency") or "").strip().upper()
        status = (raw.get("status") or "").strip().lower()
        amount_str = (raw.get("amount") or "").strip()
        ts_str = (raw.get("event_ts") or "").strip()

        if not tx_id or not cust_id or not region or not category or not currency or not status:
            raise ValueError(f"Row {idx} contains empty required field")

        amount = round(float(amount_str), 2)
        if amount < 0:
            raise ValueError(f"Row {idx} has negative amount: {amount}")

        parsed_ts = datetime.fromisoformat(ts_str.replace("Z", "+00:00"))
        if parsed_ts.tzinfo is None:
            parsed_ts = parsed_ts.replace(tzinfo=timezone.utc)

        rows.append(
            (
                file_id,
                idx,
                tx_id,
                cust_id,
                region,
                category,
                amount,
                currency,
                status,
                parsed_ts,
            )
        )

    return rows


def load_to_postgres(
    pg_conn,
    file_id: str,
    file_key: str,
    pod_name: str,
    start_ts: datetime,
    end_ts: datetime,
    rows: list[tuple],
) -> bool:
    """Persist processed_files and etl_records atomically and idempotently.

    Returns True if rows were inserted, False if file_id already existed.
    """
    with pg_conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO processed_files (file_id, file_key, pod_name, start_ts, end_ts, row_count, status)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (file_id) DO NOTHING
            RETURNING file_id
            """,
            (file_id, file_key, pod_name, start_ts, end_ts, len(rows), "completed"),
        )
        inserted = cur.fetchone() is not None
        if inserted and rows:
            execute_values(
                cur,
                """
                INSERT INTO etl_records (
                    file_id, row_number, transaction_id, customer_id,
                    region, category, amount, currency, status, event_ts
                ) VALUES %s
                ON CONFLICT (file_id, row_number) DO NOTHING
                """,
                rows,
                page_size=500,
            )
    pg_conn.commit()
    return inserted


def parse_message_payload(body: bytes) -> dict:
    try:
        payload = json.loads(body.decode("utf-8"))
    except Exception as exc:  # noqa: BLE001
        raise NonRetryablePayloadError(f"Invalid JSON payload: {exc}") from exc

    if not isinstance(payload, dict):
        raise NonRetryablePayloadError("Message payload must be a JSON object")

    for field in ("file_id", "bucket", "key"):
        if not payload.get(field) or not isinstance(payload[field], str):
            raise NonRetryablePayloadError(f"Missing or invalid field: {field}")

    return payload


def publish_with_confirm(
    channel,
    routing_key: str,
    body: bytes,
    headers: dict,
) -> None:
    channel.basic_publish(
        exchange="",
        routing_key=routing_key,
        body=body,
        properties=pika.BasicProperties(
            delivery_mode=pika.DeliveryMode.Persistent,
            content_type="application/json",
            headers=headers,
        ),
        mandatory=True,
    )


def handle_failure(
    channel,
    method,
    properties,
    body: bytes,
    queue: str,
    dlq: str,
    max_retries: int,
    exc: Exception,
    file_id: str | None,
    file_key: str | None,
    start_ts: datetime,
) -> None:
    headers = dict(properties.headers or {})
    retry_count = int(headers.get("x-retry-count", 0))
    pod_name = os.getenv("HOSTNAME", socket.gethostname())
    err_summary = f"{type(exc).__name__}: {exc}"[:300]

    if isinstance(exc, NonRetryablePayloadError) or retry_count >= max_retries:
        dlq_headers = {
            **headers,
            "x-retry-count": retry_count,
            "x-error": err_summary,
            "x-failed-at": datetime.now(timezone.utc).isoformat(),
            "x-pod-name": pod_name,
        }
        publish_with_confirm(channel, dlq, body, dlq_headers)
        channel.basic_ack(delivery_tag=method.delivery_tag)
        log_event(
            "job_routed_to_dlq",
            level="ERROR",
            file_id=file_id or "unknown",
            file_key=file_key or "unknown",
            start_ts=start_ts.isoformat(),
            end_ts=datetime.now(timezone.utc).isoformat(),
            retry_count=retry_count,
            status="dlq",
            error=err_summary,
        )
    else:
        next_retry = retry_count + 1
        retry_headers = {
            **headers,
            "x-retry-count": next_retry,
            "x-last-error": err_summary,
            "x-last-pod": pod_name,
        }
        publish_with_confirm(channel, queue, body, retry_headers)
        channel.basic_ack(delivery_tag=method.delivery_tag)
        log_event(
            "job_requeued_for_retry",
            level="WARNING",
            file_id=file_id or "unknown",
            file_key=file_key or "unknown",
            start_ts=start_ts.isoformat(),
            end_ts=datetime.now(timezone.utc).isoformat(),
            retry_count=next_retry,
            max_retries=max_retries,
            status="retrying",
            error=err_summary,
        )


def main() -> int:
    queue = os.getenv("RABBITMQ_QUEUE", "etl.jobs")
    dlq = os.getenv("RABBITMQ_DLQ", "etl.dlq")
    process_seconds = float(os.getenv("PROCESS_SECONDS", "15"))
    max_retries = int(os.getenv("MAX_RETRIES", "3"))
    pod_name = os.getenv("HOSTNAME", socket.gethostname())

    state = WorkerState()

    def on_signal(signum: int, _frame) -> None:
        sig_name = signal.Signals(signum).name
        if not state.shutdown_requested:
            state.shutdown_requested = True
            log_event("shutdown_signal_received", signal=sig_name)

    signal.signal(signal.SIGTERM, on_signal)
    signal.signal(signal.SIGINT, on_signal)

    s3 = build_s3_client()
    pg_conn = None
    rmq_conn = None

    log_event(
        "worker_starting",
        queue=queue,
        dlq=dlq,
        process_seconds=process_seconds,
        max_retries=max_retries,
    )

    try:
        while not state.shutdown_requested:
            try:
                pg_conn = ensure_postgres(pg_conn)
                rmq_conn, channel = connect_rabbitmq(queue, dlq)
                log_event("worker_ready", queue=queue)

                for method, properties, body in channel.consume(queue=queue, inactivity_timeout=1.0):
                    if method is None:
                        if state.shutdown_requested:
                            break
                        continue

                    start_ts = datetime.now(timezone.utc)
                    mono_start = time.monotonic()
                    file_id = None
                    file_key = None

                    try:
                        payload = parse_message_payload(body)
                        file_id = payload["file_id"]
                        bucket = payload["bucket"]
                        file_key = payload["key"]

                        log_event(
                            "job_started",
                            file_id=file_id,
                            file_key=file_key,
                            bucket=bucket,
                            start_ts=start_ts.isoformat(),
                            status="processing",
                        )

                        # Extract
                        obj = s3.get_object(Bucket=bucket, Key=file_key)
                        raw_bytes = obj["Body"].read()

                        # Transform
                        rows = parse_and_transform_csv(file_id, raw_bytes)
                        sleep_with_heartbeats(rmq_conn, process_seconds)

                        # Load (idempotent transaction)
                        end_ts = datetime.now(timezone.utc)
                        pg_conn = ensure_postgres(pg_conn)
                        inserted = load_to_postgres(
                            pg_conn=pg_conn,
                            file_id=file_id,
                            file_key=file_key,
                            pod_name=pod_name,
                            start_ts=start_ts,
                            end_ts=end_ts,
                            rows=rows,
                        )

                        # Ack only after Postgres commit succeeds
                        channel.basic_ack(delivery_tag=method.delivery_tag)

                        duration_sec = round(time.monotonic() - mono_start, 3)
                        log_event(
                            "job_completed",
                            file_id=file_id,
                            file_key=file_key,
                            start_ts=start_ts.isoformat(),
                            end_ts=end_ts.isoformat(),
                            duration_sec=duration_sec,
                            row_count=len(rows),
                            duplicate_skipped=not inserted,
                            status="completed" if inserted else "duplicate_skipped",
                        )
                    except Exception as exc:  # noqa: BLE001
                        if pg_conn is not None and not pg_conn.closed:
                            try:
                                pg_conn.rollback()
                            except Exception:  # noqa: BLE001
                                pass
                        handle_failure(
                            channel=channel,
                            method=method,
                            properties=properties,
                            body=body,
                            queue=queue,
                            dlq=dlq,
                            max_retries=max_retries,
                            exc=exc,
                            file_id=file_id,
                            file_key=file_key,
                            start_ts=start_ts,
                        )

                    if state.shutdown_requested:
                        break

                if channel.is_open:
                    channel.cancel()
                if rmq_conn and rmq_conn.is_open:
                    rmq_conn.close()
                rmq_conn = None

            except (AMQPConnectionError, ChannelClosedByBroker, StreamLostError, PgOperationalError, OSError) as exc:
                if state.shutdown_requested:
                    break
                log_event("connection_lost_retrying", level="WARNING", error=str(exc))
                if rmq_conn and rmq_conn.is_open:
                    try:
                        rmq_conn.close()
                    except Exception:  # noqa: BLE001
                        pass
                rmq_conn = None
                time.sleep(3)
    finally:
        if rmq_conn and rmq_conn.is_open:
            try:
                rmq_conn.close()
            except Exception:  # noqa: BLE001
                pass
        if pg_conn and not pg_conn.closed:
            try:
                pg_conn.close()
            except Exception:  # noqa: BLE001
                pass
        log_event("worker_stopped")

    return 0


if __name__ == "__main__":
    sys.exit(main())
