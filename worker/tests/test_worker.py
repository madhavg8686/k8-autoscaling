import json
import sys
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import worker  # noqa: E402

HEADER = "transaction_id,customer_id,region,category,amount,currency,status,event_ts"
NOW = datetime(2026, 1, 1, tzinfo=timezone.utc)


def make_csv(*rows):
    return "\n".join([HEADER, *rows]).encode()


def fail(exc, retries):
    channel = MagicMock()
    worker.handle_failure(
        channel, SimpleNamespace(delivery_tag=7), SimpleNamespace(headers={"x-retry-count": retries}),
        b"{}", "jobs", "dlq", 3, exc, "f1", "a.csv", NOW,
    )
    channel.basic_ack.assert_called_once_with(delivery_tag=7)
    return channel.basic_publish.call_args.kwargs


def test_rows_are_normalised():
    row = worker.parse_and_transform_csv(
        "f1", make_csv("tx-1, CUST-9 ,eu, Travel ,10.456,usd,COMPLETED,2026-01-01T00:00:00Z")
    )[0]
    assert row == ("f1", 1, "tx-1", "cust-9", "EU", "travel", 10.46, "USD", "completed", NOW)


def test_missing_column_is_rejected():
    with pytest.raises(ValueError, match="Missing required CSV columns"):
        worker.parse_and_transform_csv("f1", b"transaction_id,amount\ntx-1,5\n")


def test_negative_amount_is_rejected():
    with pytest.raises(ValueError, match="negative amount"):
        worker.parse_and_transform_csv(
            "f1", make_csv("tx-1,c1,eu,travel,-1,usd,completed,2026-01-01T00:00:00Z")
        )


@pytest.mark.parametrize("body", [b"not json", b"[]", json.dumps({"file_id": "f1"}).encode()])
def test_bad_messages_are_not_retryable(body):
    with pytest.raises(worker.NonRetryablePayloadError):
        worker.parse_message_payload(body)


def test_failure_is_requeued_with_higher_retry_count():
    sent = fail(RuntimeError("boom"), retries=1)
    assert sent["routing_key"] == "jobs"
    assert sent["properties"].headers["x-retry-count"] == 2


def test_last_failure_goes_to_dead_letter_queue():
    assert fail(RuntimeError("boom"), retries=3)["routing_key"] == "dlq"


def test_bad_payload_skips_retries():
    assert fail(worker.NonRetryablePayloadError("bad"), retries=0)["routing_key"] == "dlq"


def test_file_already_loaded_is_not_inserted_again():
    conn = MagicMock()
    conn.cursor.return_value.__enter__.return_value.fetchone.return_value = None
    assert worker.load_to_postgres(conn, "f1", "a.csv", "pod", NOW, NOW, [("row",)]) is False
    conn.commit.assert_called_once()
