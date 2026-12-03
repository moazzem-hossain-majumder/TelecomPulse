"""Unit tests for Kafka replay envelopes, validation, and reconciliation accounting."""
from datetime import date
import hashlib
import json

import pytest

from src.streaming.events import build_envelope, validate_envelope
from src.streaming.producer import replay_file

VALID_LINE = b"5161\t1383260400000\t39\t1.5\t\t0\t2.25\t10.0\n"
DAY = date(2013, 11, 1)
MD5 = "658c49f8e3c7910bd3bb2bafbf62cdce"


def test_envelope_separates_event_and_processing_time():
    env = build_envelope(VALID_LINE, DAY, MD5, 17, produced_at_utc="2026-12-03T10:00:00+00:00")
    assert env["event_id"] == f"{MD5}:17"
    assert env["event_time_utc"] == "2023-10-31T23:00:00+00:00" or env["event_time_utc"].startswith("2013-10-31T23:00:00")
    assert env["produced_at_utc"] == "2026-12-03T10:00:00+00:00"
    assert env["cell_id"] == 5161


def test_validate_envelope_accepts_valid_and_preserves_null_vs_zero():
    env = build_envelope(VALID_LINE, DAY, MD5, 1, produced_at_utc="2026-12-03T10:00:00+00:00")
    ok, record, reason = validate_envelope(json.dumps(env).encode("utf-8"), expected_date=DAY)
    assert ok is True
    assert reason is None
    assert record["sms_in"] == 1.5
    assert record["sms_out"] is None
    assert record["call_in"] == 0.0
    assert record["internet_activity"] == 10.0


@pytest.mark.parametrize(
    "payload,expected_reason",
    [
        (b"not-json", "invalid_json"),
        (b"[]", "envelope_not_object"),
        (json.dumps({"source_date": "2013-11-01"}).encode(), "missing_source_md5"),
        (
            json.dumps(
                build_envelope(b"bad\tline\n", DAY, MD5, 1, produced_at_utc="2026-12-03T10:00:00+00:00")
            ).encode(),
            "field_count",
        ),
        (
            json.dumps(
                build_envelope(
                    VALID_LINE.replace(b"1.5", b"-2"), DAY, MD5, 2, produced_at_utc="2026-12-03T10:00:00+00:00"
                )
            ).encode(),
            "sms_in",
        ),
        (
            json.dumps(
                build_envelope(
                    VALID_LINE.replace(b"1383260400000", b"1383346800000"),
                    DAY,
                    MD5,
                    3,
                    produced_at_utc="2026-12-03T10:00:00+00:00",
                )
            ).encode(),
            "interval_start_ms",
        ),
    ],
)
def test_validate_envelope_rejects_malformed_with_reason(payload, expected_reason):
    ok, record, reason = validate_envelope(payload, expected_date=DAY)
    assert ok is False
    assert reason == expected_reason
    assert record["reason"] == expected_reason


class _FakeProducer:
    def __init__(self):
        self.messages = []

    def produce(self, topic, key=None, value=None, on_delivery=None):
        self.messages.append((topic, key, json.loads(value.decode("utf-8"))))
        if on_delivery:
            on_delivery(None, None)

    def poll(self, _timeout):
        return 0

    def flush(self, _timeout):
        return 0


def test_replay_file_bounds_and_checksum_identity(tmp_path):
    content = VALID_LINE * 3
    source = tmp_path / "sms-call-internet-mi-2013-11-01.txt"
    source.write_bytes(content)
    md5 = hashlib.md5(content).hexdigest()
    prod = _FakeProducer()
    summary = replay_file(prod, source, DAY, md5, "tp.test", rate=0, limit=2, inject_malformed=1)
    assert summary["published_source_events"] == 2
    assert summary["injected_malformed_events"] == 1
    assert summary["published_total"] == 3
    assert [m[2]["line_number"] for m in prod.messages[:2]] == [1, 2]
    assert all(m[2]["source_md5"] == md5 for m in prod.messages)
