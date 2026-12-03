"""Streaming event envelope creation and schema validation aligned with Silver rules."""

from datetime import date, datetime, time, timedelta, timezone
import json
import math
import re
from zoneinfo import ZoneInfo

from src.columns import MEASURES
from src.inspection import FIELDS

MILAN_TZ = ZoneInfo("Europe/Rome")
MD5_RE = re.compile(r"^[0-9a-f]{32}$")
REQUIRED_ENVELOPE = ("source_date", "source_md5", "line_number", "produced_at_utc", "raw_line")


def _milan_day_bounds_ms(day: date) -> tuple[int, int]:
    start = int(datetime.combine(day, time.min, tzinfo=MILAN_TZ).timestamp()) * 1000
    end = int(datetime.combine(day + timedelta(days=1), time.min, tzinfo=MILAN_TZ).timestamp()) * 1000
    return start, end


def build_envelope(
    raw_line_bytes: bytes,
    source_date: date | str,
    source_md5: str,
    line_number: int,
    produced_at_utc: str | None = None,
) -> dict:
    """Build a JSON-serializable Kafka envelope preserving historical and processing times."""
    raw_line = raw_line_bytes.rstrip(b"\r\n").decode("ascii", errors="replace")
    parts = raw_line.split("\t")
    cell_id = int(parts[0]) if len(parts) >= 1 and parts[0].isdecimal() else None
    interval_ms = int(parts[1]) if len(parts) >= 2 and parts[1].isdecimal() else None
    event_time_utc = None
    if interval_ms is not None and interval_ms > 0:
        event_time_utc = datetime.fromtimestamp(interval_ms / 1000.0, tz=timezone.utc).isoformat()
    country_code = parts[2] if len(parts) >= 3 and parts[2] else None
    return {
        "schema_version": 1,
        "event_id": f"{source_md5}:{line_number}",
        "source_date": str(source_date),
        "source_md5": source_md5,
        "line_number": int(line_number),
        "cell_id": cell_id,
        "interval_start_ms": interval_ms,
        "event_time_utc": event_time_utc,
        "country_code": country_code,
        "produced_at_utc": produced_at_utc or datetime.now(timezone.utc).isoformat(),
        "raw_line": raw_line,
    }


def _reject(payload: dict | None, raw_text: str, reason: str, consumed_at: str) -> tuple[bool, dict, str]:
    info = payload if isinstance(payload, dict) else {}
    return (
        False,
        {
            "reason": reason,
            "event_id": info.get("event_id"),
            "source_date": info.get("source_date"),
            "source_md5": info.get("source_md5"),
            "line_number": info.get("line_number"),
            "produced_at_utc": info.get("produced_at_utc"),
            "consumed_at_utc": consumed_at,
            "raw_payload": raw_text,
        },
        reason,
    )


def validate_envelope(
    payload_bytes: bytes,
    expected_date: date | None = None,
    consumed_at_utc: str | None = None,
) -> tuple[bool, dict, str | None]:
    """Validate a Kafka payload envelope and its Milan observation line."""
    consumed_at = consumed_at_utc or datetime.now(timezone.utc).isoformat()
    try:
        raw_text = payload_bytes.decode("utf-8")
        payload = json.loads(raw_text)
    except (UnicodeDecodeError, json.JSONDecodeError):
        return _reject(None, payload_bytes.decode("utf-8", errors="replace"), "invalid_json", consumed_at)

    if not isinstance(payload, dict):
        return _reject(None, raw_text, "envelope_not_object", consumed_at)
    for field in REQUIRED_ENVELOPE:
        if field not in payload or payload[field] is None:
            return _reject(payload, raw_text, f"missing_{field}", consumed_at)

    source_md5 = payload["source_md5"]
    if not isinstance(source_md5, str) or not MD5_RE.fullmatch(source_md5):
        return _reject(payload, raw_text, "invalid_source_md5", consumed_at)

    line_number = payload["line_number"]
    if isinstance(line_number, bool) or not isinstance(line_number, int) or line_number <= 0:
        return _reject(payload, raw_text, "invalid_line_number", consumed_at)

    try:
        day = date.fromisoformat(str(payload["source_date"]))
    except ValueError:
        return _reject(payload, raw_text, "invalid_source_date", consumed_at)
    if expected_date is not None and day != expected_date:
        return _reject(payload, raw_text, "unexpected_source_date", consumed_at)

    try:
        datetime.fromisoformat(str(payload["produced_at_utc"]))
    except ValueError:
        return _reject(payload, raw_text, "invalid_produced_at_utc", consumed_at)

    raw_line = payload["raw_line"]
    if not isinstance(raw_line, str):
        return _reject(payload, raw_text, "invalid_raw_line", consumed_at)

    fields = raw_line.split("\t")
    if len(fields) != len(FIELDS):
        return _reject(payload, raw_text, "field_count", consumed_at)

    raw_cell, raw_ts, country = fields[:3]
    if not raw_cell.isdecimal() or not (1 <= (cell_id := int(raw_cell)) <= 10000):
        return _reject(payload, raw_text, "cell_id", consumed_at)
    if payload.get("cell_id") is not None and payload.get("cell_id") != cell_id:
        return _reject(payload, raw_text, "cell_id_mismatch", consumed_at)

    start_ms, end_ms = _milan_day_bounds_ms(day)
    if (
        not raw_ts.isdecimal()
        or (interval_ms := int(raw_ts)) <= 0
        or interval_ms % 600000 != 0
        or not (start_ms <= interval_ms < end_ms)
    ):
        return _reject(payload, raw_text, "interval_start_ms", consumed_at)
    if payload.get("interval_start_ms") is not None and payload.get("interval_start_ms") != interval_ms:
        return _reject(payload, raw_text, "interval_start_ms_mismatch", consumed_at)

    if not country.isdecimal():
        return _reject(payload, raw_text, "country_code", consumed_at)

    parsed_measures: dict[str, float | None] = {}
    for name, raw_val in zip(MEASURES, fields[3:], strict=True):
        if raw_val == "":
            parsed_measures[name] = None
            continue
        try:
            value = float(raw_val)
        except ValueError:
            return _reject(payload, raw_text, name, consumed_at)
        if not math.isfinite(value) or value < 0:
            return _reject(payload, raw_text, name, consumed_at)
        parsed_measures[name] = value

    event_time_utc = datetime.fromtimestamp(interval_ms / 1000.0, tz=timezone.utc).isoformat()
    accepted = {
        "schema_version": 1,
        "event_id": f"{source_md5}:{line_number}",
        "source_date": str(day),
        "source_md5": source_md5,
        "line_number": line_number,
        "cell_id": cell_id,
        "interval_start_ms": interval_ms,
        "event_time_utc": event_time_utc,
        "country_code": country,
        **parsed_measures,
        "produced_at_utc": str(payload["produced_at_utc"]),
        "consumed_at_utc": consumed_at,
        "raw_line": raw_line,
    }
    return True, accepted, None
