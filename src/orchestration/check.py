"""Read published receipts, validate source files, and reconcile live warehouse facts."""

import argparse
from contextlib import closing
from datetime import date
import hashlib
import json
import os

from src.ingestion.batch import connect, manifest_key, verify_object
from src.inspection import CATALOG, ROOT
from src.warehouse.reconciliation import reconcile


def check(stage, day):
    import psycopg
    from psycopg.rows import dict_row

    filename = f"sms-call-internet-mi-{day}.txt"
    catalog = json.loads(CATALOG.read_text())["files"]
    if filename not in catalog:
        raise ValueError(f"no catalog entry for {day}")
    entry = catalog[filename]
    md5 = entry["md5"]
    if stage == "source":
        source = ROOT / "data/raw" / filename
        if source.stat().st_size != entry["bytes"]:
            raise ValueError(f"wrong file size: {filename}")
        with source.open("rb") as stream:
            if hashlib.file_digest(stream, "md5").hexdigest() != md5:
                raise ValueError(f"wrong source checksum: {filename}")
        return {"date": str(day), "verified_bytes": entry["bytes"]}

    client = connect()
    bucket = os.getenv("TELECOMPULSE_BUCKET", "telecompulse")

    def read(key):
        with closing(client.get_object(Bucket=bucket, Key=key)["Body"]) as body:
            return json.loads(body.read())

    bronze = read(manifest_key(day, md5))
    if (bronze["status"], bronze["source_date"], bronze["source_md5"]) != ("complete", str(day), md5):
        raise ValueError("Bronze manifest identity mismatch")
    if (
        bronze["source_rows"] != bronze["valid_rows"] + bronze["rejected_rows"]
        or bronze["valid_rows"] != bronze["distinct_valid_rows"] + bronze["duplicate_valid_rows"]
    ):
        raise ValueError("Bronze record counts do not reconcile")
    verify_object(client.head_object(Bucket=bucket, Key=bronze["object_key"]), entry)
    if stage == "bronze":
        return {"source_rows": bronze["source_rows"], "rejected_rows": bronze["rejected_rows"]}
    prefix = f"lakehouse/main/receipts/{day}"
    silver = read(prefix + "/silver.json")
    if (
        silver["stage"] != "silver"
        or silver["source_md5"] != md5
        or silver["source_date"] != str(day)
        or silver["silver_rows"] + silver["quarantined_rows"] + silver["duplicate_rows_removed"]
        != bronze["source_rows"]
    ):
        raise ValueError("Bronze/Silver reconciliation failed")
    if stage == "silver":
        return silver
    gold = read(prefix + "/gold.json")
    if (
        gold["stage"] != "gold"
        or gold["source_md5"] != md5
        or gold["source_date"] != str(day)
        or gold["silver_rows"] != silver["silver_rows"]
    ):
        raise ValueError("Silver/Gold reconciliation failed")
    if stage == "gold":
        return gold
    expected = hashlib.sha256(json.dumps(gold, sort_keys=True).encode()).hexdigest()
    with psycopg.connect(row_factory=dict_row) as conn:
        conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        loaded = conn.execute("SELECT * FROM warehouse.load_receipt WHERE calendar_date=%s", (day,)).fetchone()
        if not loaded or (loaded["gold_target"], loaded["receipt_sha256"]) != ("main", expected):
            raise ValueError("warehouse receipt does not identify this Gold partition")
        if stage == "warehouse":
            return {"delta_version": loaded["delta_version"], "fact_rows": loaded["fact_rows"]}
        return reconcile(conn, day, gold)


def inspect_day_stages(day: date, target: str = "main", client=None, conn=None, bucket: str | None = None) -> dict:
    """Inspect all batch stages for one historical day without raising on missing artifacts."""
    catalog = json.loads(CATALOG.read_text(encoding="utf-8"))["files"]
    filename = f"sms-call-internet-mi-{day}.txt"
    summary: dict = {
        "date": str(day),
        "status": "failed",
        "failed_stage": None,
        "error": None,
        "accepted_rows": 0,
        "rejected_rows": 0,
        "duplicate_rows": 0,
        "fact_rows": 0,
        "observations": 0,
        "duration_seconds": 0.0,
        "warehouse_loaded_at_utc": None,
    }
    if filename not in catalog:
        summary["failed_stage"] = "catalog"
        summary["error"] = f"no catalog entry for {day}"
        return summary

    entry = catalog[filename]
    md5 = entry["md5"]
    client = client or connect()
    bucket = bucket or os.getenv("TELECOMPULSE_BUCKET", "telecompulse")

    def read_json_key(key: str) -> dict:
        with closing(client.get_object(Bucket=bucket, Key=key)["Body"]) as body:
            return json.loads(body.read())

    duration = 0.0
    try:
        bronze = read_json_key(manifest_key(day, md5))
        if (bronze["status"], bronze["source_date"], bronze["source_md5"]) != ("complete", str(day), md5):
            raise ValueError("Bronze manifest identity mismatch")
        if (
            bronze["source_rows"] != bronze["valid_rows"] + bronze["rejected_rows"]
            or bronze["valid_rows"] != bronze["distinct_valid_rows"] + bronze["duplicate_valid_rows"]
        ):
            raise ValueError("Bronze record counts do not reconcile")
        verify_object(client.head_object(Bucket=bucket, Key=bronze["object_key"]), entry)
        summary["accepted_rows"] = int(bronze["valid_rows"])
        summary["rejected_rows"] = int(bronze["rejected_rows"])
        summary["duplicate_rows"] = int(bronze["duplicate_valid_rows"])
        duration += float(bronze.get("scan_seconds") or 0.0)
    except Exception as exc:
        summary["failed_stage"] = "bronze"
        summary["error"] = str(exc)
        return summary

    prefix = f"lakehouse/{target}/receipts/{day}"
    try:
        silver = read_json_key(prefix + "/silver.json")
        if (
            silver["stage"] != "silver"
            or silver["source_md5"] != md5
            or silver["source_date"] != str(day)
            or silver["silver_rows"] + silver["quarantined_rows"] + silver["duplicate_rows_removed"]
            != bronze["source_rows"]
        ):
            raise ValueError("Bronze/Silver reconciliation failed")
        summary["accepted_rows"] = int(silver["silver_rows"])
        summary["rejected_rows"] = int(silver["quarantined_rows"])
        summary["duplicate_rows"] = int(silver["duplicate_rows_removed"])
        duration += float(silver.get("elapsed_seconds") or 0.0)
    except Exception as exc:
        summary["failed_stage"] = "silver"
        summary["error"] = str(exc)
        summary["duration_seconds"] = round(duration, 3)
        return summary

    try:
        gold = read_json_key(prefix + "/gold.json")
        if gold["stage"] != "gold" or gold["source_md5"] != md5 or gold["source_date"] != str(day):
            raise ValueError("Gold receipt identity mismatch")
        if gold["silver_rows"] != silver["silver_rows"]:
            raise ValueError("Silver/Gold reconciliation failed")
        duration += float(gold.get("elapsed_seconds") or 0.0)
    except Exception as exc:
        summary["failed_stage"] = "gold"
        summary["error"] = str(exc)
        summary["duration_seconds"] = round(duration, 3)
        return summary

    summary["duration_seconds"] = round(duration, 3)
    expected = hashlib.sha256(json.dumps(gold, sort_keys=True).encode()).hexdigest()
    try:
        if conn is None:
            import psycopg
            from psycopg.rows import dict_row

            with psycopg.connect(row_factory=dict_row) as local_conn:
                return _reconcile_warehouse_summary(local_conn, day, target, expected, gold, summary)
        return _reconcile_warehouse_summary(conn, day, target, expected, gold, summary)
    except Exception as exc:
        summary["failed_stage"] = "warehouse"
        summary["error"] = str(exc)
        return summary


def _reconcile_warehouse_summary(conn, day: date, target: str, expected_sha: str, gold: dict, summary: dict) -> dict:
    conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
    loaded = conn.execute("SELECT * FROM warehouse.load_receipt WHERE calendar_date=%s", (day,)).fetchone()
    if not loaded or (loaded["gold_target"], loaded["receipt_sha256"]) != (target, expected_sha):
        raise ValueError("warehouse receipt does not identify this Gold partition")
    wh = reconcile(conn, day, gold)
    loaded_at = loaded.get("loaded_at")
    summary["fact_rows"] = int(wh["fact_rows"])
    summary["observations"] = int(wh["observations"])
    summary["warehouse_loaded_at_utc"] = loaded_at.isoformat() if hasattr(loaded_at, "isoformat") else str(loaded_at)
    summary["status"] = "complete"
    return summary


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("stage", choices=["source", "bronze", "silver", "gold", "warehouse", "quality"])
    parser.add_argument("day", type=date.fromisoformat)
    args = parser.parse_args()
    print(json.dumps(check(args.stage, args.day)), flush=True)
