"""Read published receipts, validate source files and reconcile live warehouse facts."""
import argparse
from contextlib import closing
from datetime import date
import hashlib
import json
import os

import psycopg
from psycopg.rows import dict_row

from src.ingestion.batch import connect, manifest_key, verify_object
from src.inspection import ROOT, CATALOG
from src.warehouse.reconciliation import reconcile


def check(stage, day):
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
    if (bronze["source_rows"] != bronze["valid_rows"] + bronze["rejected_rows"]
            or bronze["valid_rows"] != bronze["distinct_valid_rows"] + bronze["duplicate_valid_rows"]):
        raise ValueError("Bronze record counts do not reconcile")
    verify_object(client.head_object(Bucket=bucket, Key=bronze["object_key"]), entry)
    if stage == "bronze":
        return {"source_rows": bronze["source_rows"], "rejected_rows": bronze["rejected_rows"]}
    prefix = f"lakehouse/main/receipts/{day}"
    silver = read(prefix + "/silver.json")
    if (silver["stage"] != "silver" or silver["source_md5"] != md5 or silver["source_date"] != str(day)
            or silver["silver_rows"] + silver["quarantined_rows"] + silver["duplicate_rows_removed"]
            != bronze["source_rows"]):
        raise ValueError("Bronze/Silver reconciliation failed")
    if stage == "silver":
        return silver
    gold = read(prefix + "/gold.json")
    if (gold["stage"] != "gold" or gold["source_md5"] != md5 or gold["source_date"] != str(day)
            or gold["silver_rows"] != silver["silver_rows"]):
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


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("stage", choices=["source", "bronze", "silver", "gold", "warehouse", "quality"])
    parser.add_argument("day", type=date.fromisoformat)
    args = parser.parse_args()
    print(json.dumps(check(args.stage, args.day)), flush=True)
