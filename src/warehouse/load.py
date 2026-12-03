"""Load one or more completed Gold dates into the local PostgreSQL star schema."""
import argparse
from datetime import date, timedelta
import fcntl
import hashlib
import json
import math
import os
from pathlib import Path
import re
from tempfile import TemporaryDirectory

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from pyspark.sql import functions as F

from src.transformations.frames import MEASURES
from src.transformations.storage import Store, session

SQL = Path("/project/sql")
COLUMNS = ["activity_date", "cell_id", "event_time_utc", "observation_count"]
for measure in MEASURES:
    COLUMNS.extend([measure, measure + "_coverage"])


def copy_snapshot(conn, frame):
    """Spark serializes the selected partition locally; COPY streams bounded chunks."""
    with TemporaryDirectory() as work:
        path = Path(work) / "gold"
        (frame.select(*COLUMNS).write.option("timestampFormat", "yyyy-MM-dd'T'HH:mm:ssXXX")
         .option("timeZone", "UTC").csv(path.as_uri()))
        with conn.cursor() as cur, cur.copy(
            f"COPY stage_gold ({', '.join(COLUMNS)}) FROM STDIN WITH (FORMAT csv)"
        ) as copy:
            for part in sorted(path.glob("part-*.csv")):
                with part.open("rb") as stream:
                    for block in iter(lambda: stream.read(1024 * 1024), b""):
                        copy.write(block)


def reconcile(conn, day, receipt):
    metrics = ["count(*) AS fact_rows", "coalesce(sum(observation_count),0)::bigint AS observations"]
    for m in MEASURES:
        metrics.extend([f"sum({m}) AS {m}", f"coalesce(sum({m}_coverage),0)::bigint AS {m}_coverage"])
    result = conn.execute(
        f"SELECT {', '.join(metrics)} FROM warehouse.fact_network_activity f "
        "JOIN warehouse.dim_date d USING (date_key) WHERE d.calendar_date = %s", (day,)
    ).fetchone()
    if (result["fact_rows"], result["observations"]) != (receipt["gold_rows"], receipt["silver_rows"]):
        raise ValueError("warehouse row or observation count differs from Gold")
    for m in MEASURES:
        a, b = result[m], receipt["totals"][m]
        if (result[m + "_coverage"] != receipt["coverage"][m] or (a is None) != (b is None)
                or (a is not None and not math.isclose(a, b, rel_tol=1e-9, abs_tol=1e-10))):
            raise ValueError(f"warehouse reconciliation failed for {m}")
    return result


def load_day(conn, store, root, target, day, refresh):
    receipt = store.read_json(f"{root}/receipts/{day}/gold.json")
    if receipt["source_date"] != str(day) or receipt["stage"] != "gold":
        raise ValueError("expected a completed Gold receipt for the selected date")
    fingerprint = hashlib.sha256(json.dumps(receipt, sort_keys=True).encode()).hexdigest()
    with conn.transaction():
        conn.execute("SELECT pg_advisory_xact_lock(40204, %s)", (day.toordinal(),))
        prior = conn.execute("SELECT gold_target, receipt_sha256 FROM warehouse.load_receipt "
                             "WHERE calendar_date = %s", (day,)).fetchone()
        if prior and prior["gold_target"] == target and prior["receipt_sha256"] == fingerprint and not refresh:
            print(f"SKIPPED warehouse {day}: Gold receipt already loaded", flush=True)
            return
        path = root + "/gold"
        version = store.spark.sql(f"DESCRIBE HISTORY delta.`{path}` LIMIT 1").first().version
        frame = (store.spark.read.format("delta").option("versionAsOf", version).load(path)
                 .where(F.col("activity_date") == F.lit(day)))
        conn.execute((SQL / "transformations/stage.sql").read_text())
        copy_snapshot(conn, frame)
        stage = conn.execute("SELECT count(*) AS n, count(*) FILTER (WHERE activity_date <> %s) AS wrong_day "
                             "FROM stage_gold", (day,)).fetchone()
        if stage["n"] != receipt["gold_rows"] or stage["wrong_day"]:
            raise ValueError("staged rows differ from the expected Gold partition")
        conn.execute("ANALYZE stage_gold")
        with psycopg.ClientCursor(conn) as cur:
            cur.execute((SQL / "transformations/load_day.sql").read_text(), {"day": day})
        result = reconcile(conn, day, receipt)
        conn.execute("""
            INSERT INTO warehouse.load_receipt
                (calendar_date, gold_target, delta_version, receipt_sha256, fact_rows, observations, reconciliation)
            VALUES (%s,%s,%s,%s,%s,%s,%s)
            ON CONFLICT (calendar_date) DO UPDATE SET
                gold_target=excluded.gold_target, delta_version=excluded.delta_version,
                receipt_sha256=excluded.receipt_sha256, fact_rows=excluded.fact_rows,
                observations=excluded.observations, reconciliation=excluded.reconciliation,
                loaded_at=clock_timestamp()
        """, (day, target, version, fingerprint, result["fact_rows"], result["observations"], Jsonb(result)))
    print(f"COMPLETE warehouse {day} Delta v{version}: {json.dumps(result)}", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start", type=date.fromisoformat, required=True)
    parser.add_argument("--end", type=date.fromisoformat)
    parser.add_argument("--target", default="main")
    parser.add_argument("--refresh", action="store_true", help="reload and reconcile an already loaded date")
    args = parser.parse_args()
    end = args.end or args.start
    if end < args.start or not re.fullmatch("[a-z][a-z0-9-]{0,47}", args.target):
        parser.error("use an inclusive date range and a valid lakehouse target")
    with open("/project/locks/" + args.target + ".lock", "a") as lock:
        fcntl.flock(lock, fcntl.LOCK_SH)
        spark = session()
        try:
            store = Store(spark, "s3a://" + os.environ["TELECOMPULSE_BUCKET"])
            with psycopg.connect(autocommit=True, row_factory=dict_row) as conn:
                with conn.transaction():
                    conn.execute("SELECT pg_advisory_xact_lock(40204, 0)")
                    conn.execute((SQL / "ddl/warehouse.sql").read_text())
                day = args.start
                while day <= end:
                    load_day(conn, store, f"{store.base}/lakehouse/{args.target}", args.target, day, args.refresh)
                    day += timedelta(days=1)
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
