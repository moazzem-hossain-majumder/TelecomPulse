"""Compare replayed Bronze streaming subset against batch Silver Delta and warehouse totals."""
import argparse
from datetime import date
import json
import os
from pathlib import Path

import psycopg
from psycopg.rows import dict_row
from pyspark.sql import functions as F

from src.columns import KEY, MEASURES
from src.transformations.storage import Store, read_day, session
from src.warehouse.reconciliation import reconcile as reconcile_warehouse


def compare_streaming_to_silver_and_warehouse(day: date, source_md5: str) -> dict:
    bucket = os.environ["TELECOMPULSE_BUCKET"]
    spark = session()
    try:
        base = f"s3a://{bucket}"
        store = Store(spark, base)
        accepted_glob = f"{base}/bronze/streaming/accepted/date={day}/{source_md5}/*.jsonl"
        stream_raw = spark.read.json(accepted_glob)
        persisted_rows = stream_raw.count()
        deduped = stream_raw.dropDuplicates(["source_md5", "line_number"])
        distinct_events = deduped.count()

        typed = (
            deduped.withColumn("cell_id", F.col("cell_id").cast("int"))
            .withColumn("interval_start_ms", F.col("interval_start_ms").cast("bigint"))
            .withColumn("country_code", F.col("country_code").cast("string"))
        )
        for m in MEASURES:
            col_expr = F.col(m).cast("double") if m in typed.columns else F.lit(None).cast("double")
            typed = typed.withColumn(m, col_expr)

        # Re-aggregate deduplicated streaming events at the Silver observation grain.
        stream_silver = (
            typed.groupBy(*KEY)
            .agg(*[F.first(m).alias(m) for m in MEASURES])
        )
        silver = read_day(spark, f"{base}/lakehouse/main/silver", day)
        subset_silver = silver.join(stream_silver.select(*KEY).distinct(), KEY, "inner")

        joined = stream_silver.alias("st").join(subset_silver.alias("sv"), KEY, "full")
        mismatches = [
            F.col("st.cell_id").isNull() | F.col("sv.cell_id").isNull()
        ]
        for m in MEASURES:
            x, y = F.col("st." + m), F.col("sv." + m)
            tol = F.greatest(F.lit(1e-10), F.greatest(F.abs(x), F.abs(y)) * 1e-9)
            mismatches.append((x.isNull() != y.isNull()) | (F.abs(x - y) > tol))
        from functools import reduce
        from operator import or_
        diff_count = joined.where(reduce(or_, mismatches)).count()
        if diff_count != 0:
            raise ValueError(f"streaming subset differed from batch Silver on {diff_count} keys")

        gold_receipt = store.read_json(f"{base}/lakehouse/main/receipts/{day}/gold.json")
        with psycopg.connect(row_factory=dict_row) as conn:
            conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            wh = reconcile_warehouse(conn, day, gold_receipt)

        return {
            "source_date": str(day),
            "source_md5": source_md5,
            "stream_persisted_accepted_rows": persisted_rows,
            "stream_distinct_events": distinct_events,
            "stream_redeliveries": persisted_rows - distinct_events,
            "matched_silver_keys": stream_silver.count(),
            "silver_mismatches": diff_count,
            "warehouse_fact_rows": wh["fact_rows"],
            "warehouse_observations": wh["observations"],
            "warehouse_not_doubled": wh["fact_rows"] == gold_receipt["gold_rows"] and wh["observations"] == gold_receipt["silver_rows"],
        }
    finally:
        spark.stop()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("day", type=date.fromisoformat)
    args = parser.parse_args()
    catalog = json.loads(Path("/project/config/milan-v1.3.json").read_text())
    entry = catalog["files"][f"sms-call-internet-mi-{args.day}.txt"]
    result = compare_streaming_to_silver_and_warehouse(args.day, entry["md5"])
    print(json.dumps(result, indent=2), flush=True)


if __name__ == "__main__":
    main()
