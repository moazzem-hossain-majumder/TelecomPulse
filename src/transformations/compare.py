"""Compare independent Delta rebuilds, including every Silver and Gold key."""
import argparse
import os
import re
from datetime import date
from functools import reduce
from operator import or_

from pyspark.sql import functions as F

from src.transformations.frames import KEY, MEASURES
from src.transformations.storage import read_day, session


def compare(spark, base, left, right, day):
    for table in ("silver", "quarantine", "gold"):
        a, b = [read_day(spark, f"{base}/{target}/{table}", day) for target in (left, right)]
        if a.schema != b.schema:
            raise ValueError(f"{table} schemas differ")
        if table == "quarantine":
            different = a.exceptAll(b).unionByName(b.exceptAll(a))
        else:
            keys = KEY if table == "silver" else ["cell_id", "event_time_utc"]
            conditions = [F.col("a.present").isNull(), F.col("b.present").isNull()]
            for name in a.columns:
                if name in keys:
                    continue
                x, y = F.col("a." + name), F.col("b." + name)
                if table == "gold" and name in MEASURES:
                    tolerance = F.greatest(F.lit(1e-10), F.greatest(F.abs(x), F.abs(y)) * 1e-9)
                    conditions.append((x.isNull() != y.isNull()) | (F.abs(x - y) > tolerance))
                else:
                    conditions.append(~x.eqNullSafe(y))
            joined = (a.withColumn("present", F.lit(True)).alias("a")
                      .join(b.withColumn("present", F.lit(True)).alias("b"), keys, "full"))
            different = joined.where(reduce(or_, conditions))
        if different.take(1):
            raise ValueError(f"{table} differs for {day}")
        if a.count() != b.count():
            raise ValueError(f"{table} row counts differ")
        print(f"MATCH {table} {day}", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("left")
    parser.add_argument("right")
    parser.add_argument("day", type=date.fromisoformat)
    args = parser.parse_args()
    if args.left == args.right or not all(re.fullmatch("[a-z][a-z0-9-]{0,47}", s)
                                          for s in (args.left, args.right)):
        parser.error("supply two distinct lakehouse target names")
    spark = session()
    try:
        compare(spark, "s3a://" + os.environ["TELECOMPULSE_BUCKET"] + "/lakehouse",
                args.left, args.right, args.day)
    finally:
        spark.stop()
