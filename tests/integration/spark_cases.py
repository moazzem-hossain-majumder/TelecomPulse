"""Spark integration checks using invented rows and disposable local Delta tables."""
from datetime import date, timedelta
from tempfile import TemporaryDirectory

from pyspark.sql import functions as F

from src.transformations.frames import classify, gold_rows, group_observations, silver_rows
from src.transformations.storage import Store, ensure_file_id_column, read_day, session, write_day


def check(spark):
    day = date(2013, 11, 1)
    row = "1\t1383260400000\t39\t2.0\t\t0\t0\t"
    other = row.replace("\t39\t", "\t0\t")
    inputs = [row, row, other, other.replace("2.0", "3.0"), "bad",
              row.replace("2.0", "NaN"), row.replace("1383260400000", "1383346800000")]
    parsed = classify(spark.createDataFrame([(s,) for s in inputs], ["value"]), day)
    reasons = sorted(r.reason for r in parsed.where("reason is not null").select("reason").collect())
    assert reasons == ["field_count", "interval_start_ms", "sms_in"]
    groups = group_observations(parsed.where("reason is null"))
    assert [(r.copies, r.conflict) for r in groups.orderBy("country_code").collect()] == [(2, True), (2, False)]
    silver = silver_rows(groups, day)
    summary = gold_rows(silver).first()
    assert summary.observation_count == 1 and summary.sms_in == 2
    assert summary.internet_activity is None and summary.internet_activity_coverage == 0
    assert summary.call_in == 0 and summary.call_in_coverage == 1
    with TemporaryDirectory() as tmp:
        path = "file://" + tmp + "/silver"
        write_day(silver, path, day)
        store = Store(spark, path)
        ensure_file_id_column(spark, store, path)
        assert read_day(spark, path, day).first().source_file_id is None
        later = day + timedelta(days=1)
        next_day = silver.withColumn("activity_date", F.lit(later)).withColumn("source_file_id", F.lit(7).cast("long"))
        write_day(next_day, path, later)
        write_day(next_day, path, later)
        assert read_day(spark, path, day).count() == read_day(spark, path, later).count() == 1
        assert read_day(spark, path, later).first().source_file_id == 7
    print(
        "PASS Spark validation, duplicate/conflict handling, Gold coverage, migration and partition retry",
        flush=True,
    )


if __name__ == "__main__":
    spark = session()
    try:
        check(spark)
    finally:
        spark.stop()
