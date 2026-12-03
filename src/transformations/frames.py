"""Column expressions for the Milan observation and reporting grains."""
from datetime import datetime, time, timedelta
from zoneinfo import ZoneInfo

from pyspark.sql import functions as F

KEY = ["cell_id", "interval_start_ms", "country_code"]
MEASURES = ["sms_in", "sms_out", "call_in", "call_out", "internet_activity"]


def classify(lines, day):
    # Keep the original line for quarantine, including trailing tab fields.
    fields = F.split(F.col("value"), "\t", -1)
    df = lines.withColumn("parts", fields)
    names = KEY + MEASURES
    for index, name in enumerate(names):
        df = df.withColumn("raw_" + name, F.col("parts")[index])
    df = (df.withColumn("cell_id", F.expr("try_cast(raw_cell_id as int)"))
          .withColumn("interval_start_ms", F.expr("try_cast(raw_interval_start_ms as bigint)"))
          .withColumn("country_code", F.col("raw_country_code")))
    local = ZoneInfo("Europe/Rome")
    def midnight_ms(d):
        return int(datetime.combine(d, time.min, tzinfo=local).timestamp()) * 1000
    ts = F.col("interval_start_ms")
    reason = (F.when(F.size("parts") != 8, "field_count")
              .when(~F.col("raw_cell_id").rlike("^[0-9]+$") | F.col("cell_id").isNull()
                    | ~F.col("cell_id").between(1, 10000), "cell_id")
              .when(~F.col("raw_interval_start_ms").rlike("^[0-9]+$") | ts.isNull()
                    | (ts % 600000 != 0)
                    | ~ts.between(midnight_ms(day), midnight_ms(day + timedelta(days=1)) - 1),
                    "interval_start_ms")
              .when(~F.col("country_code").rlike("^[0-9]+$"), "country_code"))
    for name in MEASURES:
        df = df.withColumn(name, F.expr(f"try_cast(raw_{name} as double)"))
        v = F.col(name)
        reason = reason.when((F.col("raw_" + name) != "") &
                             (v.isNull() | F.isnan(v) | (v < 0) | (v == float("inf"))), name)
    return df.select("value", *names, reason.alias("reason"))


def group_observations(valid):
    # A struct is non-null even when some (or all) measurements inside it are null.
    measures = F.struct(*MEASURES)
    return (valid.groupBy(*KEY).agg(F.min(measures).alias("low"), F.max(measures).alias("high"),
                                    F.count("*").alias("copies"))
            .withColumn("conflict", ~F.col("low").eqNullSafe(F.col("high"))))


def silver_rows(groups, day):
    return (groups.where(~F.col("conflict")).select(*KEY, "low.*")
            .withColumn("event_time_utc", F.expr("timestamp_millis(interval_start_ms)"))
            .withColumn("activity_date", F.lit(day)))


def gold_rows(silver):
    aggregates = [F.count("*").alias("observation_count")]
    for name in MEASURES:
        aggregates.extend([F.sum(name).alias(name), F.count(name).alias(name + "_coverage")])
    return silver.groupBy("activity_date", "cell_id", "event_time_utc").agg(*aggregates)
