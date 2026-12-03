"""Transform committed Bronze dates into date-partitioned Silver and Gold Delta tables."""
import argparse
import fcntl
import json
import math
import os
import re
from datetime import date, timedelta
from pathlib import Path
from time import monotonic

from pyspark import StorageLevel
from pyspark.sql import functions as F

from src.transformations.frames import KEY, MEASURES, classify, gold_rows, group_observations, silver_rows
from src.transformations.storage import Store, ensure_file_id_column, read_day, session, write_day


def transform_silver(store, root, day, manifest):
    spark = store.spark
    original = store.base + "/" + manifest["object_key"]
    status = store.fs.getFileStatus(store.path(original))
    if status.getLen() != manifest["source_bytes"] or status.getETag() != manifest["source_md5"]:
        raise ValueError("Bronze bytes or ETag differ from the completed receipt")
    parsed = classify(spark.read.text(original), day)
    valid = parsed.where("reason is null")
    groups = group_observations(valid).persist(StorageLevel.DISK_ONLY)
    try:
        totals = groups.agg(
            F.sum("copies").alias("valid"),
            F.sum(F.when(F.col("conflict"), F.col("copies")).otherwise(0)).alias("conflicts"),
            F.count(F.when(~F.col("conflict"), 1)).alias("accepted"),
        ).first()
        silver = silver_rows(groups, day).withColumn(
            "source_file_id", F.lit(manifest["dataverse_file_id"]).cast("long"))
        rejected = parsed.where("reason is not null").select("value", "reason")
        if totals.conflicts:
            keys = groups.where("conflict").select(*KEY)
            conflicts = valid.join(keys, KEY).select("value", F.lit("conflicting_key").alias("reason"))
            rejected = rejected.unionByName(conflicts)
        rejected = rejected.withColumn("activity_date", F.lit(day))
        ensure_file_id_column(spark, store, root + "/silver")
        write_day(silver, root + "/silver", day)
        write_day(rejected, root + "/quarantine", day)
        stored = read_day(spark, root + "/silver", day).count()
        quarantined = read_day(spark, root + "/quarantine", day).count()
        duplicate_rows = (totals.valid or 0) - (totals.conflicts or 0) - totals.accepted
        if stored != totals.accepted or stored + quarantined + duplicate_rows != manifest["source_rows"]:
            raise ValueError("Bronze/Silver counts do not reconcile")
        return {"silver_rows": stored, "quarantined_rows": quarantined,
                "conflicting_rows": totals.conflicts or 0, "duplicate_rows_removed": duplicate_rows}
    finally:
        groups.unpersist()


def transform_gold(store, root, day, silver_receipt):
    spark = store.spark
    silver = read_day(spark, root + "/silver", day)
    write_day(gold_rows(silver), root + "/gold", day)
    gold = read_day(spark, root + "/gold", day)
    checks = [F.count("*").alias("rows")]
    stored_checks = [F.count("*").alias("groups"), F.sum("observation_count").alias("rows")]
    for name in MEASURES:
        checks.extend([F.sum(name).alias(name), F.count(name).alias(name + "_n")])
        stored_checks.extend([F.sum(name).alias(name), F.sum(name + "_coverage").alias(name + "_n")])
    source = silver.agg(*checks).first().asDict()
    target = gold.agg(*stored_checks).first().asDict()
    if source["rows"] != silver_receipt["silver_rows"] or source["rows"] != (target["rows"] or 0):
        raise ValueError("Gold observation counts differ from Silver")
    for name in MEASURES:
        a, b = source[name], target[name]
        if ((a is None) != (b is None) or
                (a is not None and not math.isclose(a, b, rel_tol=1e-9, abs_tol=1e-10)) or
                source[name + "_n"] != (target[name + "_n"] or 0)):
            raise ValueError(f"Gold reconciliation failed for {name}")
    return {"gold_rows": target["groups"], "silver_rows": source["rows"],
            "coverage": {m: source[m + "_n"] for m in MEASURES},
            "totals": {m: target[m] for m in MEASURES}}


def run_day(store, root, day, entry, stages):
    md5 = entry["md5"]
    key = f"{store.base}/bronze/manifests/date={day}/{md5}.json"
    if not store.exists(key):
        raise ValueError(f"missing completed Bronze manifest for {day}: {key}")
    manifest = store.read_json(key)
    if (manifest["status"], manifest["source_md5"], manifest["source_date"],
            manifest["dataverse_file_id"]) != ("complete", md5, str(day), entry["id"]):
        raise ValueError(f"unexpected Bronze manifest at {key}")
    receipts = root + f"/receipts/{day}"
    for stage in stages:
        path = receipts + "/" + stage + ".json"
        if store.exists(path):
            report = store.read_json(path)
            tables = ("silver", "quarantine") if stage == "silver" else ("gold",)
            if report["source_md5"] != md5 or not all(
                store.exists(f"{root}/{table}/_delta_log") for table in tables
            ):
                raise ValueError(f"receipt and {stage} table disagree")
            print(f"SKIPPED {stage} {day} {path}", flush=True)
            continue
        start = monotonic()
        if stage == "silver":
            metrics = transform_silver(store, root, day, manifest)
        else:
            if not store.exists(receipts + "/silver.json"):
                raise ValueError(f"complete the Silver stage for {day} in this target first")
            silver_receipt = store.read_json(receipts + "/silver.json")
            if silver_receipt["source_md5"] != md5:
                raise ValueError("Silver receipt differs from Bronze")
            metrics = transform_gold(store, root, day, silver_receipt)
        report = {"stage": stage, "source_date": str(day), "source_md5": md5,
                  "source_rows": manifest["source_rows"], "source_bytes": manifest["source_bytes"],
                  "elapsed_seconds": round(monotonic() - start, 2), **metrics}
        peak = Path("/sys/fs/cgroup/memory.peak")
        if peak.is_file():
            report["container_peak_bytes_to_date"] = int(peak.read_text().strip())
        store.write_json(path, report)
        print("COMPLETE", json.dumps(report), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start", required=True, type=date.fromisoformat)
    parser.add_argument("--end", type=date.fromisoformat)
    parser.add_argument("--stage", choices=["silver", "gold", "all"], default="all")
    parser.add_argument("--target", default="main", help="new name for an independent rebuild")
    args = parser.parse_args()
    end = args.end or args.start
    if end < args.start or not re.fullmatch("[a-z][a-z0-9-]{0,47}", args.target):
        parser.error("require an inclusive date range and a lowercase target name")
    catalog = json.loads(Path("/project/config/milan-v1.3.json").read_text())
    # The kernel releases this shared-volume lock on exit, even after a killed driver.
    with open("/project/locks/" + args.target + ".lock", "a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        spark = session()
        try:
            store = Store(spark, "s3a://" + os.environ["TELECOMPULSE_BUCKET"])
            root = store.base + "/lakehouse/" + args.target
            day = args.start
            while day <= end:
                name = f"sms-call-internet-mi-{day}.txt"
                if name not in catalog["files"]:
                    raise ValueError(f"no cataloged original for {day}")
                run_day(store, root, day, catalog["files"][name],
                        ["silver", "gold"] if args.stage == "all" else [args.stage])
                day += timedelta(days=1)
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
