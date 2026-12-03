# From one Milan source day to two Delta tables

The Bronze file contains one row for a grid square, ten-minute interval and telephone country code. Silver preserves that level of detail and adds types, UTC event time and the Harvard file ID. Gold answers a different question: how much activity was recorded for each square in each ten-minute interval across all observed country codes?

```mermaid
flowchart LR
  M[Completed Bronze manifest] --> V[Verify original in MinIO]
  V --> T[Parse and validate eight fields]
  T --> S[Silver observations]
  T --> Q[Quarantine invalid or conflicting lines]
  S --> G[Gold square and interval totals with coverage]
  G --> R[Reconcile persisted totals and publish receipt]
```

## Run from the repository root

First ingest each requested original using the [Bronze guide](batch-ingestion.md). The project .env supplies the local MinIO credentials. These commands use Compose from either PowerShell or a Linux shell. Spark uses two local threads in a disposable Linux container. The tables and receipts live in the existing MinIO volume.

```sh
docker compose build spark
docker compose up -d minio
docker compose run --rm --no-deps spark --start 2013-11-01
docker compose run --rm --no-deps spark --start 2013-11-01
```

Build once with internet access. The image includes Spark/PySpark 3.5.7, Java 17, Scala 2.12, Delta 3.3.2, Hadoop S3A 3.3.4 and AWS SDK bundle 1.12.262. Java libraries are downloaded and verified during the build. The AWS library talks to local MinIO. Published compatibility pairs Spark 3.5.x with Delta 3.3.x. [Delta compatibility](https://docs.delta.io/releases/) · [Spark runtime](https://spark.apache.org/docs/3.5.7/)

The first job logs COMPLETE and JSON counts after reading each persisted table. A second job for the same completed source logs SKIPPED. The default object prefix is `s3a://telecompulse/lakehouse/main/`. The silver, quarantine and gold subdirectories each contain a Delta transaction log. Data files use Parquet. The receipts directory contains one small JSON record per completed stage and source date.

## Measured result for 1 November 2013

The first full run read 322,874,887 original bytes. Silver committed 4,842,625 observations, with zero rejected, conflicting or duplicate rows. Gold committed 1,439,982 observed square/interval combinations. Of the Silver observations, 2,353,999 had a recorded internet measure. An independent pass over the original text matched the Gold grouping count, all five coverage counts and all five daily sums within tolerance.

Silver took 80.01 seconds and Gold took 9.28 seconds, measured inside the driver. The container's cumulative cgroup memory peak was 2,215,129,088 bytes (about 2.06 GiB, including cache). These are one-day measurements on this machine and exclude building the image and starting the JVM. The rerun logged SKIPPED for both stages. After the rerun each main table still had one Delta commit.

## Follow one observation through the code

1. **Start from a receipt.** The driver reads the completed Bronze manifest for the selected catalog file and checks the original object's MD5 ETag and size. This prevents transformations from accidentally reading an unfinished upload.
2. **Build a DataFrame.** A DataFrame describes rows and named columns. Splitting each source line on tabs preserves a trailing empty field. Named expressions cast the square to an integer, the interval to milliseconds and each observed measure to a double. Country codes remain text. An empty measure becomes null; a measured zero stays zero. Invalid rows retain their original line and the reason in quarantine.
3. **Group by the source key.** Spark brings rows with the same square, interval and country code together. This exchange between partitions is a *shuffle*. Comparing the smallest and largest typed measurement structs detects disagreements, including null versus zero. Identical valid observations yield one Silver row. A conflicting key sends every associated raw line to quarantine.
4. **Write date partitions.** The local Milan date identifies the input day. The UTC timestamp identifies the instant. Partitioning by date lets Spark read a selected day without opening files for every other day. Each Delta write atomically replaces only the selected date. Parquet holds column values and the Delta log records the committed file set. Spark's internal work partitions used for shuffling serve a different purpose.
5. **Aggregate with coverage.** Gold groups by square and UTC instant. It stores the number of Silver observations, five activity sums and five non-null coverage counts. For example, zero internet coverage produces a null sum. Coverage of one with a measured zero produces a zero sum.
6. **Verify persisted results.** Silver, removed duplicates and quarantined rows must account for the full Bronze count. Gold observation counts must add back to Silver. Non-null counts must match exactly and activity totals must agree within the documented floating-point tolerance (relative 1e-9, absolute 1e-10). The driver publishes each stage receipt after reconciliation.

Spark evaluates transformations lazily. Defining a group or a sum builds a plan. An action such as count, collect or write executes it. The driver runs that plan on two worker threads in one JVM. The Silver job caches grouped results on disk to limit memory use on this machine. The same operations can be distributed on other infrastructure, but this run only measures local execution. [Transformations](../src/transformations/frames.py) · [Stage runner](../src/transformations/lakehouse.py)

## Rebuild, extend and test

Use --stage silver or --stage gold to run the stages separately. Gold requires the Silver receipt for the same source day and target. Add --end YYYY-MM-DD for an inclusive range of completed Bronze dates. One target has one writer at a time, enforced with a Linux file lock on a shared Compose volume. This design assumes all writers use this Compose project on the same host. Each table has its own Delta transaction. A retry repeats any unreceipted stage using date replacement. Downstream jobs should discover completed dates via receipts.

Use a fresh --target name when changing transformation rules or benchmarking. An independent rebuild leaves the existing tables available for comparison. The following pair rebuilds the day then compares the Silver observations, quarantine multiset and Gold values by key. Gold measure comparisons allow rounding variation.

```sh
docker compose run --rm --no-deps spark --start 2013-11-01 --target rebuild-a
docker compose run --rm --no-deps --entrypoint /opt/spark/bin/spark-submit spark --master "local[2]" --driver-memory 1200m /project/src/transformations/compare.py main rebuild-a 2013-11-01
```

The migration in storage.py adds a nullable source_file_id column when an older Silver table lacks it. Old rows remain readable and a newly processed partition supplies the real file ID. Global automatic schema merging is disabled by default. The following integration checks use explicitly invented inputs and a temporary table. They cover invalid timestamps, nonfinite measures, conflicting keys, duplicate removal, null versus zero, additive evolution and retrying one partition without losing its neighbor.

```sh
docker compose run --rm --no-deps --entrypoint /opt/spark/bin/spark-submit spark --master "local[2]" --driver-memory 1200m /project/tests/integration/spark_cases.py
```

**Benchmark exercise.** Time independent runs covering 1, 2 and 7 downloaded days, using different fresh target names. Keep the Spark version, thread count and heap fixed. For each run retain the COMPLETE records, sum source bytes and rows once per Silver date, sum stage durations, and record whole-process elapsed time separately if measuring startup. A rerun that logs SKIPPED measures receipt lookup. Only one original day is currently available.

**Troubleshooting.** A missing Bronze receipt usually means the requested date has not completed batch ingestion. A connection error can mean MinIO is still starting. If the JVM exits under memory pressure, inspect Docker's available memory and run one driver at a time. Leave named volumes intact. If only Silver has completed, fix the reported Gold error and rerun the same date.

**Interview practice.** Which part of the source key disappears in Gold? How would treating missing internet activity as zero affect an average? Why does a job that fails after a Delta commit but before publishing its receipt remain safe to retry?

The independent rebuild for 1 November matched the main Silver, quarantine and Gold tables. To repeat the full test suite from PowerShell with MinIO running and the Spark image built, enable both integration checks. All 19 tests passed with these settings.

```powershell
$env:TELECOMPULSE_TEST_MINIO = '1'
$env:TELECOMPULSE_TEST_SPARK = '1'
.\.venv\Scripts\python -m pytest -q
```
