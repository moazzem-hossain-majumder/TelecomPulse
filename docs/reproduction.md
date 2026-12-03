# Phase 9 · Clean reproduction, multi-date extension, and runtime inventory

This guide documents a clean end-to-end reproduction from empty Compose volumes and explains how to add additional cataloged Milan dates without modifying code.

## Clean-volume reproduction procedure

To verify reproducibility without modifying the primary `telecompulse` volumes, run under a separate Compose project name (`-p telecompulse-repro`) and alternate loopback ports:

```powershell
$env:TELECOMPULSE_MINIO_PORT='29000'
$env:TP_PG_PORT='25432'
$env:TP_KAFKA_PORT='29092'
$env:TP_KAFKA_BOOTSTRAP='127.0.0.1:29092'
docker compose -p telecompulse-repro up -d --wait minio warehouse
.\.venv\Scripts\python -m src.ingestion.batch --start 2013-11-01
docker compose -p telecompulse-repro run --rm --no-deps spark --start 2013-11-01
docker compose -p telecompulse-repro run --rm --no-deps warehouse-load --start 2013-11-01
docker compose -p telecompulse-repro exec -T warehouse psql -X -U tp_metabase -d telecompulse -v ON_ERROR_STOP=1 -c "SELECT calendar_date, fact_rows, observations FROM warehouse.load_receipt"
docker compose -p telecompulse-repro --profile streaming up -d --wait kafka
.\.venv\Scripts\python -m src.streaming.producer --date 2013-11-01 --limit 1000 --rate 0 --inject-malformed 1
.\.venv\Scripts\python -m src.streaming.consumer --date 2013-11-01 --batch-size 400 --interrupt-after-batches 1
.\.venv\Scripts\python -m src.streaming.consumer --date 2013-11-01 --batch-size 400 --idle-seconds 3
.\.venv\Scripts\python -m src.streaming.reconcile --date 2013-11-01
docker compose -p telecompulse-repro --profile streaming --profile lakehouse --profile warehouse --profile orchestration --profile dashboard down -v
```

## Measured clean-run results (2013-11-01)

- **Batch Bronze:** `4,842,625` rows (`322,874,887` bytes, `0` rejected, `0` duplicates).
- **Lakehouse Silver:** `4,842,625` rows in `89.58s` (`0` quarantined, `0` conflicts, `0` duplicates); container memory peak `2,066,309,120` bytes (~`1.92 GiB`).
- **Lakehouse Gold:** `1,439,982` rows in `8.69s`; container memory peak `2,172,248,064` bytes (~`2.02 GiB`).
- **Warehouse Load (`Delta v0`):** `1,439,982` facts, `4,842,625` observations, all five coverage counts and activity sums reconciled; `tp_metabase` read-only role verified on fresh `init.sql` initialization.
- **Kafka Replay (clean repro):** `1,000` source lines + `1` malformed payload (`1,001` published), interrupted after batch 1 (`399` accepted + `1` rejected) before offset commit, restarted to `400` total redeliveries, `1,000` distinct accepted + `1` distinct rejected, `100%` matched source lines.
- **Steady-state container memory (`docker stats --no-stream`):** `warehouse` `344.8 MiB`, `minio` `637.8 MiB` against a `7.6 GiB` WSL2 Docker limit.

## Adding another cataloged date without code changes

`config/milan-v1.3.json` already catalogs all `62` daily Milan files (`2013-11-01` through `2014-01-01`). Because Harvard Dataverse requires completing guestbook 96 in a browser for each file download, only `sms-call-internet-mi-2013-11-01.txt` was downloaded locally. To process `2013-11-02` (or a multi-day range) with zero code edits:

1. Download `sms-call-internet-mi-2013-11-02.txt` from Harvard Dataverse into `data/raw/`.
2. Extend `TP_AIRFLOW_END=2013-11-02` in `.env` (or pass `--end 2013-11-02` to `batch`, `lakehouse`, `warehouse-load`, `scripts/airflow_run.py backfill`, and `scripts/airflow_run.py report`).
3. Re-run `python -m src.dashboard.metabase --date 2013-11-02` or select `2013-11-02` in the Metabase **Source Date** filter.

Multi-date partition isolation, adjacent-date warehouse updates, and rollback behavior are also exercised offline/in-container by `tests/integration/spark_cases.py` and `tests/integration/warehouse_cases.py`.

## Pinned runtime inventory

| Component | Version / Pin |
| --- | --- |
| Python (host & pipeline venv) | `3.12.8` |
| Docker Engine / Desktop | `29.9.2` / `4.98.0` (Linux WSL2 containers) |
| MinIO | Community source commit `9e49d5e7` |
| Apache Spark / Delta Lake | `3.5.7` (Java `17.0.16`, Scala `2.12`) / `3.3.2`, Hadoop S3A `3.3.4`, AWS SDK `1.12.262` |
| PostgreSQL | `16.16` |
| Apache Airflow | `3.2.2` (`LocalExecutor`) |
| Apache Kafka / Client | `3.8.0` (KRaft) / `confluent-kafka==2.16.2` |
| Metabase Open Source | `v0.65.8` |
| Python packages | `boto3==1.40.70`, `python-dotenv==1.2.1`, `pytest==9.0.2`, `tzdata==2026.6`, `psycopg[binary]==3.2.9`, `ruff==0.17.6` |
