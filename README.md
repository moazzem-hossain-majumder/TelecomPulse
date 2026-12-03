# TelecomPulse — End-to-End Telecom Data Lakehouse

TelecomPulse turns historical mobile activity in Milan into a local PostgreSQL warehouse. It answers questions about which grid squares recorded the most activity and when activity rose between consecutive ten-minute intervals. The batch pipeline through Phase 5 is implemented. **Start the remaining work with Phase 6, Kafka replay.** [Continuation handoff](antigravity.md)

## One verified day in Milan

On **1 November 2013**, 4,842,625 source observations produced **1,439,982 warehouse facts** across 10,000 grid squares. Square **5161** ranked first for internet activity, with approximately **237,230.39 activity units** from 1,313 contributing observations. Capacity or congestion analysis would also require engineering measurements absent from this dataset. [Analytical SQL](sql/analytics/network_activity.sql) · [Verified results and star schema](docs/warehouse.md)

```mermaid
flowchart LR
    F[Harvard daily text file] --> B[Python to MinIO Bronze]
    B --> S[PySpark to Silver Delta]
    S --> G[Gold Delta aggregates]
    G --> W[PostgreSQL star schema]
    W --> Q[Live reconciliation against Gold]
    A[Airflow daily DAG] -. schedules .-> B
```

Silver keeps one observation per square, interval and telephone country code. Gold sums across country codes while retaining a coverage count for each measure. That lets an analyst distinguish a measured zero from an interval with no reported value.

## Implementation guides

Phase 2 adds a Python batch loader and a local MinIO service. The loader checks each complete source file, stores its original bytes, and publishes a JSON manifest with validation and duplicate counts. A date range can resume from its completed files. [Run and inspect Bronze ingestion](docs/batch-ingestion.md)

Phase 3 transforms Bronze files with PySpark and stores date-partitioned Delta tables in MinIO. On 1 November 2013, 4,842,625 Silver observations produced 1,439,982 Gold rows, each describing one Milan square in a ten-minute interval. Gold preserves the number of observations contributing to each activity measure. [Run, rebuild and verify the lakehouse](docs/lakehouse.md)

Phase 4 loads completed Gold dates into a PostgreSQL star schema. The verified Milan day contains 1,439,982 facts across 10,000 squares. A repeat load skipped the completed date, and a forced refresh reconciled the same data without creating new fact row versions. [Warehouse setup, schema and SQL exercises](docs/warehouse.md)

Phase 5 runs the batch pipeline through five linked Airflow DAGs. The entry DAG validates a historical source date, waits for Bronze, Silver, Gold and warehouse checks, and finishes after the quality DAG compares live facts with Gold. [Start Airflow, inspect task logs and backfill a date](docs/orchestration.md)

Phase 6 replays verified historical Milan lines through a single-node Apache Kafka 3.8.0 KRaft broker (`telecompulse.milan.activity`), separates event time from processing time, persists accepted and rejected payloads to MinIO Bronze before synchronous offset commits, and reconciles redeliveries against batch Silver and PostgreSQL. [Replay records through Kafka and verify at-least-once recovery](docs/streaming.md)

Phase 7 serves an interactive Metabase Open Source dashboard backed by a dedicated PostgreSQL metadata store and a read-only analytics login (`tp_metabase` inheriting `tp_analytics`), with date and grid-square filters verified against direct SQL. [Start Metabase and verify filtered cards against SQL](docs/dashboard.md)

Phase 8 adds GitHub Actions CI (`.github/workflows/ci.yml` for Ruff lint/format, offline fixture unit tests, Compose config, DDL, SCD Type 2, and read-only SQL checks) plus a local monitoring report distinguishing operational freshness from historical interval completeness. [Run CI checks and monitoring alerts](docs/ci-monitoring.md)

## Screenshots from the verified deployment

**Five linked Airflow DAGs.** Bronze is the scheduled entry point. Its run waits for the four downstream stages to finish.

![Airflow listing the five TelecomPulse DAGs](docs/screenshots/airflow-dags.png)

**Failure and recovery.** The failed manual run requested the missing 2 November file. The successful backfill processed the available 1 November interval. Airflow retained the scheduled run identifier when it reprocessed that interval.

![Bronze history showing a successful manual run, a failed manual run and a successful backfill](docs/screenshots/bronze-runs.png)

**The final quality check.** The task log reports the live fact count, underlying observations, activity totals and non-null coverage used in reconciliation.

![Successful reconcile_live_facts task showing PostgreSQL counts and activity measures](docs/screenshots/warehouse-reconciliation.png)

**Phase 6 Kafka replay and restart reconciliation.** Replaying 5,000 real lines from 1 November 2013 plus 3 malformed payloads and interrupting before offset commit produced 6,000 persisted accepted rows (5,000 distinct events + 1,000 redeliveries) and 3 rejected events, matching batch Silver with 0 mismatches and leaving warehouse totals unchanged.

![Terminal summary showing Kafka replay, interrupt before commit, restart redeliveries, and Silver/warehouse reconciliation](docs/screenshots/streaming-replay.png)

**Phase 7 Metabase analytical dashboard.** The full-day view for 1 November 2013 and the filtered `cell_id = 5161` view match direct read-only SQL queries, pairing proportional activity totals with contributing observation counts.

![Metabase dashboard for 1 November 2013 showing daily summary, 24-hour Milan activity, call intensity, top squares, and 10-minute spikes](docs/screenshots/metabase-dashboard.png)

![Metabase dashboard filtered to grid square 5161 on 1 November 2013 matching SQL totals and coverage](docs/screenshots/metabase-filtered-5161.png)

**Phase 8 monitoring alert and recovery.** Requesting `2013-11-01..2013-11-02` raises `ALERT` (`completeness_pct=50.0`, `failed_stage=bronze` on `2013-11-02`, exit `2`) even while the latest `2013-11-01` Airflow run succeeded; scoping back to the verified day recovers to `OK` (`completeness_pct=100.0`, exit `0`).

![Monitoring report showing controlled failure alert on missing 2013-11-02 followed by healthy recovery on 2013-11-01](docs/screenshots/monitoring-report.png)

## Quick start

Use Python 3.12, Git and Docker Compose with Linux containers. The verified Windows 11 host used WSL2 and about 16 GiB RAM. Initial builds need internet access. Processing uses local services and requires no credit card. A fresh checkout needs a virtual environment, the packages in requirements.txt and private settings copied from .env.example. Follow the [foundation setup](docs/foundations.md) and fill the credentials described in the [Bronze](docs/batch-ingestion.md), [warehouse](docs/warehouse.md) and [Airflow](docs/orchestration.md) guides. The existing workspace already has its private configuration. Run these commands in PowerShell from the repository root.

```powershell
.\.venv\Scripts\python -m pytest -q
.\.venv\Scripts\python -m src.inspection --help
```

The first runs tests against invented parser fixtures and prints the number passing. The second lists the inspector options. If PowerShell cannot find Python at that path, follow the setup guide. [Detailed setup and parser walkthrough](docs/foundations.md)

## Get the real sample

1. Open the Telecom Italia dataset and select **sms-call-internet-mi-2013-11-01.txt** under Files. Use **Access File** and choose the original download. Harvard requests an email in its guestbook. Use your own address. An institutional affiliation is optional in the published guestbook settings. [Harvard Dataverse](https://doi.org/10.7910/DVN/EGZHFV) · [Guestbook settings](https://dataverse.harvard.edu/api/guestbooks/96)
2. Place a copy of the original plain-text file in the project's Git-ignored `data/raw/` directory (create it if needed). If the browser delivered a ZIP, extract the named text file. Preserve the original filename and line endings. The expected size is 322,874,887 bytes.
3. Run this command from the repository root. It was verified with the original 1 November file.

```powershell
.\.venv\Scripts\python -m src.inspection
```

The verified file contained 4,842,625 lines. All 10,000 inspected rows had eight tab-separated fields. They covered 26 grid squares and 72 distinct country codes. Internet activity was empty on 4,758 of those rows. These figures describe the prefix, except for the full-file line count. A successful run writes an INFO log with the verified filename, total source lines, inspected rows and output directory. Open `data/sample/sms-call-internet-mi-2013-11-01-first-10000/inspection.json` for provenance and missing-field counts. The adjacent `sample.tsv` preserves the selected source lines. A size or checksum error means the downloaded bytes differ from the catalog. A line-numbered parsing error means the input and the provisional schema disagree. Keep that file for investigation.

## Run the complete batch day

After obtaining the original file and configuring the credentials, start the orchestration profile. The first command builds and starts the local services. The second reports the scheduled stages and their states.

```powershell
docker compose --profile orchestration up -d --build airflow
.\.venv\Scripts\python scripts/airflow_run.py status
```

Open the UI, sign in as admin using TP_AIRFLOW_UI_PASSWORD from your private .env, and inspect tp_bronze. On a previously completed day the loader can reuse committed data while the final task still checks PostgreSQL. If a task fails, open its attempt log. For a lower-memory walkthrough, run the Bronze, lakehouse and warehouse guides one at a time. [Airflow UI](http://localhost:18080) · [Backfill and troubleshooting](docs/orchestration.md)

Run the analytical queries as the read-only role to see the top squares, hourly activity, adjacent-interval spikes and an indexed lookup plan:

```powershell
docker compose exec -T warehouse psql -X -U postgres -d telecompulse -v ON_ERROR_STOP=1 -c "SET ROLE tp_analytics" -f /project/sql/analytics/network_activity.sql
```

## Reproducibility and limits

The verified runtime uses Spark/PySpark 3.5.7, Java 17, Delta 3.3.2, PostgreSQL 16.16, Airflow 3.2.2 and a pinned MinIO Community source build. Only one complete real day has been verified. Kafka, Metabase, GitHub Actions and multi-day benchmarks remain ahead.

The Phase 5 acceptance run passed all 21 tests. During the documentation follow-up Docker became unavailable after screenshot capture. The repeat run passed 17 tests and failed the four service integrations. See the handoff for the runtime recheck, remaining work and future dashboard screenshots. [Phase audit](antigravity.md)

**Credit.** Telecom Italia (2015), *Telecommunications - SMS, Call, Internet - MI*, Harvard Dataverse, version 1.3. Data are licensed under ODbL 1.0. [from BigDataChallenge contest](http://theodi.fbk.eu/) · [Dataset](https://doi.org/10.7910/DVN/EGZHFV) · [License](https://opendatacommons.org/licenses/odbl/1-0/)
