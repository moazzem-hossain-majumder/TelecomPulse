# TelecomPulse — End-to-End Telecom Data Lakehouse

TelecomPulse turns historical mobile activity in Milan into an audited Lakehouse and PostgreSQL star-schema warehouse, paired with Kafka at-least-once replay, Apache Airflow orchestration, a Metabase Open Source dashboard, GitHub Actions CI, and freshness-vs-completeness monitoring.

## One verified day in Milan

On **1 November 2013**, **4,842,625** source observations produced **1,439,982 warehouse facts** across **10,000** grid squares. Square **5161** ranked first for internet activity, with **237,230.39** proportional activity units from **1,313** contributing observations (`2,307` total observations across `144` intervals). The largest adjacent ten-minute internet increase occurred in square **4344** at `18:40` Milan time (`+1,231.26` units, `2` contributing observations). Capacity or congestion analysis would require tower and engineering measurements absent from this dataset. [Analytical SQL](sql/analytics/network_activity.sql) · [Verified warehouse and star schema](docs/warehouse.md)

```mermaid
flowchart LR
    F[Harvard daily text file] --> B[Python to MinIO Bronze]
    F --> P[Rate-limited Kafka producer]
    P --> K[Kafka 3.8.0 KRaft] --> C[Manual-commit consumer to Bronze]
    B --> S[PySpark to Silver Delta]
    S --> G[Gold Delta aggregates]
    G --> W[PostgreSQL star schema]
    W --> Q[Live reconciliation & monitoring]
    W --> M[Metabase read-only dashboard]
    A[Airflow 5-DAG chain] -. schedules .-> B
    C -. reconciles subset .-> S
```

Silver retains one observation per `(cell_id, interval_start_ms, country_code)`. Gold sums across country codes while preserving non-null coverage counts per measure so analysts distinguish a measured zero from an unreported interval.

## Implementation guides (Phases 1–9)

1. **Foundations** — Environment setup, MD5 catalog verification, binary-safe TSV inspection, and bounded prefix sampling. [Setup and parser walkthrough](docs/foundations.md)
2. **Batch Bronze** — Idempotent MinIO uploader with conditional S3 PUTs, SQLite-backed exact duplicate accounting, and JSON manifests. [Bronze ingestion guide](docs/batch-ingestion.md)
3. **Lakehouse** — PySpark + Delta 3.3.2 date-partitioned Silver, conflict quarantine, Gold aggregation with coverage, additive schema migration, and independent rebuild comparison. [Lakehouse guide](docs/lakehouse.md)
4. **Warehouse** — PostgreSQL 16 star schema (`dim_cell`, `dim_date`, `dim_time`, `fact_network_activity`, `load_receipt`), COPY staging, idempotent upserts, SCD Type 2 teaching example, and live reconciliation. [Warehouse guide](docs/warehouse.md)
5. **Orchestration** — Five linked Airflow 3.2.2 DAGs (`tp_bronze` → `tp_silver` → `tp_gold` → `tp_warehouse` → `tp_quality`) with deferrable triggers, controlled missing-file failure, retry, and backfill pass isolation. [Orchestration guide](docs/orchestration.md)
6. **Streaming** — Rate-limited Kafka KRaft replay separating `event_time_utc` from `produced_at_utc`/`consumed_at_utc`, MinIO Bronze persistence before synchronous offset commits, crash-before-commit redelivery recovery, and Silver/warehouse cross-checks. [Streaming guide](docs/streaming.md)
7. **Dashboard** — Metabase Open Source (`v0.65.8`) connected via read-only login `tp_metabase` (`ROLE tp_analytics`), with Date and Grid Square filters verified row-for-row against PostgreSQL SQL. [Dashboard guide](docs/dashboard.md)
8. **CI & Monitoring** — GitHub Actions (`ruff`, offline `pytest`, Compose config across all profiles, PostgreSQL DDL/SCD2/SQL checks) and local monitoring distinguishing operational freshness from historical interval completeness. [CI and monitoring guide](docs/ci-monitoring.md)
9. **Clean Reproduction** — Fresh-volume Compose reproduction, pinned runtime inventory, multi-date extension instructions, learning notes, licensing, and limits. [Reproduction guide](docs/reproduction.md)

## Verified deployment evidence

**Five linked Airflow DAGs, failure recovery, and live reconciliation.**

![Airflow listing the five TelecomPulse DAGs](docs/screenshots/airflow-dags.png)

![Bronze history showing a successful manual run, a failed manual run and a successful backfill](docs/screenshots/bronze-runs.png)

![Successful reconcile_live_facts task showing PostgreSQL counts and activity measures](docs/screenshots/warehouse-reconciliation.png)

**Phase 6 Kafka replay and restart reconciliation.** Replaying 5,000 real lines from 1 November 2013 plus 3 malformed payloads and interrupting before offset commit produced 6,000 persisted accepted rows (5,000 distinct events + 1,000 redeliveries) and 3 rejected events, matching batch Silver with 0 mismatches and leaving warehouse totals unchanged (`1,439,982` facts, `4,842,625` observations).

![Terminal summary showing Kafka replay, interrupt before commit, restart redeliveries, and Silver/warehouse reconciliation](docs/screenshots/streaming-replay.png)

**Phase 7 Metabase analytical dashboard.** Both the full-day view for 1 November 2013 and the filtered `cell_id = 5161` view match direct read-only SQL queries, pairing proportional activity totals with contributing observation counts.

![Metabase dashboard for 1 November 2013 showing daily summary, 24-hour Milan activity, call intensity, top squares, and 10-minute spikes](docs/screenshots/metabase-dashboard.png)

![Metabase dashboard filtered to grid square 5161 on 1 November 2013 matching SQL totals and coverage](docs/screenshots/metabase-filtered-5161.png)

**Phase 8 monitoring alert and recovery.** Requesting `2013-11-01..2013-11-02` raises `ALERT` (`completeness_pct=50.0`, `failed_stage=bronze` on `2013-11-02`, exit `2`) even while the latest `2013-11-01` Airflow run succeeded; scoping back to the verified day recovers to `OK` (`completeness_pct=100.0`, exit `0`). Verified CI evidence: [TelecomPulse CI run 47088693464](https://github.com/moazzem-hossain-majumder/TelecomPulse/actions/runs/47088693464) (`lint-and-unit-tests` and `sql-and-compose` passed).

![Monitoring report showing controlled failure alert on missing 2013-11-02 followed by healthy recovery on 2013-11-01](docs/screenshots/monitoring-report.png)

## Quick start

Use Python 3.12, Git, and Docker Compose with Linux containers (verified on Windows 11 with WSL2, `7.6 GiB` Docker VM RAM). Initial builds require internet access; once built, processing runs locally with zero cloud accounts.

```powershell
python -m venv .venv
.\.venv\Scripts\python -m pip install -r requirements.txt
Copy-Item .env.example .env   # populate private credentials before starting services
.\.venv\Scripts\python -m pytest -q
.\.venv\Scripts\python -m src.inspection --help
```

To download the verified 1 November 2013 file (`322,874,887` bytes, MD5 `658c49f8e3c7910bd3bb2bafbf62cdce`), open [Harvard Dataverse](https://doi.org/10.7910/DVN/EGZHFV), complete [guestbook 96](https://dataverse.harvard.edu/api/guestbooks/96) for `sms-call-internet-mi-2013-11-01.txt`, save it under Git-ignored `data/raw/`, and verify it:

```powershell
.\.venv\Scripts\python -m src.inspection
```

Then run the orchestrated batch pipeline (`http://localhost:18080`), Kafka replay, Metabase dashboard (`http://localhost:13000`), and monitoring report:

```powershell
docker compose --profile orchestration up -d --build airflow
.\.venv\Scripts\python scripts/airflow_run.py status
docker compose --profile streaming up -d --wait kafka
.\.venv\Scripts\python -m src.streaming.producer --date 2013-11-01 --limit 5000 --rate 1000 --inject-malformed 3
.\.venv\Scripts\python -m src.streaming.consumer --date 2013-11-01 --batch-size 1000 --idle-seconds 3
.\.venv\Scripts\python -m src.streaming.reconcile --date 2013-11-01
docker compose --profile dashboard up -d --wait metabase
.\.venv\Scripts\python -m src.dashboard.metabase --date 2013-11-01 --cell-id 5161
.\.venv\Scripts\python scripts/airflow_run.py report --date 2013-11-01 --end 2013-11-01 --fail-on-alert
```

To run the full integration test suite against running local services:

```powershell
$env:TELECOMPULSE_TEST_MINIO='1'; $env:TELECOMPULSE_TEST_SPARK='1'; $env:TELECOMPULSE_TEST_WAREHOUSE='1'
$env:TELECOMPULSE_TEST_AIRFLOW='1'; $env:TELECOMPULSE_TEST_KAFKA='1'; $env:TELECOMPULSE_TEST_METABASE='1'
.\.venv\Scripts\python -m pytest -q
```

## Measured results & benchmarks

| Stage / Check | Measured Result (1 November 2013) | Duration / Peak Memory |
| --- | --- | --- |
| Inspection prefix | `10,000` / `4,842,625` lines; `26` cells, `72` country codes, `4,758` null internet rows | MD5 verified (`322,874,887` B) |
| Batch Bronze | `4,842,625` valid rows, `0` rejected, `0` duplicates | `24.672s` scan |
| Lakehouse Silver (clean repro) | `4,842,625` observations, `0` quarantined, `0` conflicts | `89.58s` / `1.92 GiB` peak (`80.01s` initial) |
| Lakehouse Gold (clean repro) | `1,439,982` square-interval facts (`2,353,999` internet coverage) | `8.69s` / `2.02 GiB` peak (`9.28s` initial) |
| PostgreSQL Warehouse | `1,439,982` facts, `4,842,625` observations, 5 sums & coverages reconciled | Repeat skips; `--refresh` preserves row versions |
| Kafka Replay Subset | `5,000` source + `3` malformed → `6,000` persisted (`1,000` redelivered), `0` Silver diffs | `5.0s` at `1,000` events/s |
| Test & CI Suite | `31` offline unit tests + `6` service integrations (`37` total) + `ruff` + SQL/Compose CI | `<1s` unit / `~33s` full integration |

## Learning notes

- **Observation grain vs. reporting grain:** Retaining `country_code` in Silver prevents false duplicate/conflict errors when multiple country codes appear for the same Milan square and ten-minute interval. Aggregating across country codes belongs in Gold alongside `observation_count` and per-measure coverage counts.
- **Missing vs. zero:** Preserving trailing empty TSV fields (`split("\t", -1)` / `rstrip("\r\n")`) keeps unreported measures `NULL` while keeping measured `0.0` values non-null. Treating missing internet activity as `0` would silently understate averages.
- **At-least-once streaming & idempotent identity:** Persisting accepted/rejected JSONL to MinIO *before* synchronous `consumer.commit` guarantees zero silent data loss across crashes, at the cost of redeliveries on restart. Keying events by `(source_md5, line_number)` enables exact deduplication downstream.
- **Timezones and DST safety:** Source intervals use Unix milliseconds; reporting dates use `Europe/Rome`, while `fact_network_activity` includes `event_time_utc` in its primary key `(cell_key, event_time_utc)` so repeated local clock hours remain distinct.
- **Operational freshness vs. historical completeness:** A scheduler run succeeding minutes ago proves operational freshness, not completeness of a requested historical backfill range. Monitoring must evaluate both independently.

## Résumé bullets

- Built an end-to-end telecom data lakehouse and star-schema warehouse processing **4.84M** Milan mobile activity observations into **1.44M** reconciled PostgreSQL facts using Python, MinIO Bronze, PySpark/Delta Lake 3.3.2, and Apache Airflow 3.2.2 (`LocalExecutor` with deferrable DAG chaining).
- Implemented rate-limited Apache Kafka 3.8.0 (KRaft) replay with manual offset commits after durable S3 writes, demonstrating zero-loss crash-before-commit recovery (`1,000` redeliveries reconciled by file MD5 + line number with `0` Silver/warehouse discrepancies).
- Provisioned a read-only Metabase Open Source (`v0.65.8`) dashboard over PostgreSQL (`ROLE tp_analytics`) verified automatically against direct SQL, plus GitHub Actions CI (`ruff`, `pytest`, Compose, DDL, SCD Type 2) and freshness-vs-completeness monitoring.

## Interview questions & concise answers

- **Why write the Bronze manifest last?** Consumers discover manifests, not raw objects. Writing the receipt only after verifying the stored object's length and MD5 ETag guarantees an interrupted upload cannot be read downstream.
- **What happens if a Kafka consumer crashes after persisting to MinIO and before committing offsets?** Kafka redelivers the uncommitted batch on consumer-group restart; downstream deduplication by `(source_md5, line_number)` absorbs the redeliveries without duplicating facts.
- **Why include `event_time_utc` in the fact primary key alongside `dim_time`?** `dim_time` stores local ten-minute clock slots (`0..1430`), which repeat during daylight-saving fallback transitions; `event_time_utc` uniquely identifies the physical instant.
- **Why track coverage counts on every measure in Gold and the warehouse?** When `internet_activity` is `NULL` on 47.6% of rows, `internet_activity_coverage` tells analysts how many observations contributed to each sum.

## Licensing, attribution & limitations

- **Software license:** The code, SQL, Docker configuration, and documentation in this repository are licensed under the [MIT License](LICENSE).
- **Dataset license & credit:** Data are from Telecom Italia (2015), *Telecommunications - SMS, Call, Internet - MI*, Harvard Dataverse v1.3 (`10.7910/DVN/EGZHFV`), licensed under **ODbL 1.0** ([Open Data Commons](https://opendatacommons.org/licenses/odbl/1-0/)), **from BigDataChallenge contest** ([http://theodi.fbk.eu/](http://theodi.fbk.eu/)). Keep software licensing and ODbL data terms separate.
- **Limitations:**
  - Only one real cataloged day (`2013-11-01`) was downloaded locally via Harvard's guestbook; 2- and 7-day real benchmarks await additional guestbook-approved downloads.
  - All services run on single-node local Docker Compose (`Kafka` replication factor `1`, `Spark` `local[2]`, `Airflow` `LocalExecutor`), suited for local reproducibility rather than multi-node production HA.
  - Activity values are proportional intensity units and cannot establish absolute bytes, exact call counts, subscriber counts, or network congestion.
  - MinIO Community upstream is archived (`9e49d5e7`); the project pins and builds from that source commit for local S3-compatible storage.
