# Phase 5 · Schedule, retry and backfill the Milan pipeline

Airflow records which tasks ran, when they ran, which attempt succeeded and which tasks still depend on them. For TelecomPulse, the scheduled unit is a **source day**. A run made today can process a file from 2013. Airflow's execution clock and the historical measurements' event times have different meanings.

```mermaid
flowchart LR
    B[tp_bronze: verify file and ingest] --> S[tp_silver: transform observations]
    S --> G[tp_gold: aggregate and verify]
    G --> W[tp_warehouse: load one date]
    W --> Q[tp_quality: reconcile live facts]
```

Only the entry DAG has a clock schedule. Its explicit daily interval timetable uses the UTC interval start as the source filename date. Milan local time still defines the reporting day inside the data. The first and last source dates default to 2013-11-01. Catch-up schedules precisely the configured historical interval(s). Extend TP_AIRFLOW_END in your private .env when you have the corresponding source files, then recreate the Airflow service.

Each downstream DAG receives the source date and a chain identifier derived from the entry run and its date-resolution attempt. The stage runs the same Python or Spark entry point used in earlier phases. A separate task checks its published receipt. The final stage reads the live PostgreSQL fact table and reconciles the observation counts, five coverage counts and five activity sums against the Gold receipt. A parent task defers while its child runs, giving the single worker slot back to the scheduler. The entry run can succeed only after downstream quality succeeds. [DAG definitions](../dags/telecompulse.py) · [Validation checks](../src/orchestration/check.py)

## Start the local scheduler

Use the repository root and the existing Phase 4 configuration. For a fresh setup add three different random private values to .env for TP_AIRFLOW_DB_PASSWORD, TP_AIRFLOW_UI_PASSWORD and TP_AIRFLOW_SECRET. Use URL-safe characters for the database password and at least 32 random bytes for the signing secret. This workspace already has generated values.

```sh
docker compose --profile orchestration build airflow
docker compose --profile orchestration up -d airflow
docker compose ps
```

The build combines the official Airflow 3.2.2 Python 3.12 image with the project's pinned Spark and Java runtime. Pipeline packages use a separate Python virtual environment. The orchestration profile starts an internal PostgreSQL metadata database separate from the warehouse. Airflow uses LocalExecutor with one task slot. The API server serves the UI, the DAG processor imports the definitions, the scheduler selects runnable tasks and the triggerer resumes deferred tasks. The first build requires internet access. After building, these components run locally.

Open [Airflow](http://localhost:18080) and sign in as **admin** with TP_AIRFLOW_UI_PASSWORD from the private .env. Open **tp_bronze** and select a run. Inspect the graph, click a task, and select its logs and attempt number. The triggered-DAG link leads to the child run. A warehouse load logging SKIPPED is expected for an already completed partition. The final quality task still queries the live data. If you changed TP_AIRFLOW_PORT, use that port instead.

## Verified on the local deployment

- The scheduler processed the UTC interval starting 1 November 2013. All five DAGs succeeded. The existing partitions were reused and the final task queried the warehouse.
- A manual request for 2 November, whose cataloged file was absent locally, failed source validation on both attempts. It launched no downstream DAGs.
- The first backfill uncovered a child-run ID collision. Airflow reused the entry run ID for the completed interval. With the pass-specific identifier, backfill 2 triggered fresh children and completed all five DAGs. The deliberate retry failure appeared on cumulative source-check attempt 3; attempt 4 succeeded after the configured delay.
- The live reconciliation found 1,439,982 facts representing 4,842,625 observations. All five coverage counts matched exactly and all five activity totals matched within the warehouse tolerance. All 21 tests passed with the four integration switches enabled.

To reproduce the missing-file case while only the first day is available, use the manual helper with --date 2013-11-02. In the UI choose the failed validate_source task to read the missing path. The backfill example below exercises recovery on a valid source instead. To include the graph and pass-identity test in pytest, set TELECOMPULSE_TEST_AIRFLOW=1 alongside the existing MinIO, Spark and warehouse test settings.

## Recovery and monitoring

Source, transformation and verification tasks retry once after a 15-second delay. The same date and the same storage keys are used on each attempt. A permanently missing input stops the chain at source validation. To recover, place the original cataloged file in the raw directory and start a new root run for that date. Airflow 3.2.2 can reuse a scheduled run ID and continue its task attempt numbers during backfill. Including the date-resolution attempt gives each reprocessing pass fresh child runs. Each child's configuration retains the same chain identifier.

To inspect service startup, use `docker compose logs --tail 40 airflow`. For an import failure, use `docker compose exec -T airflow airflow dags list-import-errors`. For task failures, inspect the task attempt log for the failed command and its first error. Task logs persist in a named volume. The scheduler stores run state and timestamps in the metadata database. Stop just this orchestration profile's long-lived services with `docker compose stop airflow airflow-db`. Use the start command above to resume with the saved history.

The date checks read cataloged local files and published MinIO receipts. The last check also reads the main warehouse date. Keep warehouse loads using alternative lakehouse targets separate from this main-target workflow. Source and lakehouse checks leave missing or inconsistent receipts visible as errors.

**Practice.** Open the same task's first and second attempt logs. Identify what made the first attempt fail and what the retry reused. Follow the source date through each DAG. Explain why the entry DAG can wait for four children with only one worker slot.

## Trigger a date and inspect runs

The helper below calls the installed Airflow CLI with separate arguments so JSON survives PowerShell and Linux shell quoting. Run it from the repository root using your Phase 1 Python environment. The manual command starts a new entry run. The backfill command asks Airflow to reprocess a completed historical interval and intentionally fail its first source check once. Backfill uses the scheduler's interval date for each run in a range. The status command reads the latest 30 DAG runs from the local metadata database.

```powershell
.\.venv\Scripts\python scripts/airflow_run.py manual --date 2013-11-01
.\.venv\Scripts\python scripts/airflow_run.py backfill --date 2013-11-01 --demo-retry
.\.venv\Scripts\python scripts/airflow_run.py status
```

Run one demonstration at a time so the previous date has reached a terminal state before requesting a backfill. On Linux use .venv/bin/python. For an inclusive backfill range, add --end with the last configured, available date. Choosing completed reprocessing allows the same historical interval to be run again. A normal backfill omits --demo-retry. [Airflow backfill concepts](https://airflow.apache.org/docs/apache-airflow/3.2.2/core-concepts/backfill.html)
