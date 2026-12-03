# Phase 8 · CI checks and operational monitoring

TelecomPulse separates **CI validation** (offline unit tests, linting, formatting, SQL schema/SCD2 checks, and Compose validation in GitHub Actions) from **local pipeline monitoring** (reconciling MinIO receipts, PostgreSQL warehouse loads, and Airflow execution history).

## Continuous integration

The workflow at [ci.yml](../.github/workflows/ci.yml) runs two jobs on every push and pull request to `main`:

1. **`lint-and-unit-tests`** installs `requirements.txt` and `ruff==0.17.6`, checks lint (`ruff check src scripts dags tests`) and formatting, executes `pytest -q` against small labeled fixtures (no Harvard raw download required), and verifies `config/milan-v1.3.json` and `dags/telecompulse.py` syntax.
2. **`sql-and-compose`** validates `docker compose` across all five profiles (`lakehouse`, `warehouse`, `orchestration`, `streaming`, `dashboard`) with dummy CI variables, then spins up `postgres:16` to execute `infra/postgres/init.sql`, `sql/ddl/warehouse.sql`, `sql/examples/scd_type_2.sql`, and `sql/analytics/network_activity.sql` as the read-only `tp_metabase` role.

Verified GitHub Actions run: [TelecomPulse CI run 47088693464](https://github.com/moazzem-hossain-majumder/TelecomPulse/actions/runs/47088693464) (`lint-and-unit-tests`: `success`, `sql-and-compose`: `success`).

## Local monitoring and alerting

`src/orchestration/monitor.py` (exposed through `scripts/airflow_run.py report`) inspects each requested date across Bronze, Silver, Gold, and live PostgreSQL reconciliation while separately checking Airflow run state and `warehouse.load_receipt.loaded_at` operational freshness:

```powershell
.\.venv\Scripts\python scripts/airflow_run.py report --date 2013-11-01 --end 2013-11-01 --fail-on-alert --output data/processed/monitoring-report.json
```

Why separate **operational freshness** from **historical completeness**? In a historical backfill pipeline, a recent Airflow execution for `2013-11-01` can succeed minutes ago (`recent_execution_succeeded = true`, low `freshness_age_seconds`) while `2013-11-02` in a requested `[2013-11-01, 2013-11-02]` interval is missing (`completeness_pct = 50.0`). Conversely, all requested historical days can be `100%` complete even if no fresh run occurred within `--max-staleness-hours`.

## Controlled failure and recovery exercise

1. **Trigger a controlled failure** by requesting `2013-11-02` (absent locally) or reporting `[2013-11-01, 2013-11-02]` with `--fail-on-alert`. Airflow records `tp_bronze` `failed` at `validate_source`, and `scripts/airflow_run.py report` exits with code `2` and `alert.status = "ALERT"`.
2. **Recover** by triggering a valid run for `2013-11-01` (`scripts/airflow_run.py manual --date 2013-11-01`), waiting for `tp_quality` to succeed, and re-running the report for `[2013-11-01, 2013-11-01]` (`alert.status = "OK"`, `completeness_pct = 100.0`, exit `0`).

![Monitoring report output showing controlled failure alert on 2013-11-02 followed by healthy recovery on 2013-11-01](screenshots/monitoring-report.png)
