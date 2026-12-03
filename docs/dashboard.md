# Phase 7 · Metabase Open Source analytical dashboard

Metabase Open Source connects to the PostgreSQL star schema using a dedicated read-only login (`tp_metabase` inheriting `tp_analytics`) and stores its own application metadata in a separate PostgreSQL 16 database (`metabase-db`).

## Start and provision the dashboard

Configure the Metabase variables in `.env` (`TP_METABASE_PORT`, `TP_METABASE_DB_PASSWORD`, `TP_METABASE_WAREHOUSE_PASSWORD`, `TP_METABASE_ADMIN_EMAIL`, `TP_METABASE_ADMIN_PASSWORD`), then start the `dashboard` profile and run the idempotent setup/verification command:

```powershell
docker compose --profile dashboard up -d --wait metabase
.\.venv\Scripts\python -m src.dashboard.metabase --date 2013-11-01 --cell-id 5161
```

Open [Metabase](http://localhost:13000) and sign in with `TP_METABASE_ADMIN_EMAIL` and `TP_METABASE_ADMIN_PASSWORD`.

## Dashboard cards and filters

Dashboard **TelecomPulse · Milan Network Activity** exposes two top-level filters wired to all five cards:

- **Source Date (`source_date`)** — defaults to `2013-11-01` (`dim_date.calendar_date`, Milan reporting date).
- **Grid Square (`cell_id`)** — optional integer square filter (`dim_cell.cell_id`).

| Card | Purpose | Key columns & coverage |
| --- | --- | --- |
| **Daily Summary & Coverage** | Overall facts, observations, active squares, and totals | `internet_activity_units`, `internet_observations`, `call_in_observations`, `call_out_observations` |
| **Hourly Network Activity (Milan Local Time)** | 24-hour distribution (`generate_series(0, 23)` `LEFT JOIN`) | Retains hours with zero observations; pairs activity sums with `internet_observations` |
| **Daily Call Intensity (Incoming vs Outgoing)** | Compares `call_in_units` and `call_out_units` per date | Keeps incoming and outgoing call directions in separate columns |
| **Top Squares by Internet Activity** | Top 10 squares ranked by `sum(internet_activity)` | Shows `contributing_observations` (`internet_activity_coverage`) beside source units |
| **Largest 10-Minute Internet Activity Spikes** | Adjacent 10-minute `LAG`/`LEAD`/`ROW_NUMBER` increase per square | Requires exact `10 minutes` interval gap and reports `contributing_observations` |

## Verify cards against SQL

`python -m src.dashboard.metabase` queries every Metabase card through `/api/card/<id>/query` and compares the returned rows against the exact same SQL executed directly via `psql` as `tp_metabase` (`ROLE tp_analytics`) for both the full day (`2013-11-01`) and a filtered square (`cell_id=5161`).

On **2013-11-01**:
- City-wide summary: `1,439,982` fact rows, `4,842,625` observations, `10,000` active squares, `82,479,246.59` internet activity units (`2,353,999` contributing observations).
- Top square: `cell_id = 5161` with `237,230.39` internet activity units across `1,313` contributing observations (`2,307` total observations over `144` intervals).
- Largest 10-minute spike: `cell_id = 4344` at `2013-11-01 18:40` Milan time (`+1,231.26` units from `226.67` to `1,457.94`, `2` contributing observations — illustrating why coverage counts matter beside spike totals).
- Filtered square `cell_id = 5161` spike: `2013-11-01 15:00` Milan time (`+1,219.82` units from `3,566.78` to `4,786.6`, `16` contributing observations).

## Units, coverage, and attribution

All five activity columns are **proportional source activity units**, not bytes, call counts, or network congestion measurements. An observed spike shows increased recorded activity rather than tower capacity exhaustion.

Data credit: Telecom Italia (2015), *Telecommunications - SMS, Call, Internet - MI*, Harvard Dataverse v1.3 (`10.7910/DVN/EGZHFV`), ODbL 1.0, `from BigDataChallenge contest` (`http://theodi.fbk.eu/`).

To include the Metabase read-only role and card-vs-SQL check in `pytest`, set `$env:TELECOMPULSE_TEST_METABASE = '1'`.

## Captured dashboard views (2013-11-01)

![Metabase dashboard for 2013-11-01 city-wide view](screenshots/metabase-dashboard.png)

![Metabase dashboard filtered to cell_id 5161 on 2013-11-01](screenshots/metabase-filtered-5161.png)
