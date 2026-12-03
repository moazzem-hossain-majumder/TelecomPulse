# Phase 4 · PostgreSQL analytical warehouse

For a question such as “Which Milan squares recorded the most internet activity on 1 November?”, the warehouse joins a measurement to a square and a reporting date. Gold has already combined the country codes for each interval. Keep the UTC instant in the fact key so two occurrences of a local clock time during a daylight-saving change remain distinct.

```mermaid
erDiagram
    DIM_CELL ||--o{ FACT_NETWORK_ACTIVITY : identifies
    DIM_DATE ||--o{ FACT_NETWORK_ACTIVITY : dates
    DIM_TIME ||--o{ FACT_NETWORK_ACTIVITY : describes
    DIM_CELL { int cell_key PK int cell_id UK }
    DIM_DATE { int date_key PK date calendar_date UK int iso_weekday }
    DIM_TIME { int time_key PK int minute_of_day UK int hour_of_day }
    FACT_NETWORK_ACTIVITY { int cell_key PK,FK timestamptz event_time_utc PK int date_key FK int time_key FK bigint observation_count float internet_activity bigint internet_activity_coverage }
```

## What a row represents

- **dim_cell** holds one geographic grid square. PostgreSQL assigns its internal integer key. The original square identifier stays unique for lookups. The file provides no tower inventory, district name or historical region assignment.
- **dim_date** holds one loaded Milan calendar date and derives year, month and ISO weekday. **dim_time** holds 144 reusable ten-minute clock slots. A foreign key connects a fact to each dimension. The same local slot can appear on many dates.
- **fact_network_activity** holds one square at one UTC instant. The composite primary key enforces that grain. Each of the five activity sums has a count of contributing observations. A missing sum requires zero coverage. A measured zero can have positive coverage. The fact also retains the total number of contributing Silver observations. PostgreSQL stores sums in double precision to match Spark Gold.
- **load_receipt** holds the most recently committed warehouse load per date, including its Gold target, Delta version, source receipt fingerprint and reconciled metrics. A refresh updates the receipt after validation.

An **OLTP** system would record individual business transactions such as customer payments or plan changes and optimize short writes. This historical warehouse supports **OLAP**: scans, joins and grouped comparisons across many intervals. Keeping square and calendar attributes in dimensions avoids repeating descriptions on every fact. Star joins keep SQL readable for analysts. The DDL declares identity keys, unique business identifiers, foreign keys, measurement checks and indexes. [Warehouse DDL](../sql/ddl/warehouse.sql)

## Run one day locally

Start in the repository root. Complete the Gold date using the [lakehouse guide](lakehouse.md). On a fresh machine, copy .env.example to .env and set two different random passwords in TP_PG_ADMIN_PASSWORD and TP_WAREHOUSE_PASSWORD before the first database startup. They are already configured in this workspace. PostgreSQL initializes roles on first creation of its named volume. Changing an environment value later requires changing the corresponding database role's password as well.

```sh
docker compose build warehouse-load
docker compose up -d --wait minio warehouse
docker compose run --rm --no-deps warehouse-load --start 2013-11-01
docker compose run --rm --no-deps warehouse-load --start 2013-11-01
docker compose run --rm --no-deps warehouse-load --start 2013-11-01 --refresh
```

The image build adds psycopg 3.2.9 to the project's Spark runtime. The database uses pinned PostgreSQL 16.16 and a separate named volume. Only loopback port 15432 is published by default. The loader connects over the Compose network as tp_loader, which owns the analytical schema. The tp_analytics role has read access for the later dashboard.

The first run on a new database prints COMPLETE. The second checks the Gold receipt and prints SKIPPED. The last explicitly rereads Gold, stages and reconciles the date. Use --end for an inclusive date range. Each date commits separately. A failure on a later date leaves earlier dates available for retry. Use --target only when intentionally loading that lakehouse target into the same warehouse date.

## Follow one load

1. Read the selected day's Gold completion receipt under the shared lakehouse lock. Obtain a date-specific PostgreSQL advisory lock to serialize writers for that day. Matching receipt fingerprints let repeat runs skip the export.
2. Pin a Delta snapshot version and filter by activity_date. Spark writes temporary CSV parts inside the disposable driver container. Explicit UTC offsets preserve event instants. Python streams those parts in 1 MiB chunks through PostgreSQL COPY. Staging checks the unique square/instant key, ten-minute alignment and Milan reporting date.
3. Create missing dimension members, resolve each fact's surrogate keys and upsert facts. A corrected snapshot can remove a fact that has disappeared from the selected date. Matching facts keep their existing row versions.
4. Read back daily fact counts, underlying observation counts, five coverage counts and five sums. Compare counts exactly, and sums using relative tolerance 1e-9 or absolute tolerance 1e-10. Commit the receipt and data together. Any failed check rolls back changes to the date. A connection loss also releases its transaction lock. [Python loader](../src/warehouse/load.py) · [Load SQL](../sql/transformations/load_day.sql)

## Inspect the results and practice SQL

```sh
docker compose exec -T warehouse psql -X -U postgres -d telecompulse -c "SET ROLE tp_analytics" -c "SELECT calendar_date, delta_version, fact_rows, observations FROM warehouse.load_receipt"
docker compose exec -T warehouse psql -X -U postgres -d telecompulse -v ON_ERROR_STOP=1 -c "SET ROLE tp_analytics" -f /project/sql/analytics/network_activity.sql
docker compose exec -T warehouse psql -X -U postgres -d telecompulse -v ON_ERROR_STOP=1 -f /project/sql/examples/scd_type_2.sql
```

The analytics file includes filtering, grouping, inner and left joins, CTEs, ROW_NUMBER, LAG and LEAD. The hourly query retains hours without observations. The spike query requires consecutive measured ten-minute intervals for a comparison. EXPLAIN ANALYZE runs a square-and-time query and shows its execution plan. The fact primary key supports this lookup; the separate date/time index supports selective reports. A full-day aggregation may naturally scan the table. [Analytical SQL](../sql/analytics/network_activity.sql)

**SCD Type 2 teaching example.** The final command uses an invented planning area in temporary tables. A change closes the prior row's validity interval and opens the next with a new surrogate key. The interval includes its start and excludes its end, so an as-of lookup on the change date has one answer. Repeating the current value creates no extra version. The example rolls back, and real Milan dimensions contain only supported source attributes. [Example and assertions](../sql/examples/scd_type_2.sql)

## Verified results for 1 November 2013

Gold Delta version 0 loaded **1,439,982** facts representing **4,842,625** observations across **10,000** grid squares, one reporting date and 144 time slots. All five activity totals and coverage counts reconciled. A separate left-join check found zero facts with a missing dimension reference. Square 5161 ranked first for recorded internet activity, with a total of approximately 237,230.39 across 1,313 contributing observations. These are source activity units. The square-and-time query used the fact primary-key index and returned 144 rows for square 1.

The second load skipped the completed receipt. A forced refresh retained the original PostgreSQL row version for every fact. All 20 tests passed with MinIO, Spark and warehouse checks enabled, including an isolated correction, an adjacent date and rollback on reconciliation failure.

## Troubleshooting and exercises

- If the database is unreachable, run `docker compose ps` and `docker compose logs --tail 30 warehouse`. Check the project-specific port and private credentials. Use `docker compose stop warehouse` and `docker compose start warehouse` to stop and resume while keeping its volume.
- If Gold has no receipt for the requested date or target, complete the lakehouse step first. A reconciliation error leaves the previous committed state intact. Compare the source receipt with the staging error and rerun after correcting its cause.
- To repeat the full integration suite on Windows, set TELECOMPULSE_TEST_MINIO, TELECOMPULSE_TEST_SPARK and TELECOMPULSE_TEST_WAREHOUSE to 1 in PowerShell and run the project's virtual-environment Python with `-m pytest -q`. Use the running warehouse after its initial load. Correction and rollback tests use invented future dates inside a rolled-back transaction.
- **Exercise.** Change the analytics query from internet activity to incoming SMS and compare the top squares. Trace one fact through the three dimensions. Use the receipt to distinguish fact rows from underlying observations.
- **Interview practice.** Why include a UTC timestamp in the fact key? Which check catches a load that preserved row count but lost measured values? Why does an SCD Type 2 change need a new surrogate key?
