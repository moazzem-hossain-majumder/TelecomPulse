# TelecomPulse continuation handoff

**Resume at Phase 6 after restoring the local Docker test baseline.** Work in the repository root. Use [README.md](README.md) for the portfolio narrative and [the approved roadmap](docs/phase-0.md) for architecture decisions. The last implementation checkpoint is `f66ea67` on `main`. This handoff covers the existing batch platform and the remaining deliverables for `telecompulse-data-engineering`.

## Do Phases 1–5 need more work?

Their planned single-day implementations are complete. The immediate outstanding item is **environment and integration verification**. While preparing the README, the live Airflow UI was available for all three screenshots. Later, Docker Desktop's Linux engine stopped responding and C: reported roughly 614 MiB free. The cause of the engine shutdown was not established. The subsequent suite returned 17 passes and four integration failures. Preserve the existing warehouse, MinIO and Airflow volumes when resolving the disk-space issue.

| Phase | Verified checkpoint | Follow-up |
| --- | --- | --- |
| 1 · Foundations | Publisher MD5 matched the 322,874,887-byte Milan original. The 10,000-row prefix was inspected. [Guide](docs/foundations.md) | Reuse the verified file in the ignored raw directory. For another machine, complete the Harvard guestbook and verify the original again. |
| 2 · Bronze | One original and one manifest survived a MinIO restart. A repeated load skipped the date; an interrupted fixture load recovered. [Guide](docs/batch-ingestion.md) | Recheck the MinIO integration after Docker recovery. Keep the batch manifest format compatible with existing data. |
| 3 · Lakehouse | An independent rebuild matched Silver, quarantine and Gold. The November day had zero conflicts, rejections or duplicates. [Guide](docs/lakehouse.md) | Recheck Spark integration. Real 2- and 7-day scale measurements still require additional cataloged files. |
| 4 · Warehouse | All five totals and coverage counts reconciled. A forced reload preserved the original fact row versions. SCD Type 2 uses a separate fictional example. [Guide](docs/warehouse.md) | Recheck the real warehouse receipt and integration test. Use the existing fact grain and read-only analytics role for the dashboard. |
| 5 · Airflow | Five linked DAGs completed. Missing input stopped ingestion. A retry succeeded and the corrected historical backfill reached live reconciliation. [Guide](docs/orchestration.md) | Recheck DAG imports and integration. The failed missing-file demonstration should remain visible in history. |

### First commands on resumption

1. Restore adequate space on the Docker storage drive and start Docker Desktop. The repository lives on D:, while this installation also uses C: for Docker. Avoid volume deletion or broad pruning. Confirm `docker version` returns a **server** version.
2. From the repository root, run the block below in PowerShell. The cataloged raw file, private .env and named volumes are local dependencies. On a fresh machine, use the setup guides first.

```powershell
docker compose --profile orchestration up -d airflow
.\.venv\Scripts\python scripts/airflow_run.py status
$env:TELECOMPULSE_TEST_MINIO = '1'
$env:TELECOMPULSE_TEST_SPARK = '1'
$env:TELECOMPULSE_TEST_WAREHOUSE = '1'
$env:TELECOMPULSE_TEST_AIRFLOW = '1'
.\.venv\Scripts\python -m pytest -q
docker compose exec -T airflow /opt/pipeline/bin/python -m src.orchestration.check quality 2013-11-01
```

The established baseline is **21 passing tests**, **1,439,982 facts**, and **4,842,625 observations**. The quality command also checks each measure's coverage and total. Investigate remaining failures before changing pipeline logic; record the new result and date in the README. Local evidence from completed phases is under `data/processed/`, including `phase5-airflow-verification.json`. That directory is ignored in Git.

## Where to do the remaining work

### Phase 6 · Replay actual historical records through Kafka

- Add a dedicated Compose profile for a single local Kafka KRaft broker. Verify and pin the broker and Python client versions. Put producer and consumer code in a new `src/streaming/` package and add configuration names to [.env.example](.env.example). Use project-specific ports and volumes.
- Stream lines from the verified daily original at a configurable rate. Include file checksum, line number, square ID and historical event time. Record processing time separately. Use the checksum and line number to recognize the same source event after replay.
- Validate the message schema. Persist accepted records and malformed messages with their reasons in distinct MinIO Bronze paths. Commit Kafka offsets only after durable writes. Keep [batch ingestion](src/ingestion/batch.py) and its receipts usable. Reuse the [Silver validation rules](src/transformations/frames.py) when comparing results.
- **Acceptance:** interrupt the consumer after persistence and before offset commit. Restart the same consumer group and show that every published source event is accounted for. Report redeliveries, rejected messages and distinct accepted events. Compare the same real subset to batch Silver and verify that replay did not double the warehouse totals. Document at-least-once delivery and its tested limits in `docs/streaming.md`.

### Phase 7 · Build the Metabase dashboard

- Add Metabase Open Source as an optional local Compose service with persistent application settings. Connect it to PostgreSQL using a login with the existing read-only analytics role. Use the [warehouse schema](sql/ddl/warehouse.sql) and [tested analytical SQL](sql/analytics/network_activity.sql).
- Build date and grid-square filters, an hourly activity chart, top internet-activity squares and a spike view. Show contributing observations where coverage affects interpretation. Use actual reporting dates and source activity units.
- **Acceptance:** verify filtered cards against SQL for the same interval. Capture the real dashboard using the shot list below. Save reproduction instructions in `docs/dashboard.md` and link them from the README.

### Phase 8 · CI and monitoring

- Add GitHub Actions under `.github/workflows/` for formatting, lint, pytest, SQL/schema and Compose checks. Keep fixtures small and explicitly labeled. The complete real dataset stays local.
- Extend the [existing quality checks](src/orchestration/check.py) and [Airflow status helper](scripts/airflow_run.py) into a local report showing status, records accepted/rejected, duplicates, duration and freshness. Distinguish recent pipeline execution from completeness of the requested historical interval.
- **Acceptance:** run the checks locally, exercise a controlled failure and verify the alert and recovery. Record actual CI status after the workflow has run on GitHub.

### Phase 9 · Reproduction and portfolio review

- Reproduce the pipeline from a clean project configuration using separate volumes or targets. Add a second real date without editing code. Recheck batch/replay reconciliation, warehouse keys, dashboard filters and restart behavior. Record measured results, runtime versions and resource use.
- Complete the README's final learning notes, résumé bullets, interview questions, licensing and limitations. Select a software license before publication; keep it distinct from the dataset's ODbL terms. Use the required GitHub repository name when publishing is authorized.
- **Acceptance:** another developer can follow the quick start and reproduce the documented result. Keep claims about scaling, delivery guarantees and telecom business impact within the evidence.

## Which screenshots belong in the README?

These three genuine Airflow PNGs are already embedded. Recapture them only when the UI or relevant evidence changes. Open the local Airflow UI after signing in, and keep passwords, tokens, connection strings and personal information outside the frame.

| Existing file | How to reproduce it | What the reader should see |
| --- | --- | --- |
| [Five DAGs](docs/screenshots/airflow-dags.png) | Open **Dags** and show all five TelecomPulse DAGs. | The batch stages, the Bronze schedule and latest run indicators. |
| [Run history](docs/screenshots/bronze-runs.png) | Open **tp_bronze → Runs** after the demonstrations. | A successful manual run, the deliberate missing-file failure and the successful backfill. |
| [Warehouse check](docs/screenshots/warehouse-reconciliation.png) | Open a successful **tp_quality → reconcile_live_facts → Logs**. Enable **Wrap** in Log Settings. | Success state and the log containing fact rows, observations, activity totals and coverage. |

**Remaining shots to take after implementation**

1. **Phase 6:** capture the terminal's real replay/restart summary once published and distinct persisted events have been reconciled. Include source date, replay count, redeliveries and rejected count. Crop away personal paths or secrets.
2. **Phase 7:** capture the full Metabase dashboard with the selected date, units and filter controls visible. Add one filtered square view beside its matching SQL result if it explains how to verify a card.
3. **Phase 8:** capture the monitoring report for a real controlled failure followed by recovery, with stage, timestamp and counts visible. Prefer a link to the actual GitHub Actions run for CI evidence.

Store new PNGs under `docs/screenshots/`. Use relative links, descriptive alt text and a caption stating the date and what the output demonstrates. There is no current Metabase dashboard screenshot. Terminal captures of routine installation steps add little to the existing phase guides.

Keep the stack local and free, preserve raw data and secrets outside Git, and proceed one approved phase at a time. Start with the runtime check above, then implement Kafka replay.
