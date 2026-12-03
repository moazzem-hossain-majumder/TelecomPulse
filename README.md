# TelecomPulse — End-to-End Telecom Data Lakehouse

TelecomPulse follows historical mobile activity in Milan from original daily files to a local PostgreSQL analytical warehouse. Phase 1 provides a Python inspector. It checks a downloaded file against Harvard's published catalog and extracts a reproducible prefix for learning. Airflow orchestration, Kafka replay and the dashboard are later milestones. [Architecture and roadmap](docs/phase-0.md)

Phase 2 adds a Python batch loader and a local MinIO service. The loader checks each complete source file, stores its original bytes, and publishes a JSON manifest with validation and duplicate counts. A date range can resume from its completed files. [Run and inspect Bronze ingestion](docs/batch-ingestion.md)

Phase 3 transforms Bronze files with PySpark and stores date-partitioned Delta tables in MinIO. On 1 November 2013, 4,842,625 Silver observations produced 1,439,982 Gold rows, each describing one Milan square in a ten-minute interval. Gold preserves the number of observations contributing to each activity measure. [Run, rebuild and verify the lakehouse](docs/lakehouse.md)

Phase 4 loads completed Gold dates into a PostgreSQL star schema. The verified Milan day contains 1,439,982 facts across 10,000 squares. A repeat load skipped the completed date, and a forced refresh reconciled the same data without creating new fact row versions. [Warehouse setup, schema and SQL exercises](docs/warehouse.md)

## Quick start on this Windows machine

Open PowerShell in the repository directory. A Python 3.12 virtual environment and local configuration already exist here. The following commands were tested from this directory.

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

**Credit.** Telecom Italia (2015), *Telecommunications - SMS, Call, Internet - MI*, Harvard Dataverse, version 1.3. Data are licensed under ODbL 1.0. [from BigDataChallenge contest](http://theodi.fbk.eu/) · [Dataset](https://doi.org/10.7910/DVN/EGZHFV) · [License](https://opendatacommons.org/licenses/odbl/1-0/)
