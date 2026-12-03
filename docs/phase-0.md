# TelecomPulse · Phase 0 design

The first milestone is to follow one real observation from a Milan text file to a SQL result, then run the same input twice and explain why the answer stays the same. The eventual dashboard will let an analyst rank grid squares by recorded activity, compare hours and investigate spikes. Everything runs locally. GitHub Actions will test code against small labeled fixtures.

## Source and first exercise

Telecom Italia, 2015, *Telecommunications - SMS, Call, Internet - MI*, Harvard Dataverse, DOI 10.7910/DVN/EGZHFV. Include this citation, the ODbL notice and the publisher's credit on the data documentation and dashboard: [from BigDataChallenge contest](http://theodi.fbk.eu/). The license permits reuse and adaptation with attribution. Preserve original notices. Public use of an adapted database or a work derived from it carries share-alike obligations for the adapted database. Keep redistributed data open and keep the software license separate. [Dataset and terms](https://doi.org/10.7910/DVN/EGZHFV) · [ODbL 1.0](https://opendatacommons.org/licenses/odbl/1-0/) · [challenge background](https://datacollaboratives.org/cases/telecom-italias-big-data-challenge.html)

On 2 December 2026, the Dataverse metadata endpoint returned version 1.3 with 62 daily text files, 1 November 2013 through 1 January 2014 inclusive, totaling 20,804,803,507 bytes. File 2674255 is `sms-call-internet-mi-2013-11-01.txt`, 322,874,887 bytes (307.9 MiB), published MD5 `658c49f8e3c7910bd3bb2bafbf62cdce`. A direct request returned HTTP 400 requiring guestbook 96. Its published settings require an email address. These checks verify the catalog and the access restriction. File contents and row count still require a completed download. [Version metadata](https://dataverse.harvard.edu/api/datasets/:persistentId/versions/1.3?persistentId=doi:10.7910/DVN/EGZHFV) · [Guestbook](https://dataverse.harvard.edu/api/guestbooks/96)

1. Open the DOI, select that **single file**, choose its original download and complete Harvard's guestbook personally. The target is plain text. Keep the downloaded file outside the repository until Phase 1 adds Git ignore rules. There is no need to share your email in chat.
2. Check the byte size and published MD5 against the original bytes before opening or converting the file. A mismatch or a JSON/HTML response means the file is unusable. Record the DOI, version, file ID, filename and checksum in the sample provenance.
3. For the first parser exercise, stream the first 10,000 complete lines into a clearly labeled local subset. That cap is a design choice, not an observed row count. It bounds memory and makes debugging easy. File order can overrepresent a few squares, so use a **complete day** for the first analytical results. Later select additional daily files by inclusive start and end dates from the same catalog.

The publication describes the following positional fields. Our Python names are aliases. Phase 1 will inspect the delimiter, header presence, trailing empty fields, field order and actual values before defining the parser. [Original data descriptor](https://www.nature.com/articles/sdata201555)

1. **Square id** → `cell_id`, an integer identifying a geographic grid square. Several physical network sites may contribute.
2. **Time interval** → `interval_start_ms`, the start of a ten-minute interval in Unix milliseconds. Store an unambiguous UTC timestamp and derive reporting hours in Europe/Rome. Test date boundaries against actual file contents.
3. **Country code** → `country_code`, a telephone country identifier associated with the activity. Preserve the source code as text pending inspection. Geographic rankings use the Milan square.
4. **SMS-in activity** → `sms_in`, incoming message activity.
5. **SMS-out activity** → `sms_out`, outgoing message activity.
6. **Call-in activity** → `call_in`, received call activity.
7. **Call-out activity** → `call_out`, placed call activity.
8. **Internet traffic activity** → `internet_activity`, internet usage intensity.

The five measures are proportional activity values. Keep missing measures nullable. Rank and aggregate each measure with its own units and record its non-null coverage. The source cannot establish absolute bytes, exact call counts, network congestion, subscriber experience or tower capacity. Area names require a separately verified geographic lookup.

## Planned local architecture

```mermaid
flowchart TD
  F[Historical Milan files] --> B[Python batch reader]
  F --> P[Rate-limited Python replay]
  P --> K[Kafka] --> C[Python consumer]
  B --> R[MinIO Bronze: original file and manifest]
  C --> E[MinIO Bronze: replay envelopes and offsets]
  R --> S[PySpark validation and deduplication]
  E --> S
  S --> Q[Rejected and conflicting rows with reasons]
  S --> D[MinIO Silver: Delta on Parquet]
  D --> G[MinIO Gold: Delta aggregates]
  G --> W[PostgreSQL star schema]
  W --> M[Metabase]
  A[Airflow batch DAGs] -. schedules .-> B
  A -. coordinates .-> S
  A -. coordinates .-> G
  A -. validates .-> W
```

Bronze is the replayable evidence. Silver is a typed table of validated observations. Gold contains reporting aggregates. Parquet stores the columns efficiently. Delta adds a transaction log so readers can see a consistent table version. PostgreSQL serves SQL joins and enforces warehouse keys. A first fact row will represent **one Milan square per ten-minute interval**, summing over country codes with coverage counts. DimCell describes one square, DimDate one local calendar date and DimTime one local ten-minute clock slot. Retain the UTC interval in the fact key to distinguish repeated clock hours.

## Runtime and compatibility

Inspection found Windows 11 Pro, Ryzen 5 7500F (6 cores / 12 threads), 15.7 GiB usable RAM and about 0.36 GiB free at inspection. D: had 99.3 GiB free and C: 34.8 GiB. Ubuntu WSL2 works. The Linux Docker engine reported 29.9.2, Compose 5.6.1 and 7.6 GiB of VM memory. Seven unrelated containers were already running. Host Python is 3.12.8 and Git is 2.55.0. No Java executable appeared on the Windows PATH.

- **Foundation** uses a Python 3.12 virtual environment and Pytest. This isolates project packages. Stage estimates are under 1 GiB extra RAM and 1–2 GiB disk for one file, its sample and working copies.
- **Minimal lakehouse** starts MinIO and one short-lived Spark process with two local worker threads. Budget roughly 3–5 GiB available to Docker and 10–20 GiB disk including images. Start PostgreSQL for loading and Metabase for viewing. Keep durable volumes when stopping a service.
- **Full demonstration** adds Airflow and a single Kafka broker. Plan for 8–12 GiB available to Linux containers and 25–40 GiB disk for a small date range. These are initial estimates, not measured peaks. This machine's current allocation and workload favor staged execution. Check Docker's disk-image location first because free space on D: does not increase space on C:. Leave unrelated services under their owner's control.
- **Spark dependency family** targets PySpark/Spark 3.5.7, Java 17, Scala 2.12 and Delta 3.3.x. Spark documents Java 17 support and Delta lists Spark 3.5.x for this family. Use matching Scala artifacts, pin the Hadoop S3A connector to Spark's actual Hadoop version and use its matching AWS SDK. Test a MinIO write, read, merge and restart before locking the image. The S3 protocol here talks to localhost infrastructure. [Spark runtime](https://spark.apache.org/docs/3.5.7/) · [Delta compatibility](https://docs.delta.io/releases/)
- **Storage and streaming** use an immutable MinIO Community source revision built locally, PostgreSQL 16 and a single-node Kafka KRaft broker. PostgreSQL 16 and Apache Kafka 3.8.0 images already exist locally. Validate client produce/consume/restart against the chosen pinned broker. MinIO's upstream is archived and distributes Community source. Confirm the build and S3A behavior before adopting a revision and document the maintenance limitation. [MinIO upstream](https://github.com/minio/minio)
- **Orchestration and reporting** use Apache Airflow 3 in its own Linux image with release constraints and LocalExecutor, plus Metabase Open Source in a separate container with its own JVM. Use separate PostgreSQL databases and roles for Airflow metadata, Metabase settings and warehouse data. Smoke-test DAG scheduling, backfills and a read-only dashboard query. Exact Airflow, Metabase, MinIO, connector and client pins remain pending integration checks. Compose will use project-specific ports and volumes. [Airflow support policy](https://airflow.apache.org/docs/apache-airflow/stable/installation/supported-versions.html)

## Implementation and evidence for approval at each stage

1. **Foundations.** Add Git ignores before placing any raw file or local credentials under the project. Build the virtual environment, environment template, logging and inspector. Verify the checksum, inspect real rows and exercise missing fields and malformed lines in labeled unit fixtures. Deliver the sample recipe, schema observations and test output.
2. **Batch Bronze.** Land immutable originals with a checksum manifest and input counts. Start MinIO for the first real Bronze landing, then expand it in Phase 3. Confirm the same file submitted twice produces one completed ingestion. Interrupt between upload and manifest completion and verify safe recovery.
3. **Lakehouse.** Validate keys, timestamps, measure ranges and field counts. Separate exact duplicates from rows sharing a key but disagreeing on measures. Quarantine conflicts. Write Silver and Gold Delta tables, partition by date and serialize writers per table. Add a nullable field in a controlled migration. Rebuild from Bronze into a fresh target and compare. Benchmark real 1-, 2- and 7-day inputs when available, recording elapsed time, rows, bytes and memory.
4. **Warehouse.** Load dimensions and facts through staging and transactional upserts. Give dimensions internal numeric surrogate keys. Count Gold rows, check warehouse foreign keys and compare totals per date and metric with a documented numeric tolerance. Demonstrate SCD Type 2 in a clearly labeled teaching dimension with effective dates if genuine changing attributes are unavailable. Practice joins, CTEs, LAG/LEAD, ROW_NUMBER and index evaluation with EXPLAIN ANALYZE.
5. **Airflow.** Build five linked DAGs for ingestion, Silver, Gold, warehouse and quality. Pass the same logical data date between stages. Demonstrate a normal run, a controlled failure, delayed retry and historical backfill. Verify the warehouse result after retry.
6. **Streaming.** Replay real source lines at a configurable rate. Preserve historical event time separately from current processing time. Identify a source line by file checksum and line number. Persist accepted or rejected payloads before committing Kafka offsets. Kill the consumer after persistence and before offset commit, restart it, and reconcile the replay with batch Silver. This design expects at-least-once delivery.
7. **Dashboard.** Connect Metabase to PostgreSQL with a read-only role. Create date and square filters, hourly activity, daily call intensity and cell spike rankings. Compare cards to SQL and capture screenshots from the actual run. Distinguish an observed spike from evidence of congestion.
8. **CI and monitoring.** Run formatting, lint, unit tests, schema and Compose checks in GitHub Actions on small labeled fixtures. Store status, duration, accepted, rejected and duplicate counts in a local run report. Measure historical completeness against the requested interval and operational freshness against the most recent successful load. Test a local failure alert.
9. **Portfolio review.** Reproduce a full day from a clean project configuration, then add another date without a code change. Verify counts, reruns, recovery and dashboard queries. Finish the beginner quick start, detailed setup, diagrams, SQL walkthrough, troubleshooting, exercises and interview notes. Publish screenshots and benchmark figures only from recorded runs.

**Learning check.** If two rows have the same square and time but different country codes, why should Silver retain both? If a consumer crashes just after writing data, what happens on restart? Try tracing each case through the diagram. These two questions connect the grain of a record to the reliability of the pipeline.
