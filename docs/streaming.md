# Phase 6 · Replay historical Milan records through Kafka

Streaming replay exercises event-time vs. processing-time separation, schema validation with dead-letter persistence, and **at-least-once** delivery across a crash between MinIO persistence and Kafka offset commit. Batch ingestion (`src/ingestion/batch.py`) and its Bronze manifests remain unchanged.

```mermaid
flowchart LR
    F[Verified Milan text file] --> P[Rate-limited Kafka producer]
    P -->|telecompulse.milan.activity| K[Apache Kafka 3.8.0 KRaft]
    K --> C[Manual-commit consumer]
    C -->|valid| A[MinIO Bronze streaming accepted]
    C -->|invalid| R[MinIO Bronze streaming rejected]
    A --> O[Synchronous Kafka offset commit]
    R --> O
    A -. reconcile subset .-> S[Batch Silver Delta and PostgreSQL warehouse]
```

## Run the Kafka profile locally

Start the single-node Kafka KRaft broker alongside MinIO from the repository root:

```powershell
docker compose --profile streaming up -d --wait kafka
docker compose up -d minio
.\.venv\Scripts\python -m pip install -r requirements.txt
```

The broker is pinned to `apache/kafka:3.8.0` on loopback port `19092` (`TP_KAFKA_PORT`) with persistent volume `kafka-data`. The Python client is pinned to `confluent-kafka==2.16.2` (`tzdata==2026.6` provides `Europe/Rome` timezone rules on Windows).

## Replay, interrupt, restart, and reconcile

1. **Replay verified lines at a bounded rate.** The producer verifies the local catalog file's byte length and MD5, wraps each line with `(source_md5, line_number)`, `cell_id`, `interval_start_ms`, `event_time_utc`, and `produced_at_utc`, and records a producer receipt in MinIO:

```powershell
.\.venv\Scripts\python -m src.streaming.producer --date 2013-11-01 --limit 5000 --rate 1000 --inject-malformed 3
```

2. **Simulate a crash before offset commit.** The consumer validates each envelope using the Silver rules (including Milan local date boundaries and finite nonnegative measures), writes accepted and rejected JSONL batches to separate MinIO Bronze paths, and only then commits Kafka offsets synchronously. Passing `--interrupt-after-batches 2` persists batch 2 to MinIO and exits nonzero before committing its offsets:

```powershell
.\.venv\Scripts\python -m src.streaming.consumer --date 2013-11-01 --batch-size 1000 --interrupt-after-batches 2
```

3. **Restart the same consumer group and reconcile.** Restarting `telecompulse-bronze-consumer` replays the uncommitted batch plus all remaining events. Reconciliation deduplicates by `(source_md5, line_number)` and checks every published event against the local source file:

```powershell
.\.venv\Scripts\python -m src.streaming.consumer --date 2013-11-01 --batch-size 1000 --idle-seconds 3
.\.venv\Scripts\python -m src.streaming.reconcile --date 2013-11-01 --output data/processed/streaming-reconcile-2013-11-01.json
```

4. **Compare against batch Silver and the warehouse.** Run the Spark cross-check against `lakehouse/main/silver` and PostgreSQL `warehouse.fact_network_activity`:

```powershell
docker compose run --rm --no-deps --entrypoint /opt/spark/bin/spark-submit warehouse-load --master "local[2]" --driver-memory 1200m /project/src/streaming/reconcile_silver.py 2013-11-01
```

## Delivery guarantees and tested limits

- **At-least-once semantics:** Because MinIO `put_object` completes before `consumer.commit(asynchronous=False)`, a crash in between causes Kafka to redeliver the uncommitted batch on restart. Downstream consumers must deduplicate by `(source_md5, line_number)` (or `event_id`).
- **Observed verification (2013-11-01 subset):** Publishing `5,000` real lines at `1,000` events/s plus `3` injected malformed envelopes (`5,003` total) and interrupting after batch 2 produced `6,000` persisted accepted rows (`5,000` distinct events + `1,000` redeliveries) and `3` persisted rejected events (`2` `cell_id`, `1` `field_count`). All `5,000` distinct events matched both the original file and batch Silver Delta, while the PostgreSQL warehouse remained at `1,439,982` facts and `4,842,625` observations.
- **Tested limits:** Single-broker KRaft (`replication_factor=1`, `num_partitions=3`) validates local durability and replay semantics on one host; it does not provide multi-broker fault tolerance or automatic horizontal scaling. High replay rates over the entire 4.84M-line file should adjust `--batch-size` and `--rate` to match local disk I/O.

To include the Kafka crash-recovery test in `pytest`, set `$env:TELECOMPULSE_TEST_KAFKA = '1'` alongside the existing integration switches.
