"""Replay verified historical Milan lines into Kafka at a configurable rate."""

import argparse
from datetime import date, datetime, timezone
import hashlib
import json
import logging
import os
from pathlib import Path
from time import monotonic, sleep
from uuid import uuid4

from confluent_kafka import Producer
from dotenv import load_dotenv

from src.ingestion.batch import connect as connect_minio, ensure_bucket
from src.inspection import CATALOG, ROOT
from src.streaming.events import build_envelope

LOG = logging.getLogger("telecompulse.streaming.producer")


def verify_catalog_file(day: date, raw_dir: Path, catalog: dict) -> tuple[Path, dict]:
    filename = f"sms-call-internet-mi-{day}.txt"
    if filename not in catalog["files"]:
        raise ValueError(f"date absent from catalog: {day}")
    entry = catalog["files"][filename]
    source = raw_dir / filename
    if not source.is_file():
        raise FileNotFoundError(f"missing source file: {source}")
    if source.stat().st_size != entry["bytes"]:
        raise ValueError(f"size differs from catalog: {filename}")
    with source.open("rb") as stream:
        if hashlib.file_digest(stream, "md5").hexdigest() != entry["md5"]:
            raise ValueError(f"checksum differs from catalog: {filename}")
    return source, entry


def replay_file(
    producer,
    source: Path,
    day: date,
    source_md5: str,
    topic: str,
    rate: float = 500.0,
    limit: int | None = None,
    start_line: int = 1,
    inject_malformed: int = 0,
    run_id: str | None = None,
) -> dict:
    """Publish verified lines from source to Kafka and return the run summary."""
    if start_line < 1:
        raise ValueError("start_line must be >= 1")
    if limit is not None and limit <= 0:
        raise ValueError("limit must be positive")
    if rate < 0:
        raise ValueError("rate must be non-negative")
    if inject_malformed < 0:
        raise ValueError("inject_malformed must be non-negative")

    run_id = run_id or f"prod-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}-{uuid4().hex[:8]}"
    started = monotonic()
    delivery_errors: list[str] = []

    def on_delivery(err, _msg):
        if err is not None:
            delivery_errors.append(str(err))

    published_source = 0
    first_line = None
    last_line = None
    next_emit = started

    with source.open("rb") as stream:
        for line_number, line in enumerate(stream, 1):
            if line_number < start_line:
                continue
            if limit is not None and published_source >= limit:
                break
            envelope = build_envelope(line, day, source_md5, line_number)
            key = str(envelope["cell_id"] or "unknown").encode("utf-8")
            payload = json.dumps(envelope, separators=(",", ":")).encode("utf-8")
            while True:
                try:
                    producer.produce(topic, key=key, value=payload, on_delivery=on_delivery)
                    break
                except BufferError:
                    producer.poll(0.05)
            producer.poll(0)
            published_source += 1
            if first_line is None:
                first_line = line_number
            last_line = line_number
            if rate > 0:
                next_emit += 1.0 / rate
                delay = next_emit - monotonic()
                if delay > 0:
                    sleep(delay)

    for idx in range(1, inject_malformed + 1):
        synthetic_line = 900_000_000 + idx
        bad_raw = b"bad_cell\tnot_a_timestamp\t39\t-5\t\t\t\t\n" if idx % 2 else b"malformed_only_two\tfields\n"
        envelope = build_envelope(bad_raw, day, source_md5, synthetic_line)
        payload = json.dumps(envelope, separators=(",", ":")).encode("utf-8")
        producer.produce(topic, key=b"malformed", value=payload, on_delivery=on_delivery)
        producer.poll(0)

    remaining = producer.flush(30.0)
    if remaining > 0:
        raise RuntimeError(f"{remaining} Kafka messages failed to flush before timeout")
    if delivery_errors:
        raise RuntimeError(f"Kafka delivery errors: {delivery_errors[:3]}")

    elapsed = round(monotonic() - started, 3)
    return {
        "run_id": run_id,
        "topic": topic,
        "source_date": str(day),
        "source_filename": source.name,
        "source_md5": source_md5,
        "start_line": first_line,
        "end_line": last_line,
        "published_source_events": published_source,
        "injected_malformed_events": inject_malformed,
        "published_total": published_source + inject_malformed,
        "rate_per_sec": rate,
        "elapsed_seconds": elapsed,
        "recorded_at_utc": datetime.now(timezone.utc).isoformat(),
    }


def record_published_receipt(minio_client, bucket: str, summary: dict) -> str:
    key = f"bronze/streaming/published/date={summary['source_date']}/{summary['source_md5']}/{summary['run_id']}.json"
    minio_client.put_object(
        Bucket=bucket,
        Key=key,
        Body=json.dumps(summary, indent=2).encode("utf-8"),
        ContentType="application/json",
    )
    return key


def main(argv=None):
    load_dotenv(ROOT / ".env")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--date", default="2013-11-01", type=date.fromisoformat)
    parser.add_argument("--limit", type=int, help="maximum source lines to replay")
    parser.add_argument("--start-line", type=int, default=1)
    parser.add_argument("--rate", type=float, default=float(os.getenv("TP_REPLAY_RATE", "500")))
    parser.add_argument("--topic", default=os.getenv("TP_KAFKA_TOPIC", "telecompulse.milan.activity"))
    parser.add_argument("--bootstrap", default=os.getenv("TP_KAFKA_BOOTSTRAP", "127.0.0.1:19092"))
    parser.add_argument(
        "--inject-malformed",
        type=int,
        default=0,
        help="optional count of malformed envelopes for rejection verification",
    )
    parser.add_argument("--no-receipt", action="store_true", help="skip writing MinIO published summary")
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=os.getenv("TELECOMPULSE_LOG_LEVEL", "INFO").upper(), format="%(levelname)s %(name)s %(message)s"
    )
    catalog = json.loads(CATALOG.read_text(encoding="utf-8"))
    raw_dir = ROOT / os.getenv("TELECOMPULSE_RAW_DIR", "data/raw")
    source, entry = verify_catalog_file(args.date, raw_dir, catalog)

    producer = Producer(
        {
            "bootstrap.servers": args.bootstrap,
            "acks": "all",
            "enable.idempotence": True,
            "linger.ms": 5,
        }
    )
    summary = replay_file(
        producer,
        source,
        args.date,
        entry["md5"],
        args.topic,
        rate=args.rate,
        limit=args.limit,
        start_line=args.start_line,
        inject_malformed=args.inject_malformed,
    )
    if not args.no_receipt:
        client = connect_minio()
        bucket = os.getenv("TELECOMPULSE_BUCKET", "telecompulse")
        ensure_bucket(client, bucket)
        summary["receipt_key"] = record_published_receipt(client, bucket, summary)
    print(json.dumps(summary, indent=2), flush=True)


if __name__ == "__main__":
    main()
