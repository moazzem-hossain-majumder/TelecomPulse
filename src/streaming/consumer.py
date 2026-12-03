"""Consume Kafka replay events, persist MinIO Bronze payloads, then commit offsets."""
import argparse
from datetime import date, datetime, timezone
import json
import logging
import os
from uuid import uuid4

from confluent_kafka import Consumer, KafkaError, TopicPartition
from dotenv import load_dotenv

from src.ingestion.batch import connect as connect_minio, ensure_bucket
from src.inspection import ROOT
from src.streaming.events import validate_envelope

LOG = logging.getLogger("telecompulse.streaming.consumer")


class InterruptedBeforeCommit(RuntimeError):
    """Raised when simulating a crash after MinIO persistence and before Kafka offset commit."""


def _persist_batch(
    minio_client,
    bucket: str,
    day_hint: str,
    md5_hint: str,
    run_id: str,
    seq: int,
    accepted: list[dict],
    rejected: list[dict],
) -> tuple[str | None, str | None]:
    accepted_key = None
    rejected_key = None
    if accepted:
        first = accepted[0]
        d = first["source_date"]
        m = first["source_md5"]
        accepted_key = f"bronze/streaming/accepted/date={d}/{m}/{run_id}-seq{seq:05d}.jsonl"
        body = ("\n".join(json.dumps(row, separators=(",", ":")) for row in accepted) + "\n").encode("utf-8")
        minio_client.put_object(Bucket=bucket, Key=accepted_key, Body=body, ContentType="application/x-ndjson")
    if rejected:
        first = rejected[0]
        d = first.get("source_date") or day_hint
        m = first.get("source_md5") or md5_hint
        rejected_key = f"bronze/streaming/rejected/date={d}/{m}/{run_id}-seq{seq:05d}.jsonl"
        body = ("\n".join(json.dumps(row, separators=(",", ":")) for row in rejected) + "\n").encode("utf-8")
        minio_client.put_object(Bucket=bucket, Key=rejected_key, Body=body, ContentType="application/x-ndjson")
    return accepted_key, rejected_key


def _commit_and_record(
    consumer,
    minio_client,
    bucket: str,
    group_id: str,
    day_hint: str,
    md5_hint: str,
    run_id: str,
    seq: int,
    high_water: dict[tuple[str, int], int],
    accepted_count: int,
    rejected_count: int,
    accepted_key: str | None,
    rejected_key: str | None,
) -> str:
    offsets = [TopicPartition(topic, part, offset + 1) for (topic, part), offset in sorted(high_water.items())]
    consumer.commit(offsets=offsets, asynchronous=False)
    receipt = {
        "run_id": run_id,
        "sequence": seq,
        "consumer_group": group_id,
        "committed_at_utc": datetime.now(timezone.utc).isoformat(),
        "accepted_count": accepted_count,
        "rejected_count": rejected_count,
        "accepted_key": accepted_key,
        "rejected_key": rejected_key,
        "offsets": [
            {"topic": tp.topic, "partition": tp.partition, "next_offset": tp.offset}
            for tp in offsets
        ],
    }
    receipt_key = f"bronze/streaming/offsets/date={day_hint}/{md5_hint}/{group_id}/{run_id}-seq{seq:05d}.json"
    minio_client.put_object(
        Bucket=bucket,
        Key=receipt_key,
        Body=json.dumps(receipt, indent=2).encode("utf-8"),
        ContentType="application/json",
    )
    return receipt_key


def consume_events(
    consumer,
    minio_client,
    bucket: str,
    topic: str,
    group_id: str,
    expected_date: date | None = None,
    md5_hint: str = "unknown",
    batch_size: int = 1000,
    idle_seconds: float = 3.0,
    max_messages: int | None = None,
    interrupt_after_batches: int | None = None,
    run_id: str | None = None,
) -> dict:
    """Persist validated and rejected Kafka records to MinIO before committing offsets."""
    run_id = run_id or f"cons-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}-{uuid4().hex[:8]}"
    day_hint = str(expected_date) if expected_date else "unknown"
    assigned = False
    idle_polls = 0

    def on_assign(_consumer, partitions):
        nonlocal assigned, idle_polls
        if partitions:
            assigned = True
            idle_polls = 0

    consumer.subscribe([topic], on_assign=on_assign)

    accepted_batch: list[dict] = []
    rejected_batch: list[dict] = []
    high_water: dict[tuple[str, int], int] = {}

    total_consumed = 0
    total_accepted = 0
    total_rejected = 0
    batches_persisted = 0
    batches_committed = 0
    poll_timeout = 0.25
    wait_polls = 0

    def flush_batch():
        nonlocal batches_persisted, batches_committed, total_accepted, total_rejected
        if not accepted_batch and not rejected_batch:
            return
        batches_persisted += 1
        seq = batches_persisted
        accepted_key, rejected_key = _persist_batch(
            minio_client, bucket, day_hint, md5_hint, run_id, seq, accepted_batch, rejected_batch
        )
        total_accepted += len(accepted_batch)
        total_rejected += len(rejected_batch)
        if interrupt_after_batches is not None and batches_persisted >= interrupt_after_batches:
            raise InterruptedBeforeCommit(
                f"Simulated interruption after persisting batch {seq} "
                f"(accepted={len(accepted_batch)}, rejected={len(rejected_batch)}) before Kafka offset commit"
            )
        _commit_and_record(
            consumer,
            minio_client,
            bucket,
            group_id,
            day_hint,
            md5_hint,
            run_id,
            seq,
            high_water,
            len(accepted_batch),
            len(rejected_batch),
            accepted_key,
            rejected_key,
        )
        batches_committed += 1
        accepted_batch.clear()
        rejected_batch.clear()
        high_water.clear()

    try:
        while True:
            if max_messages is not None and total_consumed >= max_messages:
                break
            msg = consumer.poll(poll_timeout)
            if msg is None:
                if accepted_batch or rejected_batch:
                    flush_batch()
                    idle_polls = 0
                    continue
                if not assigned:
                    wait_polls += 1
                    if wait_polls * poll_timeout >= max(idle_seconds, 15.0):
                        break
                    continue
                idle_polls += 1
                if idle_polls * poll_timeout >= idle_seconds:
                    break
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                raise RuntimeError(f"Kafka consumer error: {msg.error()}")

            idle_polls = 0
            total_consumed += 1
            now_utc = datetime.now(timezone.utc).isoformat()
            ok, record, _reason = validate_envelope(
                msg.value(), expected_date=expected_date, consumed_at_utc=now_utc
            )
            record["kafka_topic"] = msg.topic()
            record["kafka_partition"] = msg.partition()
            record["kafka_offset"] = msg.offset()
            tp_key = (msg.topic(), msg.partition())
            high_water[tp_key] = max(high_water.get(tp_key, -1), msg.offset())
            if ok:
                accepted_batch.append(record)
            else:
                rejected_batch.append(record)

            if len(accepted_batch) + len(rejected_batch) >= batch_size:
                flush_batch()

        flush_batch()
    finally:
        consumer.close()

    return {
        "run_id": run_id,
        "topic": topic,
        "consumer_group": group_id,
        "total_consumed": total_consumed,
        "accepted_persisted": total_accepted,
        "rejected_persisted": total_rejected,
        "batches_persisted": batches_persisted,
        "batches_committed": batches_committed,
        "finished_at_utc": datetime.now(timezone.utc).isoformat(),
    }


def main(argv=None):
    load_dotenv(ROOT / ".env")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--date", default="2013-11-01", type=date.fromisoformat)
    parser.add_argument("--md5-hint", default="658c49f8e3c7910bd3bb2bafbf62cdce")
    parser.add_argument("--topic", default=os.getenv("TP_KAFKA_TOPIC", "telecompulse.milan.activity"))
    parser.add_argument("--group", default=os.getenv("TP_KAFKA_GROUP", "telecompulse-bronze-consumer"))
    parser.add_argument("--bootstrap", default=os.getenv("TP_KAFKA_BOOTSTRAP", "127.0.0.1:19092"))
    parser.add_argument("--batch-size", type=int, default=1000)
    parser.add_argument("--idle-seconds", type=float, default=4.0)
    parser.add_argument("--max-messages", type=int)
    parser.add_argument("--interrupt-after-batches", type=int,
                        help="persist N batches to MinIO and exit nonzero before committing Kafka offsets")
    args = parser.parse_args(argv)

    logging.basicConfig(level=os.getenv("TELECOMPULSE_LOG_LEVEL", "INFO").upper(),
                        format="%(levelname)s %(name)s %(message)s")
    minio_client = connect_minio()
    bucket = os.getenv("TELECOMPULSE_BUCKET", "telecompulse")
    ensure_bucket(minio_client, bucket)

    consumer = Consumer({
        "bootstrap.servers": args.bootstrap,
        "group.id": args.group,
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
    })
    try:
        summary = consume_events(
            consumer,
            minio_client,
            bucket,
            args.topic,
            args.group,
            expected_date=args.date,
            md5_hint=args.md5_hint,
            batch_size=args.batch_size,
            idle_seconds=args.idle_seconds,
            max_messages=args.max_messages,
            interrupt_after_batches=args.interrupt_after_batches,
        )
    except InterruptedBeforeCommit as exc:
        parser.exit(2, f"{exc}\n")
    print(json.dumps(summary, indent=2), flush=True)


if __name__ == "__main__":
    main()
