"""Opt-in integration test: Kafka interrupt-before-commit, restart, redelivery, and reconciliation."""
from datetime import date
import hashlib
import os
from uuid import uuid4

from confluent_kafka import Consumer, Producer
from confluent_kafka.admin import AdminClient, NewTopic
from dotenv import load_dotenv
import pytest

from src.ingestion.batch import connect as connect_minio, ensure_bucket
from src.inspection import ROOT
from src.streaming.consumer import InterruptedBeforeCommit, consume_events
from src.streaming.producer import record_published_receipt, replay_file
from src.streaming.reconcile import reconcile_replay

ROW = b"5161\t1383260400000\t39\t1.5\t\t0\t2.25\t10.0\n"


@pytest.mark.skipif(os.getenv("TELECOMPULSE_TEST_KAFKA") != "1", reason="requires running Kafka and MinIO")
def test_kafka_interrupt_before_commit_recovers_on_restart(tmp_path):
    load_dotenv(ROOT / ".env")
    bootstrap = os.getenv("TP_KAFKA_BOOTSTRAP", "127.0.0.1:19092")
    topic = "tp-test-" + uuid4().hex[:12]
    group = "tp-group-" + uuid4().hex[:12]
    bucket = "tp-test-" + uuid4().hex[:12]

    admin = AdminClient({"bootstrap.servers": bootstrap})
    futures = admin.create_topics([NewTopic(topic, num_partitions=1, replication_factor=1)])
    futures[topic].result(timeout=15)

    minio = connect_minio()
    ensure_bucket(minio, bucket)

    day = date(2013, 11, 1)
    content = ROW + ROW.replace(b"\t39\t", b"\t44\t") + ROW.replace(b"5161", b"5162")
    source = tmp_path / "sms-call-internet-mi-2013-11-01.txt"
    source.write_bytes(content)
    md5 = hashlib.md5(content).hexdigest()

    try:
        producer = Producer({"bootstrap.servers": bootstrap, "acks": "all"})
        pub_summary = replay_file(producer, source, day, md5, topic, rate=0, inject_malformed=2)
        record_published_receipt(minio, bucket, pub_summary)

        def make_consumer():
            return Consumer({
                "bootstrap.servers": bootstrap,
                "group.id": group,
                "enable.auto.commit": False,
                "auto.offset.reset": "earliest",
            })

        # Persist batch 1 (2 messages) to MinIO and crash before committing Kafka offsets.
        with pytest.raises(InterruptedBeforeCommit):
            consume_events(
                make_consumer(),
                minio,
                bucket,
                topic,
                group,
                expected_date=day,
                md5_hint=md5,
                batch_size=2,
                idle_seconds=2.0,
                interrupt_after_batches=1,
            )

        # Restart same consumer group: uncommitted batch 1 is redelivered, then all offsets commit.
        resumed = consume_events(
            make_consumer(),
            minio,
            bucket,
            topic,
            group,
            expected_date=day,
            md5_hint=md5,
            batch_size=2,
            idle_seconds=2.5,
        )
        assert resumed["batches_committed"] >= 1

        report = reconcile_replay(minio, bucket, day, md5, source_file=source)
        assert report["all_published_accounted_for"] is True
        assert report["distinct_accepted_events"] == 3
        assert report["distinct_rejected_events"] == 2
        assert report["total_redeliveries"] >= 2
        assert report["matched_source_lines"] == 3
    finally:
        for page in minio.get_paginator("list_objects_v2").paginate(Bucket=bucket):
            for obj in page.get("Contents", []):
                minio.delete_object(Bucket=bucket, Key=obj["Key"])
        minio.delete_bucket(Bucket=bucket)
        try:
            admin.delete_topics([topic])[topic].result(timeout=10)
        except Exception:
            pass
