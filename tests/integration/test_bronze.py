"""Opt-in crash recovery test against a running project MinIO container."""

import hashlib
import json
import os
from datetime import date
from uuid import uuid4

import pytest

from src.ingestion import batch


@pytest.mark.skipif(os.getenv("TELECOMPULSE_TEST_MINIO") != "1", reason="requires local MinIO")
def test_upload_then_manifest_recovery(tmp_path, monkeypatch):
    client = batch.connect()
    bucket = "tp-test-" + uuid4().hex
    batch.ensure_bucket(client, bucket)
    source = tmp_path / "fixture.tsv"
    line = b"10\t1383260400000\t39\t2\t\t0\t1.0\t\n"
    payload = line * 2 + b"invalid\n"
    source.write_bytes(payload)
    entry = {"md5": hashlib.md5(payload).hexdigest(), "id": 0, "bytes": len(payload)}
    args = client, bucket, source, date(2013, 11, 1), entry, "test", tmp_path
    put = batch.put_new

    def interrupt(client, bucket, key, **options):
        if key.startswith("bronze/manifests/"):
            raise RuntimeError("simulated interruption")
        put(client, bucket, key, **options)

    try:
        with monkeypatch.context() as patch:
            patch.setattr(batch, "put_new", interrupt)
            with pytest.raises(RuntimeError, match="interruption"):
                batch.ingest(*args)
        objects = client.list_objects_v2(Bucket=bucket)["Contents"]
        assert len(objects) == 1
        original = objects[0]
        assert original["Key"].startswith("bronze/batch/")
        assert batch.ingest(*args) == "complete"
        with monkeypatch.context() as patch:
            patch.setattr(batch, "analyze", lambda *args: pytest.fail("unexpected second scan"))
            assert batch.ingest(*args) == "skipped"
        objects = client.list_objects_v2(Bucket=bucket)["Contents"]
        assert len(objects) == 2
        stored = next(obj for obj in objects if obj["Key"] == original["Key"])
        assert stored["LastModified"] == original["LastModified"]
        manifest = next(o["Key"] for o in objects if o["Key"].startswith("bronze/manifests/"))
        record = json.loads(client.get_object(Bucket=bucket, Key=manifest)["Body"].read())
        assert (record["source_rows"], record["duplicate_valid_rows"], record["rejected_rows"]) == (3, 1, 1)
        assert client.get_object(Bucket=bucket, Key=original["Key"])["Body"].read() == payload
        source.write_bytes(b"X" + payload[1:])
        with pytest.raises(ValueError, match="checksum"):
            batch.ingest(*args)
    finally:
        for obj in client.list_objects_v2(Bucket=bucket).get("Contents", []):
            client.delete_object(Bucket=bucket, Key=obj["Key"])
        client.delete_bucket(Bucket=bucket)
