"""Land cataloged daily Milan originals and commit a per-file Bronze manifest."""

import argparse
import base64
import hashlib
import json
import logging
import os
import sqlite3
from contextlib import closing
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic

import boto3
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError
from dotenv import load_dotenv

from src.inspection import CATALOG, ROOT, inspect_row

LOG = logging.getLogger("telecompulse.batch")


def connect():
    load_dotenv(ROOT / ".env")
    return boto3.client(
        "s3",
        endpoint_url=os.getenv("TELECOMPULSE_S3_ENDPOINT") or
        f"http://127.0.0.1:{os.getenv('TELECOMPULSE_MINIO_PORT', '19000')}",
        aws_access_key_id=os.environ["MINIO_ROOT_USER"],
        aws_secret_access_key=os.environ["MINIO_ROOT_PASSWORD"],
        region_name="us-east-1",
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
    )


def ensure_bucket(client, bucket):
    try:
        client.head_bucket(Bucket=bucket)
    except ClientError as error:
        if error.response["ResponseMetadata"]["HTTPStatusCode"] != 404:
            raise
        try:
            client.create_bucket(Bucket=bucket)
        except ClientError as conflict:
            if conflict.response["Error"]["Code"] != "BucketAlreadyOwnedByYou":
                raise


def head(client, bucket, key):
    try:
        return client.head_object(Bucket=bucket, Key=key)
    except ClientError as error:
        if error.response["ResponseMetadata"]["HTTPStatusCode"] != 404:
            raise
        return None


def put_new(client, bucket, key, **options):
    """Publish once. A concurrent uploader may already have published this key."""
    try:
        client.put_object(Bucket=bucket, Key=key, IfNoneMatch="*", **options)
    except ClientError as error:
        if error.response["ResponseMetadata"]["HTTPStatusCode"] != 412:
            raise


def analyze(source, expected_md5, scratch):
    """Validate all rows and count repeated valid lines with a disk-backed sort."""
    started = monotonic()
    rows = rejected = 0
    examples = []
    checksum = hashlib.md5(usedforsecurity=False)
    scratch.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=scratch) as work, closing(
        sqlite3.connect(Path(work) / "rows.sqlite")
    ) as db, source.open("rb") as stream:
        db.execute("CREATE TABLE observations (digest BLOB NOT NULL)")
        for rows, line in enumerate(stream, 1):
            checksum.update(line)
            try:
                inspect_row(line)
            except ValueError as error:
                rejected += 1
                if len(examples) < 20:
                    examples.append({"line": rows, "reason": str(error)})
                continue
            digest = hashlib.sha256(line.rstrip(b"\r\n")).digest()
            db.execute("INSERT INTO observations VALUES (?)", (digest,))
        if checksum.hexdigest() != expected_md5:
            raise ValueError(f"checksum changed during scan: {source.name}")
        unique, = db.execute(
            "SELECT COUNT(*) FROM (SELECT digest FROM observations GROUP BY digest)"
        ).fetchone()
    return {"source_rows": rows, "valid_rows": rows - rejected, "rejected_rows": rejected,
            "distinct_valid_rows": unique, "duplicate_valid_rows": rows - rejected - unique,
            "reject_examples": examples, "scan_seconds": round(monotonic() - started, 3)}


def verify_object(info, entry):
    # For our unencrypted, single-part PUT, the ETag is the original MD5.
    if not info or info["ContentLength"] != entry["bytes"] or info["ETag"].strip('"') != entry["md5"]:
        raise ValueError("Bronze original is missing or differs from the catalog")


def manifest_key(day, md5):
    return f"bronze/manifests/date={day}/{md5}.json"


def ingest(client, bucket, source, day, entry, version, scratch):
    md5 = entry["md5"]
    if source.stat().st_size != entry["bytes"]:
        raise ValueError(f"size differs from catalog: {source.name}")
    with source.open("rb") as stream:
        if hashlib.file_digest(stream, "md5").hexdigest() != md5:
            raise ValueError(f"checksum differs from catalog: {source.name}")

    original = f"bronze/batch/date={day}/{md5}/{source.name}"
    manifest = manifest_key(day, md5)
    info = head(client, bucket, original)
    if head(client, bucket, manifest):
        verify_object(info, entry)
        LOG.info("SKIPPED %s: verified original and existing manifest %s", day, manifest)
        return "skipped"
    stats = analyze(source, md5, scratch)
    if info is None:
        with source.open("rb") as stream:
            put_new(client, bucket, original, Body=stream, ContentLength=entry["bytes"],
                    ContentMD5=base64.b64encode(bytes.fromhex(md5)).decode("ascii"),
                    ContentType="text/plain")
    verify_object(head(client, bucket, original), entry)
    record = {
        "status": "complete", "manifest_version": 1, "source_date": str(day),
        "source_filename": source.name, "source_md5": md5, "source_bytes": entry["bytes"],
        "dataset_doi": "10.7910/DVN/EGZHFV", "dataset_version": version,
        "dataverse_file_id": entry["id"], "object_key": original,
        "committed_at_utc": datetime.now(timezone.utc).isoformat(), **stats,
    }
    put_new(client, bucket, manifest, Body=json.dumps(record, indent=2).encode("utf-8"),
            ContentType="application/json")
    LOG.info("COMPLETE %s: rows=%d rejected=%d duplicates=%d manifest=%s", day,
             stats["source_rows"], stats["rejected_rows"], stats["duplicate_valid_rows"], manifest)
    return "complete"


def selected_files(catalog, start, end, raw):
    if end < start:
        raise ValueError("end date precedes start date")
    day = start
    while day <= end:
        name = f"sms-call-internet-mi-{day}.txt"
        if name not in catalog["files"]:
            raise ValueError(f"date absent from Harvard catalog: {day}")
        yield day, raw / name, catalog["files"][name]
        day += timedelta(days=1)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start", type=date.fromisoformat, required=True)
    parser.add_argument("--end", type=date.fromisoformat, help="inclusive, defaults to --start")
    parser.add_argument("--show-manifest", action="store_true",
                        help="read the committed JSON from MinIO for each selected date")
    args = parser.parse_args()
    try:
        client = connect()
        logging.basicConfig(level=os.getenv("TELECOMPULSE_LOG_LEVEL", "INFO").upper(),
                            format="%(levelname)s %(name)s %(message)s")
        catalog = json.loads(CATALOG.read_text(encoding="utf-8"))
        raw = ROOT / os.getenv("TELECOMPULSE_RAW_DIR", "data/raw")
        scratch = ROOT / os.getenv("TELECOMPULSE_SCRATCH_DIR", "data/processed/scratch")
        bucket = os.getenv("TELECOMPULSE_BUCKET", "telecompulse")
        if not args.show_manifest:
            ensure_bucket(client, bucket)
        for day, source, entry in selected_files(catalog, args.start, args.end or args.start, raw):
            if args.show_manifest:
                obj = client.get_object(Bucket=bucket, Key=manifest_key(day, entry["md5"]))
                with closing(obj["Body"]) as body:
                    print(body.read().decode("utf-8"))
            else:
                ingest(client, bucket, source, day, entry, catalog["version"], scratch)
    except (OSError, ValueError, KeyError, sqlite3.Error, ClientError, BotoCoreError) as error:
        parser.exit(1, f"Batch ingestion failed: {error}\n")


if __name__ == "__main__":
    main()
