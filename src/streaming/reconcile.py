"""Reconcile Kafka replay Bronze persistence against published events and batch Silver rules."""
import argparse
from collections import Counter
from contextlib import closing
from datetime import date
import json
import os
from pathlib import Path

from dotenv import load_dotenv

from src.ingestion.batch import connect as connect_minio
from src.inspection import CATALOG, ROOT, inspect_row


def _list_keys(client, bucket: str, prefix: str) -> list[str]:
    keys: list[str] = []
    paginator = client.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            keys.append(obj["Key"])
    return sorted(keys)


def _read_jsonl(client, bucket: str, key: str) -> list[dict]:
    with closing(client.get_object(Bucket=bucket, Key=key)["Body"]) as body:
        text = body.read().decode("utf-8")
    return [json.loads(line) for line in text.splitlines() if line.strip()]


def _read_json(client, bucket: str, key: str) -> dict:
    with closing(client.get_object(Bucket=bucket, Key=key)["Body"]) as body:
        return json.loads(body.read().decode("utf-8"))


def reconcile_replay(
    client,
    bucket: str,
    day: date,
    source_md5: str,
    source_file: Path | None = None,
    expected_published: int | None = None,
) -> dict:
    """Reconcile MinIO streaming accepted/rejected events, redeliveries, and source lines."""
    published_prefix = f"bronze/streaming/published/date={day}/{source_md5}/"
    accepted_prefix = f"bronze/streaming/accepted/date={day}/{source_md5}/"
    rejected_prefix = f"bronze/streaming/rejected/date={day}/{source_md5}/"
    offsets_prefix = f"bronze/streaming/offsets/date={day}/{source_md5}/"

    published_runs = [_read_json(client, bucket, k) for k in _list_keys(client, bucket, published_prefix)]
    offset_receipts = [_read_json(client, bucket, k) for k in _list_keys(client, bucket, offsets_prefix)]

    persisted_accepted = 0
    distinct_accepted: dict[tuple[str, int], dict] = {}
    for key in _list_keys(client, bucket, accepted_prefix):
        if not key.endswith(".jsonl"):
            continue
        for row in _read_jsonl(client, bucket, key):
            persisted_accepted += 1
            identity = (row["source_md5"], int(row["line_number"]))
            existing = distinct_accepted.get(identity)
            if existing is not None and existing["raw_line"] != row["raw_line"]:
                raise ValueError(f"conflicting replay payloads for {identity}")
            distinct_accepted.setdefault(identity, row)

    persisted_rejected = 0
    distinct_rejected: dict[tuple[str | None, int | None, str], dict] = {}
    reject_reasons: Counter[str] = Counter()
    for key in _list_keys(client, bucket, rejected_prefix):
        if not key.endswith(".jsonl"):
            continue
        for row in _read_jsonl(client, bucket, key):
            persisted_rejected += 1
            identity = (row.get("source_md5"), row.get("line_number"), row["reason"])
            if identity not in distinct_rejected:
                distinct_rejected[identity] = row
                reject_reasons[row["reason"]] += 1

    redeliveries_accepted = persisted_accepted - len(distinct_accepted)
    redeliveries_rejected = persisted_rejected - len(distinct_rejected)

    published_total = (
        expected_published
        if expected_published is not None
        else sum(r["published_total"] for r in published_runs)
    )
    published_source = sum(r["published_source_events"] for r in published_runs)
    injected_malformed = sum(r["injected_malformed_events"] for r in published_runs)

    accounted_distinct = len(distinct_accepted) + len(distinct_rejected)
    if published_total and accounted_distinct != published_total:
        raise ValueError(
            f"published ({published_total}) != distinct accepted ({len(distinct_accepted)}) "
            f"+ distinct rejected ({len(distinct_rejected)})"
        )

    matched_source_lines = 0
    if source_file is not None and source_file.is_file() and distinct_accepted:
        max_line = max(line_no for _, line_no in distinct_accepted)
        with source_file.open("rb") as stream:
            for line_no, raw_bytes in enumerate(stream, 1):
                if line_no > max_line:
                    break
                row = distinct_accepted.get((source_md5, line_no))
                if row is not None:
                    expected_raw = raw_bytes.rstrip(b"\r\n").decode("ascii")
                    if row["raw_line"] != expected_raw:
                        raise ValueError(f"raw_line mismatch at line {line_no}")
                    inspect_row(raw_bytes)
                    matched_source_lines += 1
        if matched_source_lines != len(distinct_accepted):
            raise ValueError(
                f"matched {matched_source_lines} source lines != {len(distinct_accepted)} distinct accepted"
            )

    return {
        "source_date": str(day),
        "source_md5": source_md5,
        "producer_runs": len(published_runs),
        "committed_offset_batches": len(offset_receipts),
        "published_total": published_total,
        "published_source_events": published_source,
        "injected_malformed_events": injected_malformed,
        "persisted_accepted_rows": persisted_accepted,
        "distinct_accepted_events": len(distinct_accepted),
        "redelivered_accepted_events": redeliveries_accepted,
        "persisted_rejected_rows": persisted_rejected,
        "distinct_rejected_events": len(distinct_rejected),
        "redelivered_rejected_events": redeliveries_rejected,
        "total_redeliveries": redeliveries_accepted + redeliveries_rejected,
        "reject_reasons": dict(reject_reasons),
        "matched_source_lines": matched_source_lines,
        "all_published_accounted_for": published_total == accounted_distinct,
    }


def main(argv=None):
    load_dotenv(ROOT / ".env")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--date", default="2013-11-01", type=date.fromisoformat)
    parser.add_argument("--expected-published", type=int)
    parser.add_argument("--output", type=Path, help="optional JSON output file path")
    args = parser.parse_args(argv)

    catalog = json.loads(CATALOG.read_text(encoding="utf-8"))
    filename = f"sms-call-internet-mi-{args.date}.txt"
    if filename not in catalog["files"]:
        raise ValueError(f"date absent from catalog: {args.date}")
    md5 = catalog["files"][filename]["md5"]
    source_file = ROOT / os.getenv("TELECOMPULSE_RAW_DIR", "data/raw") / filename

    client = connect_minio()
    bucket = os.getenv("TELECOMPULSE_BUCKET", "telecompulse")
    report = reconcile_replay(
        client,
        bucket,
        args.date,
        md5,
        source_file=source_file if source_file.is_file() else None,
        expected_published=args.expected_published,
    )
    rendered = json.dumps(report, indent=2)
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(rendered + "\n", encoding="utf-8")
    print(rendered, flush=True)


if __name__ == "__main__":
    main()
