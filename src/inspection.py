"""Verify one cataloged Milan file and inspect a bounded prefix of real rows."""

import argparse
import hashlib
import json
import logging
import math
import os
from pathlib import Path
from tempfile import TemporaryDirectory

from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[1]
CATALOG = ROOT / "config" / "milan-v1.3.json"
FIELDS = ("cell_id", "interval_start_ms", "country_code", "sms_in", "sms_out",
          "call_in", "call_out", "internet_activity")
LOG = logging.getLogger("telecompulse.inspection")


def inspect_row(line):
    """Return missing measure names, preserving empty trailing TSV fields."""
    fields = line.decode("ascii").rstrip("\r\n").split("\t")
    if len(fields) != len(FIELDS):
        raise ValueError(f"expected eight tab-separated fields, found {len(fields)}")
    cell, timestamp, country = fields[:3]
    if not cell.isdecimal() or not 1 <= int(cell) <= 10000:
        raise ValueError("invalid Milan grid square")
    if not timestamp.isdecimal() or int(timestamp) <= 0 or int(timestamp) % 600000:
        raise ValueError("timestamp must lie on a ten-minute Unix millisecond boundary")
    if not country.isdecimal():
        raise ValueError("expected a numeric telephone country code")
    missing = []
    for name, raw in zip(FIELDS[3:], fields[3:], strict=True):
        if not raw:
            missing.append(name)
        elif not math.isfinite(value := float(raw)) or value < 0:
            raise ValueError(f"invalid {name}")
    return missing


def create_sample(source, output, limit, entry, version):
    if limit <= 0:
        raise ValueError("sample row limit must be positive")
    if source.stat().st_size != entry["bytes"]:
        raise ValueError("file size differs from Harvard's catalog; check the download")
    output.mkdir(parents=True, exist_ok=True)
    destination = output / f"{source.stem}-first-{limit}"
    if destination.exists():
        raise FileExistsError(f"sample already exists: {destination}")
    missing = dict.fromkeys(FIELDS[3:], 0)
    checksum = hashlib.md5(usedforsecurity=False)
    with TemporaryDirectory(dir=output) as work:
        stage = Path(work) / "sample"
        stage.mkdir()
        rows = 0
        with source.open("rb") as original, (stage / "sample.tsv").open("wb") as sample:
            for line_number, line in enumerate(original, 1):
                checksum.update(line)
                if line_number <= limit:
                    try:
                        absent = inspect_row(line)
                    except ValueError as exc:
                        raise ValueError(f"source line {line_number}: {exc}") from exc
                    for name in absent:
                        missing[name] += 1
                    sample.write(line)
                    rows += 1
        if checksum.hexdigest() != entry["md5"]:
            raise ValueError("MD5 differs from Harvard's catalog; download the original again")
        report = {
            "source": source.name, "dataverse_id": entry["id"], "dataset_version": version,
            "doi": "10.7910/DVN/EGZHFV", "license": "ODbL-1.0",
            "credit": "from BigDataChallenge contest", "credit_url": "http://theodi.fbk.eu/",
            "original_md5": checksum.hexdigest(), "original_bytes": entry["bytes"],
            "original_lines": line_number, "selection": "first complete source rows",
            "requested_rows": limit, "inspected_rows": rows, "columns": FIELDS,
            "missing_measures_in_sample": missing,
        }
        (stage / "inspection.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
        stage.rename(destination)
    LOG.info("Verified %s; inspected %d of %d lines; output %s", source.name, rows,
             line_number, destination)
    return destination


def main(argv=None):
    load_dotenv(ROOT / ".env")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--date", default="2013-11-01", help="catalog date (YYYY-MM-DD)")
    parser.add_argument("--file", type=Path, help="path to the original downloaded daily file")
    parser.add_argument("--rows", type=int, default=os.getenv("TELECOMPULSE_SAMPLE_ROWS", "10000"))
    args = parser.parse_args(argv)
    try:
        logging.basicConfig(level=os.getenv("TELECOMPULSE_LOG_LEVEL", "INFO").upper(),
                            format="%(levelname)s %(name)s %(message)s")
        catalog = json.loads(CATALOG.read_text(encoding="utf-8"))
        filename = f"sms-call-internet-mi-{args.date}.txt"
        if filename not in catalog["files"]:
            raise ValueError(f"date absent from catalog: {args.date}")
        source = args.file or ROOT / os.getenv("TELECOMPULSE_RAW_DIR", "data/raw") / filename
        if source.name != filename:
            raise ValueError(f"expected original filename {filename}")
        output = ROOT / os.getenv("TELECOMPULSE_SAMPLE_DIR", "data/sample")
        create_sample(source, output, args.rows, catalog["files"][filename], catalog["version"])
    except (OSError, ValueError) as exc:
        parser.exit(1, f"Inspection failed: {exc}\n")


if __name__ == "__main__":
    main()
