"""Invented rows exercise validation and ordering; no dataset download is needed."""

import hashlib
from datetime import date

import pytest

from src.ingestion.batch import analyze, selected_files

ROW = b"10\t1383260400000\t39\t2\t\t0\t1.0\t\n"


def test_full_file_accounting(tmp_path):
    content = ROW + b"missing fields\n" + ROW.replace(b"\n", b"\r\n") + ROW.replace(b"39", b"40")
    path = tmp_path / "fixture.tsv"
    path.write_bytes(content)
    stats = analyze(path, hashlib.md5(content).hexdigest(), tmp_path)
    assert stats["source_rows"] == 4
    assert stats["valid_rows"] == 3
    assert stats["distinct_valid_rows"] == 2
    assert stats["duplicate_valid_rows"] == stats["rejected_rows"] == 1
    assert stats["reject_examples"][0]["line"] == 2
    assert path.read_bytes() == content


def test_scan_rejects_changed_source(tmp_path):
    source = tmp_path / "fixture.tsv"
    source.write_bytes(ROW)
    with pytest.raises(ValueError, match="checksum"):
        analyze(source, "0" * 32, tmp_path)


def test_dates_are_inclusive(tmp_path):
    dates = [date(2013, 11, d) for d in (1, 2)]
    catalog = {"files": {f"sms-call-internet-mi-{d}.txt": {} for d in dates}}
    assert [d for d, _, _ in selected_files(catalog, *dates, tmp_path)] == dates
    with pytest.raises(ValueError, match="precedes"):
        list(selected_files(catalog, dates[1], dates[0], tmp_path))
    with pytest.raises(ValueError, match="absent"):
        list(selected_files(catalog, dates[0], date(2013, 11, 3), tmp_path))
