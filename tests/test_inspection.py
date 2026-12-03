"""Invented parser fixtures. These values are not Telecom Italia observations."""

import hashlib
import json

import pytest

from src.inspection import create_sample, inspect_row, main


ROW = b"42\t1383264000000\t39\t\t2.5\t\t0\t\n"


def test_blank_fields_and_zero_are_distinct():
    assert inspect_row(ROW) == ["sms_in", "call_in", "internet_activity"]


@pytest.mark.parametrize("row", [
    b"error page\n", ROW.replace(b"42", b"10001"), ROW.replace(b"39", b""),
    ROW.replace(b"4000000", b"4000001"), ROW.replace(b"2.5", b"-1"),
    ROW.replace(b"2.5", b"inf"), ROW.replace(b"2.5", b"NaN"),
])
def test_rejects_malformed_fields(row):
    with pytest.raises(ValueError):
        inspect_row(row)


def fixture_file(tmp_path, content):
    source = tmp_path / "mock.tsv"
    source.write_bytes(content)
    entry = {"bytes": len(content), "md5": hashlib.md5(content).hexdigest(), "id": 0}
    return source, entry


def test_sample_preserves_source_and_counts_only_selected_rows(tmp_path):
    source, entry = fixture_file(tmp_path, ROW * 3)
    output = tmp_path / "samples"
    destination = create_sample(source, output, 2, entry, "test")
    assert (destination / "sample.tsv").read_bytes() == ROW * 2
    assert source.read_bytes() == ROW * 3
    report = json.loads((destination / "inspection.json").read_text())
    assert (report["original_lines"], report["inspected_rows"]) == (3, 2)
    assert report["missing_measures_in_sample"]["internet_activity"] == 2
    with pytest.raises(FileExistsError):
        create_sample(source, output, 2, entry, "test")


@pytest.mark.parametrize("failure", ["checksum", "structure", "size", "limit"])
def test_failure_does_not_publish_partial_sample(tmp_path, failure):
    source, entry = fixture_file(tmp_path, ROW if failure != "structure" else b"bad\n")
    output = tmp_path / "out"
    if failure == "checksum":
        entry["md5"] = "0" * 32
    if failure == "size":
        entry["bytes"] += 1
    with pytest.raises(ValueError):
        create_sample(source, output, 0 if failure == "limit" else 1, entry, "test")
    assert not output.exists() or not list(output.iterdir())


def test_cli_rejects_unknown_date(capsys):
    with pytest.raises(SystemExit) as error:
        main(["--date", "2015-01-01"])
    assert error.value.code == 1
    assert "date absent" in capsys.readouterr().err
