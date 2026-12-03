"""Opt-in integration check: Metabase read-only role enforcement and card-vs-SQL verification."""
from datetime import date
import os
import subprocess

from dotenv import load_dotenv
import pytest

from src.dashboard.metabase import (
    COLLECTION_NAME,
    DASHBOARD_NAME,
    MetabaseClient,
    verify_cards,
)
from src.inspection import ROOT


@pytest.mark.skipif(os.getenv("TELECOMPULSE_TEST_METABASE") != "1", reason="requires running Metabase profile")
def test_metabase_cards_match_sql_and_role_is_readonly():
    load_dotenv(ROOT / ".env")
    port = os.getenv("TP_METABASE_PORT", "13000")
    client = MetabaseClient(f"http://127.0.0.1:{port}")
    client.wait_healthy(timeout_seconds=30.0)
    client.authenticate(
        os.environ["TP_METABASE_ADMIN_EMAIL"],
        os.environ["TP_METABASE_ADMIN_PASSWORD"],
    )

    # Confirm tp_metabase inherits tp_analytics read-only permissions and cannot mutate warehouse tables.
    write_attempt = subprocess.run(
        [
            "docker",
            "compose",
            "exec",
            "-T",
            "warehouse",
            "psql",
            "-X",
            "-U",
            "tp_metabase",
            "-d",
            "telecompulse",
            "-v",
            "ON_ERROR_STOP=1",
            "-c",
            "INSERT INTO warehouse.dim_cell (cell_id) VALUES (999999)",
        ],
        cwd=ROOT,
        capture_output=True,
        text=True,
    )
    assert write_attempt.returncode != 0
    assert "permission denied" in write_attempt.stderr.lower()

    col_id = next(
        int(c["id"])
        for c in client.request("GET", "/api/collection")
        if c.get("name") == COLLECTION_NAME and not c.get("archived")
    )
    cards = {
        c["name"]: int(c["id"])
        for c in client.request("GET", "/api/card")
        if not c.get("archived") and c.get("collection_id") == col_id
    }
    assert len(cards) == 5
    dash = next(
        d for d in client.request("GET", "/api/dashboard")
        if d.get("name") == DASHBOARD_NAME and not d.get("archived")
    )
    assert len(dash["parameters"]) == 2

    checks = verify_cards(client, cards, date(2013, 11, 1), (None, 5161))
    assert len(checks) == 10
    assert all(c["matched_sql"] for c in checks)
