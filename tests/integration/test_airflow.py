"""Opt-in check of DAG imports, edges and retry configuration inside Airflow."""
import os
from pathlib import Path
import subprocess

import pytest


@pytest.mark.skipif(os.getenv("TELECOMPULSE_TEST_AIRFLOW") != "1", reason="requires running Airflow profile")
def test_airflow_graph():
    root = Path(__file__).resolve().parents[2]
    with (root / "tests/integration/airflow_cases.py").open("rb") as checks:
        subprocess.run(["docker", "compose", "exec", "-T", "airflow", "python", "-"],
                       cwd=root, stdin=checks, check=True)
