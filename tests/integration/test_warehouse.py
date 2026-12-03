"""Optional local PostgreSQL/Spark integration checks after the first warehouse load."""
import os
from pathlib import Path
import subprocess

import pytest

ROOT = Path(__file__).resolve().parents[2]


@pytest.mark.skipif(os.getenv("TELECOMPULSE_TEST_WAREHOUSE") != "1", reason="requires a local warehouse")
def test_warehouse_corrections_and_history():
    subprocess.run(
        ["docker", "compose", "run", "--rm", "--no-deps", "--entrypoint", "/opt/spark/bin/spark-submit",
         "warehouse-load", "--master", "local[2]", "/project/tests/integration/warehouse_cases.py"],
        cwd=ROOT, check=True,
    )
    subprocess.run(
        ["docker", "compose", "exec", "-T", "warehouse", "psql", "-X", "-U", "postgres",
         "-d", "telecompulse", "-v", "ON_ERROR_STOP=1", "-f", "/project/sql/examples/scd_type_2.sql"],
        cwd=ROOT, check=True,
    )
