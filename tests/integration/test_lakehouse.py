"""Run Spark fixtures inside the pinned Linux image when explicitly enabled."""
import os
import subprocess
from pathlib import Path

import pytest


@pytest.mark.skipif(os.getenv("TELECOMPULSE_TEST_SPARK") != "1", reason="requires Compose Spark image")
def test_delta_transformations():
    subprocess.run(
        ["docker", "compose", "run", "--rm", "--no-deps",
         "--entrypoint", "/opt/spark/bin/spark-submit", "spark", "--master", "local[2]",
         "--driver-memory", "1200m", "/project/tests/integration/spark_cases.py"],
        cwd=Path(__file__).resolve().parents[2], check=True,
    )
