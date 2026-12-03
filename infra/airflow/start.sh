#!/usr/bin/env bash
set -euo pipefail
python - <<'PY'
import json, os
from pathlib import Path
path = Path(os.environ["AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_PASSWORDS_FILE"])
password = os.environ["TP_AIRFLOW_UI_PASSWORD"]
if not password:
    raise SystemExit("Set TP_AIRFLOW_UI_PASSWORD in .env")
path.write_text(json.dumps({"admin": password}), encoding="utf-8")
path.chmod(0o600)
PY
airflow db migrate
trap 'jobs -pr | xargs -r kill 2>/dev/null || true' EXIT
airflow api-server --port 8080 &
airflow dag-processor &
airflow triggerer &
airflow scheduler &
wait -n
exit 1
