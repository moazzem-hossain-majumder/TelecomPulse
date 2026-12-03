"""Launch and inspect local TelecomPulse runs without shell-specific JSON escaping."""
import argparse
from datetime import date
import json
from pathlib import Path
import subprocess

ROOT = Path(__file__).resolve().parents[1]
COMPOSE = ["docker", "compose", "exec", "-T"]
STATUS = """
SELECT r.dag_id, r.run_type, r.run_id, r.state,
       coalesce(r.conf->>'source_date', to_char(r.logical_date AT TIME ZONE 'UTC','YYYY-MM-DD')) AS source_day,
       r.start_date, r.end_date
FROM dag_run r WHERE r.dag_id IN ('tp_bronze','tp_silver','tp_gold','tp_warehouse','tp_quality')
ORDER BY r.id DESC LIMIT 30
"""


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["manual", "backfill", "status"])
    parser.add_argument("--date", default=date(2013, 11, 1), type=date.fromisoformat)
    parser.add_argument("--end", type=date.fromisoformat)
    parser.add_argument("--demo-retry", action="store_true",
                        help="intentionally fail the first source verification attempt")
    args = parser.parse_args()
    if args.end and (args.action != "backfill" or args.end < args.date):
        parser.error("use --end only for a forward backfill range")
    if args.action == "status":
        command = ["airflow-db", "psql", "-X", "-U", "tp_airflow", "-d", "tp_airflow", "-c", STATUS]
    elif args.action == "manual":
        conf = {"source_date": str(args.date), "demo_retry": args.demo_retry}
        command = ["airflow", "airflow", "dags", "trigger", "tp_bronze", "--conf", json.dumps(conf)]
    else:
        command = ["airflow", "airflow", "backfill", "create", "--dag-id", "tp_bronze",
                   "--from-date", str(args.date), "--to-date", str(args.end or args.date),
                   "--reprocess-behavior", "completed", "--max-active-runs", "1",
                   "--dag-run-conf", json.dumps({"demo_retry": args.demo_retry})]
    subprocess.run(COMPOSE + command, cwd=ROOT, check=True)


if __name__ == "__main__":
    main()
