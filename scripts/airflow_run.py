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
    parser.add_argument("action", choices=["manual", "backfill", "status", "report"])
    parser.add_argument("--date", default=date(2013, 11, 1), type=date.fromisoformat)
    parser.add_argument("--end", type=date.fromisoformat)
    parser.add_argument(
        "--demo-retry",
        action="store_true",
        help="intentionally fail the first source verification attempt",
    )
    parser.add_argument(
        "--fail-on-alert",
        action="store_true",
        help="exit with code 2 when monitoring raises an alert",
    )
    parser.add_argument(
        "--max-staleness-hours",
        type=float,
        default=24.0,
        help="operational freshness threshold in hours",
    )
    parser.add_argument(
        "--output",
        type=Path,
        help="optional local file path to save the monitoring JSON report",
    )
    args = parser.parse_args()
    if args.end and (args.action not in ("backfill", "report") or args.end < args.date):
        parser.error("use --end only for a forward backfill or report range")
    if args.action == "status":
        command = ["airflow-db", "psql", "-X", "-U", "tp_airflow", "-d", "tp_airflow", "-c", STATUS]
        subprocess.run(COMPOSE + command, cwd=ROOT, check=True)
        return
    if args.action == "report":
        command = [
            "airflow",
            "/opt/pipeline/bin/python",
            "-m",
            "src.orchestration.monitor",
            "--start",
            str(args.date),
            "--end",
            str(args.end or args.date),
            "--max-staleness-hours",
            str(args.max_staleness_hours),
        ]
        if args.fail_on_alert:
            command.append("--fail-on-alert")
        proc = subprocess.run(COMPOSE + command, cwd=ROOT, capture_output=True, text=True, check=False)
        if proc.stdout:
            print(proc.stdout, end="", flush=True)
            if args.output:
                out_path = args.output if args.output.is_absolute() else ROOT / args.output
                out_path.parent.mkdir(parents=True, exist_ok=True)
                out_path.write_text(proc.stdout, encoding="utf-8")
        if proc.stderr:
            print(proc.stderr, end="", flush=True)
        raise SystemExit(proc.returncode)
    if args.action == "manual":
        conf = {"source_date": str(args.date), "demo_retry": args.demo_retry}
        command = ["airflow", "airflow", "dags", "trigger", "tp_bronze", "--conf", json.dumps(conf)]
    else:
        command = [
            "airflow",
            "airflow",
            "backfill",
            "create",
            "--dag-id",
            "tp_bronze",
            "--from-date",
            str(args.date),
            "--to-date",
            str(args.end or args.date),
            "--reprocess-behavior",
            "completed",
            "--max-active-runs",
            "1",
            "--dag-run-conf",
            json.dumps({"demo_retry": args.demo_retry}),
        ]
    subprocess.run(COMPOSE + command, cwd=ROOT, check=True)


if __name__ == "__main__":
    main()
