"""Build local monitoring reports distinguishing freshness from historical completeness."""

import argparse
from datetime import date, datetime, timedelta, timezone
import json
import os
from pathlib import Path
from urllib.parse import urlparse

from src.inspection import ROOT
from src.orchestration.check import inspect_day_stages


def evaluate_monitoring_report(
    day_summaries: list[dict],
    start: date,
    end: date,
    latest_airflow_run: dict | None = None,
    latest_warehouse_load_utc: datetime | None = None,
    now_utc: datetime | None = None,
    max_staleness_seconds: float = 86400.0,
) -> dict:
    """Evaluate pipeline status, completeness of [start, end], and operational freshness."""
    now = now_utc or datetime.now(timezone.utc)
    expected_days = (end - start).days + 1
    complete_days = sum(1 for item in day_summaries if item["status"] == "complete")
    missing_or_failed = [
        {
            "date": item["date"],
            "failed_stage": item["failed_stage"],
            "error": item["error"],
        }
        for item in day_summaries
        if item["status"] != "complete"
    ]

    freshness_age = None
    if latest_warehouse_load_utc is not None:
        freshness_age = round((now - latest_warehouse_load_utc).total_seconds(), 1)

    latest_run_state = latest_airflow_run.get("state") if latest_airflow_run else None
    recent_execution_succeeded = latest_run_state == "success"

    reasons: list[str] = []
    for item in missing_or_failed:
        reasons.append(f"{item['date']} incomplete at {item['failed_stage']}: {item['error']}")
    if latest_airflow_run and latest_run_state not in ("success", "running"):
        reasons.append(
            f"latest Airflow run {latest_airflow_run['dag_id']} "
            f"({latest_airflow_run.get('source_day')}) state={latest_run_state}"
        )
    if freshness_age is None:
        reasons.append("no successful warehouse load recorded")
    elif freshness_age > max_staleness_seconds:
        reasons.append(f"operational freshness {freshness_age}s exceeds limit {max_staleness_seconds}s")

    completeness_pct = round(100.0 * complete_days / expected_days, 2) if expected_days > 0 else 0.0
    return {
        "generated_at_utc": now.isoformat(),
        "requested_interval": {
            "start": str(start),
            "end": str(end),
            "expected_days": expected_days,
        },
        "historical_completeness": {
            "complete_days": complete_days,
            "incomplete_days": expected_days - complete_days,
            "completeness_pct": completeness_pct,
            "missing_or_failed": missing_or_failed,
        },
        "operational_freshness": {
            "latest_airflow_run": latest_airflow_run,
            "recent_execution_succeeded": recent_execution_succeeded,
            "latest_warehouse_load_utc": (latest_warehouse_load_utc.isoformat() if latest_warehouse_load_utc else None),
            "freshness_age_seconds": freshness_age,
            "max_staleness_seconds": max_staleness_seconds,
        },
        "totals": {
            "accepted_rows": sum(item["accepted_rows"] for item in day_summaries),
            "rejected_rows": sum(item["rejected_rows"] for item in day_summaries),
            "duplicate_rows": sum(item["duplicate_rows"] for item in day_summaries),
            "fact_rows": sum(item["fact_rows"] for item in day_summaries),
            "observations": sum(item["observations"] for item in day_summaries),
            "duration_seconds": round(sum(item["duration_seconds"] for item in day_summaries), 3),
        },
        "days": day_summaries,
        "alert": {
            "status": "ALERT" if reasons else "OK",
            "triggered": bool(reasons),
            "reasons": reasons,
        },
    }


def _fetch_latest_airflow_run() -> dict | None:
    conn_uri = os.getenv("AIRFLOW__DATABASE__SQL_ALCHEMY_CONN")
    if not conn_uri:
        return None
    import psycopg
    from psycopg.rows import dict_row

    parsed = urlparse(conn_uri.replace("postgresql+psycopg2://", "postgresql://"))
    with psycopg.connect(
        host=parsed.hostname,
        port=parsed.port or 5432,
        dbname=parsed.path.lstrip("/"),
        user=parsed.username,
        password=parsed.password,
        row_factory=dict_row,
    ) as conn:
        row = conn.execute(
            """
            SELECT dag_id, run_type, run_id, state,
                   coalesce(conf->>'source_date', to_char(logical_date AT TIME ZONE 'UTC','YYYY-MM-DD')) AS source_day,
                   start_date, end_date,
                   extract(epoch FROM (coalesce(end_date, clock_timestamp()) - start_date))::double precision
                       AS duration_seconds
            FROM dag_run
            WHERE dag_id IN ('tp_bronze', 'tp_silver', 'tp_gold', 'tp_warehouse', 'tp_quality')
            ORDER BY id DESC
            LIMIT 1
            """
        ).fetchone()
    if not row:
        return None
    return {
        "dag_id": row["dag_id"],
        "run_type": row["run_type"],
        "run_id": row["run_id"],
        "state": row["state"],
        "source_day": row["source_day"],
        "start_date": row["start_date"].isoformat() if row["start_date"] else None,
        "end_date": row["end_date"].isoformat() if row["end_date"] else None,
        "duration_seconds": round(float(row["duration_seconds"] or 0.0), 3),
    }


def _fetch_latest_warehouse_load() -> datetime | None:
    import psycopg

    with psycopg.connect() as conn:
        conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        row = conn.execute("SELECT max(loaded_at) FROM warehouse.load_receipt").fetchone()
    return row[0] if row and row[0] is not None else None


def build_report(
    start: date,
    end: date,
    target: str = "main",
    max_staleness_hours: float = 24.0,
) -> dict:
    summaries: list[dict] = []
    day = start
    while day <= end:
        summaries.append(inspect_day_stages(day, target=target))
        day += timedelta(days=1)

    latest_run = _fetch_latest_airflow_run()
    latest_load = _fetch_latest_warehouse_load()
    return evaluate_monitoring_report(
        summaries,
        start,
        end,
        latest_airflow_run=latest_run,
        latest_warehouse_load_utc=latest_load,
        max_staleness_seconds=max_staleness_hours * 3600.0,
    )


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start", default=date(2013, 11, 1), type=date.fromisoformat)
    parser.add_argument("--end", type=date.fromisoformat)
    parser.add_argument("--target", default="main")
    parser.add_argument("--max-staleness-hours", type=float, default=24.0)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--fail-on-alert", action="store_true")
    args = parser.parse_args(argv)

    end = args.end or args.start
    if end < args.start:
        parser.error("--end must be on or after --start")

    report = build_report(args.start, end, target=args.target, max_staleness_hours=args.max_staleness_hours)
    rendered = json.dumps(report, indent=2)
    if args.output:
        target_path = args.output if args.output.is_absolute() else ROOT / args.output
        target_path.parent.mkdir(parents=True, exist_ok=True)
        target_path.write_text(rendered + "\n", encoding="utf-8")
    print(rendered, flush=True)
    if args.fail_on_alert and report["alert"]["triggered"]:
        raise SystemExit(2)


if __name__ == "__main__":
    main()
