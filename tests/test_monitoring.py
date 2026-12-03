"""Unit tests for monitoring completeness, freshness separation, and alerts."""

from datetime import date, datetime, timedelta, timezone

from src.orchestration.monitor import evaluate_monitoring_report


def _ok_day(day_str: str) -> dict:
    return {
        "date": day_str,
        "status": "complete",
        "failed_stage": None,
        "error": None,
        "accepted_rows": 4842625,
        "rejected_rows": 0,
        "duplicate_rows": 0,
        "fact_rows": 1439982,
        "observations": 4842625,
        "duration_seconds": 113.962,
        "warehouse_loaded_at_utc": "2026-12-03T04:43:00+00:00",
    }


def test_healthy_interval_and_fresh_run_passes():
    now = datetime(2026, 12, 3, 10, 0, tzinfo=timezone.utc)
    report = evaluate_monitoring_report(
        [_ok_day("2013-11-01")],
        date(2013, 11, 1),
        date(2013, 11, 1),
        latest_airflow_run={"dag_id": "tp_quality", "state": "success", "source_day": "2013-11-01"},
        latest_warehouse_load_utc=now - timedelta(minutes=15),
        now_utc=now,
    )
    assert report["alert"]["status"] == "OK"
    assert report["alert"]["triggered"] is False
    assert report["historical_completeness"]["completeness_pct"] == 100.0
    assert report["operational_freshness"]["recent_execution_succeeded"] is True


def test_distinguishes_recent_execution_from_historical_completeness():
    now = datetime(2026, 12, 3, 10, 0, tzinfo=timezone.utc)
    failed_day = {
        "date": "2013-11-02",
        "status": "failed",
        "failed_stage": "bronze",
        "error": "NoSuchKey",
        "accepted_rows": 0,
        "rejected_rows": 0,
        "duplicate_rows": 0,
        "fact_rows": 0,
        "observations": 0,
        "duration_seconds": 0.0,
        "warehouse_loaded_at_utc": None,
    }
    report = evaluate_monitoring_report(
        [_ok_day("2013-11-01"), failed_day],
        date(2013, 11, 1),
        date(2013, 11, 2),
        latest_airflow_run={"dag_id": "tp_quality", "state": "success", "source_day": "2013-11-01"},
        latest_warehouse_load_utc=now - timedelta(minutes=10),
        now_utc=now,
    )
    assert report["operational_freshness"]["recent_execution_succeeded"] is True
    assert report["historical_completeness"]["completeness_pct"] == 50.0
    assert report["alert"]["triggered"] is True
    assert any("2013-11-02 incomplete at bronze" in reason for reason in report["alert"]["reasons"])


def test_stale_warehouse_load_triggers_freshness_alert_even_when_complete():
    now = datetime(2026, 12, 3, 10, 0, tzinfo=timezone.utc)
    report = evaluate_monitoring_report(
        [_ok_day("2013-11-01")],
        date(2013, 11, 1),
        date(2013, 11, 1),
        latest_airflow_run={"dag_id": "tp_quality", "state": "success", "source_day": "2013-11-01"},
        latest_warehouse_load_utc=now - timedelta(hours=48),
        now_utc=now,
        max_staleness_seconds=3600.0,
    )
    assert report["historical_completeness"]["completeness_pct"] == 100.0
    assert report["alert"]["triggered"] is True
    assert any("operational freshness" in reason for reason in report["alert"]["reasons"])
