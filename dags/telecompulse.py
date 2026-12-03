"""Five linked DAGs for historical TelecomPulse dates. Parsing performs no I/O."""
from datetime import date, timedelta
import hashlib
import os
from pathlib import Path
import subprocess

import pendulum
from airflow.sdk import DAG, get_current_context, task
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.timetables.interval import CronDataIntervalTimetable

FIRST = pendulum.parse(os.getenv("TP_AIRFLOW_START", "2013-11-01"), tz="UTC")
LAST = pendulum.parse(os.getenv("TP_AIRFLOW_END", "2013-11-01"), tz="UTC")
PYTHON = "/opt/pipeline/bin/python"
SPARK = ["/opt/spark/bin/spark-submit", "--master", "local[2]", "--driver-memory", "1200m"]
PROJECT = "/project"
DEFAULTS = {"retries": 1, "retry_delay": timedelta(seconds=15),
            "execution_timeout": timedelta(minutes=30)}


@task(task_id="resolve_date", multiple_outputs=False)
def resolve_date():
    ctx = get_current_context()
    run = ctx["dag_run"]
    conf = run.conf or {}
    value = conf.get("source_date")
    if value is None:
        interval = ctx.get("data_interval_start")
        if interval is None:
            raise ValueError("manual runs must supply source_date, e.g. 2013-11-01")
        value = interval.date().isoformat()
    day = date.fromisoformat(value).isoformat()
    # Airflow 3.2 reuses the root run ID when backfilling a completed interval.
    # The resolver's attempt number advances on each reprocessing pass.
    chain = conf.get("chain_id") or f"{run.run_id}/pass-{ctx['ti'].try_number}"
    return {"source_date": day, "chain_id": chain,
            "child_run_id": "tp__" + hashlib.sha256(chain.encode()).hexdigest()[:24],
            "demo_retry": conf.get("demo_retry") is True}


@task
def check_stage(stage, context):
    subprocess.run([PYTHON, "-m", "src.orchestration.check", stage, context["source_date"]],
                   cwd=PROJECT, check=True)
    if stage == "source" and context["demo_retry"]:
        # Try numbers can continue from a previous backfill. Inject once per chain.
        marker = Path("/opt/airflow/logs/telecompulse-demo") / context["child_run_id"]
        marker.parent.mkdir(parents=True, exist_ok=True)
        try:
            marker.touch(exist_ok=False)
        except FileExistsError:
            return
        raise RuntimeError("Requested retry demonstration: temporary failure after source verification")


@task
def process(stage, context):
    day = context["source_date"]
    if stage == "bronze":
        command = [PYTHON, "-m", "src.ingestion.batch", "--start", day]
    elif stage == "warehouse":
        command = [*SPARK, "/project/src/warehouse/load.py", "--start", day]
    else:
        command = [*SPARK, "/project/src/transformations/lakehouse.py", "--start", day, "--stage", stage]
    subprocess.run(command, cwd=PROJECT, check=True)


def next_dag(stage):
    ctx = "ti.xcom_pull(task_ids='resolve_date')"
    return TriggerDagRunOperator(
        task_id="await_" + stage, trigger_dag_id="tp_" + stage,
        trigger_run_id="{{ " + ctx + "['child_run_id'] }}",
        conf={key: "{{ " + ctx + "['" + key + "'] }}" for key in ("source_date", "chain_id")},
        wait_for_completion=True, deferrable=True, poke_interval=5, retries=0,
    )


def pipeline_dag(stage, downstream=None):
    entry = stage == "bronze"
    with DAG(
        "tp_" + stage, start_date=FIRST, end_date=LAST if entry else None,
        schedule=CronDataIntervalTimetable("0 0 * * *", timezone="UTC") if entry else None,
        catchup=entry, max_active_runs=1, is_paused_upon_creation=False,
        default_args=DEFAULTS, tags=["telecompulse", stage],
    ) as dag:
        context = resolve_date()
        if stage == "quality":
            check_stage.override(task_id="reconcile_live_facts")("quality", context)
        else:
            run = process.override(task_id="run_" + stage)(stage, context)
            if entry:
                check_stage.override(task_id="validate_source")("source", context) >> run
            verify = check_stage.override(task_id="verify_" + stage)(stage, context)
            run >> verify >> next_dag(downstream)
    return dag


bronze = pipeline_dag("bronze", "silver")
silver = pipeline_dag("silver", "gold")
gold = pipeline_dag("gold", "warehouse")
warehouse = pipeline_dag("warehouse", "quality")
quality = pipeline_dag("quality")
