"""Check graph edges using the actual pinned Airflow runtime."""
import runpy
from types import SimpleNamespace
from unittest.mock import patch

dags = runpy.run_path("/opt/airflow/dags/telecompulse.py")
stages = ["bronze", "silver", "gold", "warehouse", "quality"]
for i, stage in enumerate(stages):
    dag = dags[stage]
    assert dag.dag_id == f"tp_{stage}"
    if stage == "quality":
        assert dag.get_task("reconcile_live_facts").upstream_task_ids == {"resolve_date"}
        continue
    run = dag.get_task("run_" + stage)
    if stage == "bronze":
        assert run.upstream_task_ids == {"resolve_date", "validate_source"}
    else:
        assert run.upstream_task_ids == {"resolve_date"}
    assert run.retries == 1 and run.retry_delay.total_seconds() == 15
    verify = dag.get_task("verify_" + stage)
    assert run.task_id in verify.upstream_task_ids
    wait = dag.get_task("await_" + stages[i + 1])
    assert wait.upstream_task_ids == {verify.task_id}
    assert wait.trigger_dag_id == "tp_" + stages[i + 1]
    assert wait.wait_for_completion and wait.deferrable
resolve = dags["resolve_date"].function
run = SimpleNamespace(conf={"source_date": "2013-11-01"}, run_id="same-root-run")
context = {"dag_run": run, "ti": SimpleNamespace(try_number=1)}
with patch.dict(resolve.__globals__, get_current_context=lambda: context):
    first = resolve()
    context["ti"].try_number = 2
    second = resolve()
    assert first["child_run_id"] != second["child_run_id"]
    run.conf["chain_id"] = second["chain_id"]
    run.run_id = "child-run"
    assert resolve()["child_run_id"] == second["child_run_id"]
print("PASS five DAGs, distinct backfill passes, retry delays and completion dependencies")
