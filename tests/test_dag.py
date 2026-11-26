"""DAG structure test - runs inside the Airflow container (skipped elsewhere)."""
import pytest

pytest.importorskip("airflow")


def test_dag_imports_and_has_expected_order():
    from airflow.models import DagBag

    bag = DagBag(dag_folder="/opt/project/dags", include_examples=False)
    assert not bag.import_errors, bag.import_errors
    dag = bag.get_dag("feedback_etl")
    assert dag is not None and dag.schedule_interval is None   # manual triggers only
    order = ["check_sources", "ensure_database_schema", "ingest", "dq_bronze", "clean", "dq_silver",
             "enrich", "retry_failed", "dq_gold", "load_warehouse", "dq_warehouse"]
    for upstream, downstream in zip(order, order[1:]):
        assert downstream in dag.get_task(upstream).downstream_task_ids
    assert dag.get_task("llm_extract").upstream_task_ids == {"llm_gate"}
    assert "load_warehouse" not in dag.get_task("llm_extract").downstream_task_ids
    spark_tasks = [t for t in dag.tasks if t.task_type == "SparkSubmitOperator"]
    assert len(spark_tasks) == 10
    for t in spark_tasks:
        assert t.application.startswith("/opt/project/jobs/")
        assert "{{ ds }}" in t.application_args
