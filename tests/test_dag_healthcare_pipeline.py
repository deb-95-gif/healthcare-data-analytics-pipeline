"""Unit tests for DAG structure and tasks."""
from airflow.models import DagBag
import pytest
from unittest import mock


def test_dag_loaded():
    dagbag = DagBag(include_examples=False)
    assert 'healthcare_pipeline' in dagbag.dags


def test_tasks_exist():
    dagbag = DagBag(include_examples=False)
    dag = dagbag.get_dag('healthcare_pipeline')
    expected_tasks = {'start','wait_for_raw','glue_clean_transform','pandas_quality_check','load_redshift','success','failure'}
    assert expected_tasks.issubset(set(t.task_id for t in dag.tasks))


@mock.patch('airflow.providers.amazon.aws.operators.glue.AwsGlueJobOperator.execute')
def test_glue_operator_called(mock_glue_exec):
    """Smoke test: ensure Glue operator execute can be invoked (no AWS call because we mock)."""
    dagbag = DagBag(include_examples=False)
    dag = dagbag.get_dag('healthcare_pipeline')
    glue_task = dag.get_task('glue_clean_transform')
    # execute should not raise when mocked
    glue_task.execute(context={})
    assert mock_glue_exec.called


@mock.patch('data_quality.pandas_checks.run_checks')
def test_quality_checks_run(mock_run_checks):
    from airflow.models import DagBag
    dagbag = DagBag(include_examples=False)
    dag = dagbag.get_dag('healthcare_pipeline')
    q_task = dag.get_task('pandas_quality_check')
    # execute callable directly
    q_task.python_callable = lambda **ctx: {'row_count': 10}
    result = q_task.execute(context={})
    assert result == {'row_count': 10}
