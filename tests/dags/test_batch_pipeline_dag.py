"""Tests for the Telecom Customer Churn batch Airflow DAG.

Purpose:
    Validate DAG registration, configuration, task dependencies,
    Docker commands, error handling, and resource cleanup.

Create or update these tests when:
    dags/batch_pipeline.py changes, especially its tasks, configuration,
    Docker execution helper, or container commands.

Run:
    pytest tests/dags/test_batch_pipeline_dag.py -v

Related application file:
    dags/batch_pipeline.py
"""

from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest


def test_dag_is_registered(batch_dag_module):
    dag = batch_dag_module.dag

    assert dag.dag_id == "batch_pipeline"
    assert set(dag.task_ids) == {
        "run_batch_etl",
        "run_dbt_build",
    }


def test_dag_configuration(batch_dag_module):
    dag = batch_dag_module.dag

    assert dag.schedule is None
    assert dag.catchup is False
    assert dag.max_active_runs == 1
    assert "telecom-churn" in dag.tags
    assert dag.default_args["owner"] == "telecom-churn"


def test_task_retries_configuration(batch_dag_module):
    dag = batch_dag_module.dag

    for task in dag.tasks:
        assert task.retries == 1
        assert task.retry_delay.total_seconds() == 300


def test_task_dependencies(batch_dag_module):
    dag = batch_dag_module.dag

    batch_etl = dag.get_task("run_batch_etl")
    dbt_build = dag.get_task("run_dbt_build")

    assert batch_etl.upstream_task_ids == set()
    assert dbt_build.upstream_task_ids == {"run_batch_etl"}


def test_task_callables(batch_dag_module):
    dag = batch_dag_module.dag

    assert (
        dag.get_task("run_batch_etl").python_callable is batch_dag_module.run_batch_etl
    )

    assert (
        dag.get_task("run_dbt_build").python_callable is batch_dag_module.run_dbt_build
    )


@patch("docker.from_env")
def test_execute_container_command_success(
    mock_from_env,
    batch_dag_module,
):
    client = MagicMock()
    container = MagicMock()

    client.containers.get.return_value = container
    container.exec_run.return_value = SimpleNamespace(
        exit_code=0,
        output=b"Command completed",
    )

    mock_from_env.return_value = client

    batch_dag_module.execute_container_command(
        container_name="telco-spark-batch",
        command=["python", "-m", "example"],
        working_directory="/opt/project",
    )

    client.containers.get.assert_called_once_with(
        "telco-spark-batch",
    )

    container.exec_run.assert_called_once_with(
        cmd=["python", "-m", "example"],
        workdir="/opt/project",
        environment=None,
        stdout=True,
        stderr=True,
    )

    client.close.assert_called_once()


@patch("docker.from_env")
def test_execute_container_command_raises_on_failure(
    mock_from_env,
    batch_dag_module,
):
    client = MagicMock()
    container = MagicMock()

    client.containers.get.return_value = container
    container.exec_run.return_value = SimpleNamespace(
        exit_code=1,
        output=b"Command failed",
    )

    mock_from_env.return_value = client

    with pytest.raises(RuntimeError, match="exit code 1"):
        batch_dag_module.execute_container_command(
            container_name="telco-spark-batch",
            command=["python", "-m", "example"],
            working_directory="/opt/project",
        )

    client.close.assert_called_once()


@patch("docker.from_env")
def test_execute_container_command_closes_client_on_lookup_error(
    mock_from_env,
    batch_dag_module,
):
    client = MagicMock()

    client.containers.get.side_effect = RuntimeError(
        "Container not found",
    )

    mock_from_env.return_value = client

    with pytest.raises(RuntimeError, match="Container not found"):
        batch_dag_module.execute_container_command(
            container_name="telco-spark-batch",
            command=["python"],
            working_directory="/opt/project",
        )

    client.close.assert_called_once()


def test_run_batch_etl_uses_correct_container(
    batch_dag_module,
):
    with patch.object(
        batch_dag_module,
        "execute_container_command",
    ) as mock_execute:
        batch_dag_module.run_batch_etl()

    mock_execute.assert_called_once_with(
        container_name="telco-spark-batch",
        command=[
            "/opt/spark-venv/bin/python",
            "-m",
            "telecom_churn_app.pipelines.batch.pipeline",
        ],
        working_directory="/opt/project",
    )


def test_run_dbt_build_uses_correct_container_and_environment(
    batch_dag_module,
):
    with patch.object(
        batch_dag_module,
        "execute_container_command",
    ) as mock_execute:
        batch_dag_module.run_dbt_build()

    mock_execute.assert_called_once_with(
        container_name="telco-api",
        command=[
            "/opt/telecom-venv/bin/dbt",
            "build",
            "--project-dir",
            "/app/dbt/telecom",
            "--profiles-dir",
            "/app/dbt/telecom",
        ],
        working_directory="/app",
        environment={
            "DBT_HOST": "postgres",
            "DBT_PORT": "5432",
        },
    )
