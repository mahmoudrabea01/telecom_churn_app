"""Tests for the Telecom Customer Churn ML training Airflow DAG.

Purpose:
    Validate DAG registration, configuration, task dependencies,
    Docker execution, training command construction, and error handling.

Create or update these tests when:
    dags/ml_training.py changes, especially its tasks, configuration,
    Docker execution helper, or training command.

Run:
    pytest tests/dags/test_ml_training_dag.py -v

Related application file:
    dags/ml_training.py
"""

from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest


def test_dag_is_registered(ml_dag_module):
    dag = ml_dag_module.dag

    assert dag.dag_id == "ml_training"
    assert set(dag.task_ids) == {
        "check_gold_dataset",
        "train_and_evaluate_model",
    }


def test_dag_configuration(ml_dag_module):
    dag = ml_dag_module.dag

    assert dag.schedule is None
    assert dag.catchup is False
    assert dag.max_active_runs == 1
    assert "machine-learning" in dag.tags
    assert dag.default_args["owner"] == "telecom-churn"


def test_task_retries_configuration(ml_dag_module):
    dag = ml_dag_module.dag

    for task in dag.tasks:
        assert task.retries == 1
        assert task.retry_delay.total_seconds() == 300


def test_task_dependencies(ml_dag_module):
    dag = ml_dag_module.dag

    gold_validation = dag.get_task("check_gold_dataset")
    model_training = dag.get_task("train_and_evaluate_model")

    assert gold_validation.upstream_task_ids == set()
    assert model_training.upstream_task_ids == {
        "check_gold_dataset",
    }


def test_task_callables(ml_dag_module):
    dag = ml_dag_module.dag

    assert (
        dag.get_task("check_gold_dataset").python_callable
        is ml_dag_module.check_gold_dataset
    )

    assert (
        dag.get_task("train_and_evaluate_model").python_callable
        is ml_dag_module.train_and_evaluate_model
    )


@patch("docker.from_env")
def test_execute_container_command_success(
    mock_from_env,
    ml_dag_module,
):
    client = MagicMock()
    container = MagicMock()

    client.containers.get.return_value = container
    container.exec_run.return_value = SimpleNamespace(
        exit_code=0,
        output=b"Command completed",
    )

    mock_from_env.return_value = client

    ml_dag_module.execute_container_command(
        container_name="telco-api",
        command=["python", "-m", "example"],
        working_directory="/app",
    )

    client.containers.get.assert_called_once_with("telco-api")

    container.exec_run.assert_called_once_with(
        cmd=["python", "-m", "example"],
        workdir="/app",
        stdout=True,
        stderr=True,
    )

    client.close.assert_called_once()


@patch("docker.from_env")
def test_execute_container_command_raises_on_failure(
    mock_from_env,
    ml_dag_module,
):
    client = MagicMock()
    container = MagicMock()

    client.containers.get.return_value = container
    container.exec_run.return_value = SimpleNamespace(
        exit_code=1,
        output=b"Training failed",
    )

    mock_from_env.return_value = client

    with pytest.raises(RuntimeError, match="exit code 1"):
        ml_dag_module.execute_container_command(
            container_name="telco-api",
            command=["python", "-m", "example"],
            working_directory="/app",
        )

    client.close.assert_called_once()


@patch("docker.from_env")
def test_execute_container_command_closes_client_on_lookup_error(
    mock_from_env,
    ml_dag_module,
):
    client = MagicMock()

    client.containers.get.side_effect = RuntimeError(
        "Container not found",
    )

    mock_from_env.return_value = client

    with pytest.raises(RuntimeError, match="Container not found"):
        ml_dag_module.execute_container_command(
            container_name="telco-api",
            command=["python"],
            working_directory="/app",
        )

    client.close.assert_called_once()


def test_check_gold_dataset_uses_correct_command(
    ml_dag_module,
):
    with patch.object(
        ml_dag_module,
        "execute_container_command",
    ) as mock_execute:
        ml_dag_module.check_gold_dataset()

    mock_execute.assert_called_once_with(
        container_name="telco-api",
        command=[
            "/opt/telecom-venv/bin/python",
            "-m",
            "telecom_churn_app.ml.check_gold",
        ],
        working_directory="/app",
    )


def test_train_and_evaluate_model_uses_correct_command(
    ml_dag_module,
):
    with patch.object(
        ml_dag_module,
        "execute_container_command",
    ) as mock_execute:
        ml_dag_module.train_and_evaluate_model()

    mock_execute.assert_called_once()

    call_args = mock_execute.call_args.kwargs

    assert call_args["container_name"] == "telco-api"
    assert call_args["working_directory"] == "/app"

    assert call_args["command"][:2] == [
        "/opt/telecom-venv/bin/python",
        "-c",
    ]

    training_script = call_args["command"][2]

    assert "run_training()" in training_script
    assert "evaluate_model(training_result)" in training_script
    assert "print_evaluation_report(evaluation_result)" in training_script
