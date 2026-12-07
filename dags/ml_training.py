"""Airflow DAG for the Telecom Customer Churn ML training pipeline."""

import logging
from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator

logger = logging.getLogger(__name__)


def execute_container_command(
    container_name: str,
    command: list[str],
    working_directory: str,
) -> None:
    """Execute a command inside an existing Docker container."""

    import docker

    client = docker.from_env()

    try:
        container = client.containers.get(container_name)

        logger.info(
            "Executing command in container '%s': %s",
            container_name,
            command,
        )

        result = container.exec_run(
            cmd=command,
            workdir=working_directory,
            stdout=True,
            stderr=True,
        )

        output = result.output

        if isinstance(output, bytes):
            logger.info(output.decode("utf-8", errors="replace"))

        elif output:
            for stream_output in output:
                if stream_output:
                    logger.info(stream_output.decode("utf-8", errors="replace"))

        if result.exit_code != 0:
            raise RuntimeError(
                f"Command failed in '{container_name}' "
                f"with exit code {result.exit_code}"
            )

        logger.info(
            "Command completed successfully in '%s'.",
            container_name,
        )

    finally:
        client.close()


def check_gold_dataset() -> None:
    """Validate the Gold dataset before training."""

    execute_container_command(
        container_name="telco-api",
        command=[
            "/opt/telecom-venv/bin/python",
            "-m",
            "telecom_churn_app.ml.check_gold",
        ],
        working_directory="/app",
    )


def train_and_evaluate_model() -> None:
    """Train the model, save its artifact, and evaluate it."""

    training_script = """
from telecom_churn_app.ml.train import run_training
from telecom_churn_app.ml.evaluate import (
    evaluate_model,
    print_evaluation_report,
)

training_result = run_training()

evaluation_result = evaluate_model(training_result)

print_evaluation_report(evaluation_result)
"""

    execute_container_command(
        container_name="telco-api",
        command=[
            "/opt/telecom-venv/bin/python",
            "-c",
            training_script,
        ],
        working_directory="/app",
    )


with DAG(
    dag_id="ml_training",
    description="Telecom Customer Churn ML training and evaluation pipeline",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "telecom-churn",
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
    },
    tags=["telecom-churn", "machine-learning", "training"],
) as dag:

    gold_validation = PythonOperator(
        task_id="check_gold_dataset",
        python_callable=check_gold_dataset,
    )

    model_training = PythonOperator(
        task_id="train_and_evaluate_model",
        python_callable=train_and_evaluate_model,
    )

    gold_validation.set_downstream(model_training)
