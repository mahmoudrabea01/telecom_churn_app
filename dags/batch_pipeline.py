"""Airflow DAG for the Telecom Customer Churn batch pipeline."""

import logging
from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator

logger = logging.getLogger(__name__)


def execute_container_command(
    container_name: str,
    command: list[str],
    working_directory: str,
    environment: dict[str, str] | None = None,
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
            environment=environment,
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


def run_batch_etl() -> None:
    """Run the existing PySpark batch pipeline."""

    execute_container_command(
        container_name="telco-spark-batch",
        command=[
            "/opt/spark-venv/bin/python",
            "-m",
            "telecom_churn_app.pipelines.batch.pipeline",
        ],
        working_directory="/opt/project",
    )


def run_dbt_build() -> None:
    """Build dbt models inside the API container."""

    execute_container_command(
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


with DAG(
    dag_id="batch_pipeline",
    description="Telecom Customer Churn batch ETL and dbt pipeline",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "telecom-churn",
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
    },
    tags=["telecom-churn", "batch", "dbt"],
) as dag:

    batch_etl = PythonOperator(
        task_id="run_batch_etl",
        python_callable=run_batch_etl,
    )

    dbt_build = PythonOperator(
        task_id="run_dbt_build",
        python_callable=run_dbt_build,
    )

    batch_etl.set_downstream(dbt_build)
