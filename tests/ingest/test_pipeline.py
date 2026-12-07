"""
Tests for the batch pipeline orchestrator.

Validates:
- Execution of extraction, transformation, and loading.
- Correct stage execution order.
- Correct combined pipeline summary.
- Spark session cleanup after transformation.
- Failure propagation and prevention of subsequent stages.

Create or update these tests whenever pipelines/batch/pipeline.py changes.
Run with:
uv run pytest tests/ingest/test_pipeline.py -v
"""

from unittest.mock import MagicMock, call

import pytest

from telecom_churn_app.pipelines.batch import pipeline


@pytest.fixture
def mocked_pipeline(monkeypatch):
    """Mock pipeline stages and Spark session."""
    extraction_summary = {
        "profiles_discovered": 1,
        "activities_discovered": 2,
        "copied": 3,
        "skipped": 0,
    }

    transformation_summary = {
        "customer_profiles": 120,
        "daily_activity": 500,
    }

    loading_summary = {
        "customers": 120,
        "daily_activity": 500,
    }

    spark = MagicMock()
    spark_session_builder = MagicMock()
    spark_session_builder.appName.return_value.getOrCreate.return_value = spark

    monkeypatch.setattr(
        pipeline,
        "extract",
        MagicMock(return_value=extraction_summary),
    )
    monkeypatch.setattr(
        pipeline,
        "transform",
        MagicMock(return_value=transformation_summary),
    )
    monkeypatch.setattr(
        pipeline,
        "load",
        MagicMock(return_value=loading_summary),
    )
    monkeypatch.setattr(
        pipeline.SparkSession,
        "builder",
        spark_session_builder,
    )

    return {
        "extract": pipeline.extract,
        "transform": pipeline.transform,
        "load": pipeline.load,
        "spark": spark,
        "builder": spark_session_builder,
        "extraction_summary": extraction_summary,
        "transformation_summary": transformation_summary,
        "loading_summary": loading_summary,
    }


def test_run_pipeline_executes_all_stages(mocked_pipeline):
    """All three pipeline stages execute successfully."""
    pipeline.run_pipeline()

    mocked_pipeline["extract"].assert_called_once_with()
    mocked_pipeline["transform"].assert_called_once_with(mocked_pipeline["spark"])
    mocked_pipeline["load"].assert_called_once_with()


def test_run_pipeline_executes_stages_in_order(mocked_pipeline):
    """Extraction happens before transformation, then loading."""
    execution_order = []

    mocked_pipeline["extract"].side_effect = (
        lambda: execution_order.append("extract")
        or mocked_pipeline["extraction_summary"]
    )

    mocked_pipeline["transform"].side_effect = (
        lambda spark: execution_order.append("transform")
        or mocked_pipeline["transformation_summary"]
    )

    mocked_pipeline["load"].side_effect = (
        lambda: execution_order.append("load") or mocked_pipeline["loading_summary"]
    )

    pipeline.run_pipeline()

    assert execution_order == [
        "extract",
        "transform",
        "load",
    ]


def test_run_pipeline_returns_combined_summary(mocked_pipeline):
    """The returned summary contains results from all stages."""
    summary = pipeline.run_pipeline()

    assert summary == {
        "extraction": mocked_pipeline["extraction_summary"],
        "transformation": mocked_pipeline["transformation_summary"],
        "loading": mocked_pipeline["loading_summary"],
    }


def test_run_pipeline_stops_spark_after_transformation(
    mocked_pipeline,
):
    """Spark is stopped after the transformation stage."""
    pipeline.run_pipeline()

    mocked_pipeline["spark"].sparkContext.setLogLevel.assert_called_once_with("WARN")
    mocked_pipeline["spark"].stop.assert_called_once_with()


def test_run_pipeline_stops_spark_when_transformation_fails(
    mocked_pipeline,
):
    """Spark stops and loading is skipped when transformation fails."""
    mocked_pipeline["transform"].side_effect = RuntimeError("Transformation failed")

    with pytest.raises(RuntimeError, match="Transformation failed"):
        pipeline.run_pipeline()

    mocked_pipeline["spark"].stop.assert_called_once_with()
    mocked_pipeline["load"].assert_not_called()


def test_run_pipeline_stops_after_extraction_failure(
    mocked_pipeline,
):
    """Transformation and loading are skipped when extraction fails."""
    mocked_pipeline["extract"].side_effect = FileNotFoundError("Source data missing")

    with pytest.raises(FileNotFoundError, match="Source data missing"):
        pipeline.run_pipeline()

    mocked_pipeline["transform"].assert_not_called()
    mocked_pipeline["load"].assert_not_called()
    mocked_pipeline["spark"].stop.assert_not_called()
