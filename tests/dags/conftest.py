"""Shared fixtures for Airflow DAG tests.

Purpose:
    Load the actual project DAG modules using the Airflow installation
    available in the test environment.

Create this file when:
    Multiple DAG test modules need to load DAG definitions consistently.

Run:
    Automatically through pytest when running tests/dags/.

Related application files:
    dags/batch_pipeline.py
    dags/ml_training.py
"""

import importlib.util
import sys
from pathlib import Path

import pytest

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DAGS_DIR = PROJECT_ROOT / "dags"


def load_dag_module(dag_file: str):
    """Load a DAG Python file as a module."""

    file_path = DAGS_DIR / dag_file
    module_name = f"test_dag_{file_path.stem}"

    spec = importlib.util.spec_from_file_location(
        module_name,
        file_path,
    )

    if spec is None or spec.loader is None:
        raise ImportError(f"Could not load DAG file: {file_path}")

    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module
    spec.loader.exec_module(module)

    return module


@pytest.fixture(scope="module")
def batch_dag_module():
    """Load the batch pipeline DAG module."""
    return load_dag_module("batch_pipeline.py")


@pytest.fixture(scope="module")
def ml_dag_module():
    """Load the ML training DAG module."""
    return load_dag_module("ml_training.py")
