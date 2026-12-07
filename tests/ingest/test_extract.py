"""
Tests for the batch extraction stage.

Validates:
- Discovery and copying of customer profile and activity CSV files.
- Extraction summary counts.
- Skipping files already present in Bronze.
- Creation of the Bronze directory.
- Expected errors for missing source files or directories.

Create or update these tests whenever pipelines/batch/extract.py changes.
Run with: uv run pytest tests/ingest/test_extract.py -v
"""

import pytest

from telecom_churn_app.pipelines.batch import extract as extract_module


@pytest.fixture
def source_and_bronze_dirs(tmp_path, monkeypatch):
    """Provide isolated source and Bronze directories for each test."""
    source_dir = tmp_path / "source"
    bronze_dir = tmp_path / "bronze"

    source_dir.mkdir()

    monkeypatch.setattr(
        extract_module.settings,
        "DATA_SOURCE_DIR",
        source_dir,
    )
    monkeypatch.setattr(
        extract_module.settings,
        "BRONZE_DIR",
        bronze_dir,
    )

    return source_dir, bronze_dir


def test_extract_copies_source_files(source_and_bronze_dirs):
    """Copy profiles and activity files and return correct counts."""
    source_dir, bronze_dir = source_and_bronze_dirs

    files = {
        "customer_profiles.csv": "customer_id,age\n1,25\n",
        "activity_2026-11-19.csv": "event_id,customer_id\n1,1\n",
        "activity_2026-11-20.csv": "event_id,customer_id\n2,1\n",
    }

    for filename, content in files.items():
        (source_dir / filename).write_text(content, encoding="utf-8")

    summary = extract_module.extract()

    assert summary == {
        "profiles_discovered": 1,
        "activities_discovered": 2,
        "copied": 3,
        "skipped": 0,
    }

    assert bronze_dir.is_dir()

    for filename, content in files.items():
        bronze_file = bronze_dir / filename
        assert bronze_file.exists()
        assert bronze_file.read_text(encoding="utf-8") == content


def test_extract_skips_existing_files(source_and_bronze_dirs):
    """Existing Bronze files are not overwritten."""
    source_dir, bronze_dir = source_and_bronze_dirs
    bronze_dir.mkdir()

    (source_dir / "customer_profiles.csv").write_text(
        "customer_id,age\n1,25\n",
        encoding="utf-8",
    )
    (source_dir / "activity_2026-11-20.csv").write_text(
        "event_id,customer_id\n1,1\n",
        encoding="utf-8",
    )

    existing_file = bronze_dir / "customer_profiles.csv"
    existing_file.write_text("existing content", encoding="utf-8")

    summary = extract_module.extract()

    assert summary == {
        "profiles_discovered": 1,
        "activities_discovered": 1,
        "copied": 1,
        "skipped": 1,
    }

    assert existing_file.read_text(encoding="utf-8") == "existing content"
    assert (bronze_dir / "activity_2026-11-20.csv").exists()


def test_extract_raises_when_source_directory_is_missing(
    tmp_path,
    monkeypatch,
):
    """Extraction fails when the source directory does not exist."""
    monkeypatch.setattr(
        extract_module.settings,
        "DATA_SOURCE_DIR",
        tmp_path / "missing_source",
    )
    monkeypatch.setattr(
        extract_module.settings,
        "BRONZE_DIR",
        tmp_path / "bronze",
    )

    with pytest.raises(FileNotFoundError, match="Source directory does not exist"):
        extract_module.extract()


def test_extract_raises_when_profiles_file_is_missing(
    source_and_bronze_dirs,
):
    """Extraction fails when no customer profiles CSV exists."""
    source_dir, _ = source_and_bronze_dirs

    (source_dir / "activity_2026-11-20.csv").write_text(
        "event_id,customer_id\n1,1\n",
        encoding="utf-8",
    )

    with pytest.raises(
        FileNotFoundError,
        match="Customer profiles file was not found",
    ):
        extract_module.extract()


def test_extract_raises_when_activity_files_are_missing(
    source_and_bronze_dirs,
):
    """Extraction fails when no activity CSV exists."""
    source_dir, _ = source_and_bronze_dirs

    (source_dir / "customer_profiles.csv").write_text(
        "customer_id,age\n1,25\n",
        encoding="utf-8",
    )

    with pytest.raises(
        FileNotFoundError,
        match="No activity files were found",
    ):
        extract_module.extract()
