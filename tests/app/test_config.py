"""
Test purpose:
    Validate application configuration, environment variable handling,
    data paths, secret handling, and PostgreSQL URL construction.

When to create:
    When creating or modifying core/config.py.

When to run:
    - After changing application settings.
    - After adding or renaming environment variables.
    - After changing database connection configuration.
    - After changing project data or artifact paths.

Related application files:
    src/telecom_churn_app/core/config.py
    .env
"""

from pathlib import Path

from pydantic import SecretStr

from telecom_churn_app.core.config import PROJECT_ROOT, Settings
from pydantic_settings import SettingsConfigDict


def test_default_application_settings() -> None:
    """Verify default application configuration values."""

    config = Settings(_env_file=None)

    assert config.APP_NAME == "Telecom Churn Prediction Platform"
    assert config.ENVIRONMENT == "development"
    assert config.DEBUG is True


def test_default_database_settings() -> None:
    """Verify default PostgreSQL configuration."""

    config = Settings(_env_file=None)

    assert config.DB_HOST == "localhost"
    assert config.DB_PORT == 5432
    assert config.DB_NAME == "DB_TELECOM"
    assert config.DB_USER == "postgres"
    assert isinstance(config.DB_PASSWORD, SecretStr)


def test_default_kafka_settings() -> None:
    """Verify default Kafka configuration."""

    config = Settings(_env_file=None)

    assert config.KAFKA_BOOTSTRAP_SERVERS == "localhost:9092"
    assert config.KAFKA_TOPIC == "telco.activity.raw"


def test_environment_variables_override_defaults(
    monkeypatch,
) -> None:
    """Verify environment variables override default settings."""

    monkeypatch.setenv("APP_NAME", "Test Telecom Application")
    monkeypatch.setenv("ENVIRONMENT", "testing")
    monkeypatch.setenv("DEBUG", "false")
    monkeypatch.setenv("DB_HOST", "test-postgres")
    monkeypatch.setenv("DB_PORT", "5433")
    monkeypatch.setenv("DB_NAME", "DB_TELECOM_TEST")
    monkeypatch.setenv("DB_PASSWORD", "test-password")

    config = Settings(_env_file=None)

    assert config.APP_NAME == "Test Telecom Application"
    assert config.ENVIRONMENT == "testing"
    assert config.DEBUG is False
    assert config.DB_HOST == "test-postgres"
    assert config.DB_PORT == 5433
    assert config.DB_NAME == "DB_TELECOM_TEST"
    assert config.DB_PASSWORD.get_secret_value() == "test-password"


def test_default_data_paths() -> None:
    """Verify data directories are derived from the project root."""

    config = Settings(_env_file=None)

    assert config.DATA_DIR == PROJECT_ROOT / "data"
    assert config.DATA_SOURCE_DIR == config.DATA_DIR / "source"
    assert config.BRONZE_DIR == config.DATA_DIR / "bronze"
    assert config.SILVER_DIR == config.DATA_DIR / "silver"
    assert config.GOLD_DIR == config.DATA_DIR / "gold"
    assert config.CHECKPOINTS_DIR == config.DATA_DIR / "checkpoints"


def test_default_model_artifact_path() -> None:
    """Verify the model artifact path."""

    config = Settings(_env_file=None)

    assert config.ARTIFACTS_DIR == PROJECT_ROOT / "artifacts"
    assert config.MODEL_PATH == (config.ARTIFACTS_DIR / "churn_model.joblib")


def test_database_url_construction() -> None:
    """Verify PostgreSQL URL components without exposing credentials."""

    config = Settings(
        _env_file=None,
        DB_HOST="test-postgres",
        DB_PORT=5433,
        DB_NAME="DB_TELECOM_TEST",
        DB_USER="test-user",
        DB_PASSWORD="test-password",
    )

    database_url = config.database_url

    assert database_url.drivername == "postgresql+psycopg2"
    assert database_url.username == "test-user"
    assert database_url.password == "test-password"
    assert database_url.host == "test-postgres"
    assert database_url.port == 5433
    assert database_url.database == "DB_TELECOM_TEST"
