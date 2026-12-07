"""
Tests for the messaging customer repository.

What this file validates:
- SQLAlchemy engine creation and environment configuration.
- Retrieving customer IDs from PostgreSQL.
- Loading and validating historical activity CSV files.
- Retrieving customer profiles from PostgreSQL.
- Inserting new customers with transaction and table-lock handling.
- Empty data and invalid input handling.

When to create or update:
- When messaging/customer_repository.py is created or modified.
- When database queries, CSV loading, or customer insertion changes.

When to run:
- Immediately after modifying messaging/customer_repository.py.
- Before integrating repository changes with the Kafka producer.

Related application files:
- src/telecom_churn_app/messaging/customer_repository.py
- src/telecom_churn_app/messaging/producer.py
- src/telecom_churn_app/messaging/event_generator.py
"""

from pathlib import Path
from unittest.mock import MagicMock, call

import pandas as pd
import pytest
from sqlalchemy.engine import URL

from telecom_churn_app.messaging import customer_repository

# ---------------------------------------------------------------------
# Shared test data
# ---------------------------------------------------------------------

ACTIVITY_COLUMNS = [
    "event_id",
    "customer_id",
    "activity_date",
    "usage_minutes",
    "data_gb",
    "support_call",
    "late_payment",
]


def create_activity_dataframe(customer_id=73):
    """Return a valid historical activity DataFrame."""

    return pd.DataFrame(
        [
            {
                "event_id": "event-001",
                "customer_id": customer_id,
                "activity_date": "2026-11-20",
                "usage_minutes": 100,
                "data_gb": 10.5,
                "support_call": 0,
                "late_payment": 0,
            }
        ],
        columns=ACTIVITY_COLUMNS,
    )


def create_connection_mock():
    """Return an engine and connection context-manager mocks."""

    engine = MagicMock()
    connection = MagicMock()

    engine.connect.return_value.__enter__.return_value = connection

    return engine, connection


# ---------------------------------------------------------------------
# Database engine creation
# ---------------------------------------------------------------------


def test_create_db_engine_uses_environment_configuration(monkeypatch):
    monkeypatch.setenv("DB_USER", "test_user")
    monkeypatch.setenv("DB_PASSWORD", "test_password")
    monkeypatch.setenv("DB_HOST", "test_host")
    monkeypatch.setenv("DB_PORT", "5433")
    monkeypatch.setenv("DB_NAME", "DB_TELECOM_TEST")

    engine_instance = MagicMock()
    create_engine_mock = MagicMock(return_value=engine_instance)

    monkeypatch.setattr(
        customer_repository,
        "create_engine",
        create_engine_mock,
    )

    result = customer_repository.create_db_engine()

    assert result is engine_instance

    create_engine_mock.assert_called_once()

    database_url = create_engine_mock.call_args.args[0]

    assert isinstance(database_url, URL)
    assert database_url.drivername == "postgresql+psycopg2"
    assert database_url.username == "test_user"
    assert database_url.password == "test_password"
    assert database_url.host == "test_host"
    assert database_url.port == 5433
    assert database_url.database == "DB_TELECOM_TEST"

    assert create_engine_mock.call_args.kwargs == {
        "pool_pre_ping": True,
    }


def test_create_db_engine_uses_default_optional_environment_values(monkeypatch):
    monkeypatch.setenv("DB_PASSWORD", "test_password")

    for variable in ("DB_USER", "DB_HOST", "DB_PORT", "DB_NAME"):
        monkeypatch.delenv(variable, raising=False)

    create_engine_mock = MagicMock()

    monkeypatch.setattr(
        customer_repository,
        "create_engine",
        create_engine_mock,
    )

    customer_repository.create_db_engine()

    database_url = create_engine_mock.call_args.args[0]

    assert database_url.username == "postgres"
    assert database_url.host == "postgres"
    assert database_url.port == 5432
    assert database_url.database == "DB_TELECOM"


def test_create_db_engine_requires_database_password(monkeypatch):
    monkeypatch.delenv("DB_PASSWORD", raising=False)

    with pytest.raises(KeyError, match="DB_PASSWORD"):
        customer_repository.create_db_engine()


# ---------------------------------------------------------------------
# Customer ID retrieval
# ---------------------------------------------------------------------


def test_get_customer_ids_returns_integer_ids():
    engine, connection = create_connection_mock()

    connection.execute.return_value.scalars.return_value.all.return_value = [
        73,
        74,
        75,
    ]

    result = customer_repository.get_customer_ids(engine)

    assert result == [73, 74, 75]

    engine.connect.assert_called_once_with()
    connection.execute.assert_called_once()

    assert "raw.customers" in str(connection.execute.call_args.args[0])

    connection.execute.return_value.scalars.assert_called_once_with()


def test_get_customer_ids_converts_string_ids_to_integers():
    engine, connection = create_connection_mock()

    connection.execute.return_value.scalars.return_value.all.return_value = [
        "73",
        "74",
    ]

    result = customer_repository.get_customer_ids(engine)

    assert result == [73, 74]
    assert all(isinstance(customer_id, int) for customer_id in result)


def test_get_customer_ids_raises_when_no_customers_exist():
    engine, connection = create_connection_mock()

    connection.execute.return_value.scalars.return_value.all.return_value = []

    with pytest.raises(
        ValueError,
        match="No customers found in raw.customers",
    ):
        customer_repository.get_customer_ids(engine)


# ---------------------------------------------------------------------
# Historical activity CSV loading
# ---------------------------------------------------------------------


def test_load_activity_records_loads_multiple_csv_files(tmp_path):
    first_file = tmp_path / "activity_2026-11-19.csv"
    second_file = tmp_path / "activity_2026-11-20.csv"

    first_df = create_activity_dataframe(customer_id=73)
    second_df = create_activity_dataframe(customer_id=74)

    first_df.to_csv(first_file, index=False)
    second_df.to_csv(second_file, index=False)

    result = customer_repository.load_activity_records(tmp_path)

    assert len(result) == 2

    assert [record["customer_id"] for record in result] == [
        73,
        74,
    ]

    assert all(isinstance(record["customer_id"], int) for record in result)

    assert all(isinstance(record["activity_date"], pd.Timestamp) for record in result)


def test_load_activity_records_raises_when_no_csv_files_exist(tmp_path):
    with pytest.raises(
        FileNotFoundError,
        match="No activity CSV files found",
    ):
        customer_repository.load_activity_records(tmp_path)


def test_load_activity_records_ignores_non_activity_csv_files(tmp_path):
    unrelated_file = tmp_path / "customers.csv"
    unrelated_file.write_text(
        "customer_id\n73\n",
        encoding="utf-8",
    )

    with pytest.raises(
        FileNotFoundError,
        match="No activity CSV files found",
    ):
        customer_repository.load_activity_records(tmp_path)


def test_load_activity_records_raises_when_required_columns_are_missing(
    tmp_path,
):
    file_path = tmp_path / "activity_2026-11-20.csv"

    pd.DataFrame(
        [
            {
                "event_id": "event-001",
                "customer_id": 73,
                "activity_date": "2026-11-20",
            }
        ]
    ).to_csv(file_path, index=False)

    with pytest.raises(
        ValueError,
        match="Missing columns in activity_2026-11-20.csv",
    ):
        customer_repository.load_activity_records(tmp_path)


def test_load_activity_records_raises_when_combined_data_is_empty(tmp_path):
    file_path = tmp_path / "activity_2026-11-20.csv"

    pd.DataFrame(columns=ACTIVITY_COLUMNS).to_csv(
        file_path,
        index=False,
    )

    with pytest.raises(
        ValueError,
        match="Historical activity data is empty",
    ):
        customer_repository.load_activity_records(tmp_path)


def test_load_activity_records_converts_customer_ids_and_dates(tmp_path):
    file_path = tmp_path / "activity_2026-11-20.csv"

    df = create_activity_dataframe()
    df["customer_id"] = df["customer_id"].astype(str)

    df.to_csv(file_path, index=False)

    result = customer_repository.load_activity_records(tmp_path)

    record = result[0]

    assert record["customer_id"] == 73
    assert isinstance(record["customer_id"], int)

    assert isinstance(record["activity_date"], pd.Timestamp)
    assert record["activity_date"] == pd.Timestamp("2026-11-20")


def test_load_activity_records_raises_for_invalid_activity_date(tmp_path):
    file_path = tmp_path / "activity_2026-11-20.csv"

    df = create_activity_dataframe()
    df["activity_date"] = "invalid-date"

    df.to_csv(file_path, index=False)

    with pytest.raises(ValueError):
        customer_repository.load_activity_records(tmp_path)


# ---------------------------------------------------------------------
# Customer profile retrieval
# ---------------------------------------------------------------------


def test_get_customer_profiles_returns_dictionaries():
    engine, connection = create_connection_mock()

    profiles = [
        {
            "age": 30,
            "region": "Cairo",
            "plan_type": "Premium",
            "contract_type": "Annual",
            "monthly_fee": 350.0,
            "autopay": 1,
        },
        {
            "age": 35,
            "region": "Alex",
            "plan_type": "Plus",
            "contract_type": "Monthly",
            "monthly_fee": 200.0,
            "autopay": 0,
        },
    ]

    connection.execute.return_value.mappings.return_value.all.return_value = profiles

    result = customer_repository.get_customer_profiles(engine)

    assert result == profiles
    assert all(isinstance(profile, dict) for profile in result)

    engine.connect.assert_called_once_with()
    connection.execute.assert_called_once()

    assert "raw.customers" in str(connection.execute.call_args.args[0])

    connection.execute.return_value.mappings.assert_called_once_with()


def test_get_customer_profiles_raises_when_no_profiles_exist():
    engine, connection = create_connection_mock()

    connection.execute.return_value.mappings.return_value.all.return_value = []

    with pytest.raises(
        ValueError,
        match="No existing customer profiles found",
    ):
        customer_repository.get_customer_profiles(engine)


# ---------------------------------------------------------------------
# New customer insertion
# ---------------------------------------------------------------------


def test_insert_new_customer_locks_table_and_returns_customer_id():
    engine = MagicMock()
    connection = MagicMock()

    engine.begin.return_value.__enter__.return_value = connection

    insert_result = MagicMock()
    insert_result.scalar_one.return_value = 1001

    connection.execute.side_effect = [
        MagicMock(),
        insert_result,
    ]

    customer_profile = {
        "age": 35,
        "region": "Alex",
        "plan_type": "Plus",
        "contract_type": "Monthly",
        "tenure_months": 0,
        "monthly_fee": 200.0,
        "autopay": 1,
        "churned": 0,
    }

    result = customer_repository.insert_new_customer(
        engine=engine,
        customer_profile=customer_profile,
    )

    assert result == 1001
    assert isinstance(result, int)

    engine.begin.assert_called_once_with()

    assert connection.execute.call_count == 2

    lock_call = connection.execute.call_args_list[0]
    insert_call = connection.execute.call_args_list[1]

    assert "LOCK TABLE raw.customers IN EXCLUSIVE MODE" in str(lock_call.args[0])

    assert "INSERT INTO raw.customers" in str(insert_call.args[0])

    assert insert_call.args[1] == customer_profile

    insert_result.scalar_one.assert_called_once_with()


def test_insert_new_customer_converts_generated_id_to_integer():
    engine = MagicMock()
    connection = MagicMock()

    engine.begin.return_value.__enter__.return_value = connection

    insert_result = MagicMock()
    insert_result.scalar_one.return_value = "1002"

    connection.execute.side_effect = [
        MagicMock(),
        insert_result,
    ]

    customer_profile = {
        "age": 28,
        "region": "Cairo",
        "plan_type": "Basic",
        "contract_type": "Annual",
        "tenure_months": 0,
        "monthly_fee": 150.0,
        "autopay": 1,
        "churned": 0,
    }

    result = customer_repository.insert_new_customer(
        engine=engine,
        customer_profile=customer_profile,
    )

    assert result == 1002
    assert isinstance(result, int)


def test_insert_new_customer_propagates_database_errors():
    engine = MagicMock()
    connection = MagicMock()

    engine.begin.return_value.__enter__.return_value = connection

    connection.execute.side_effect = RuntimeError("Database insertion failed")

    customer_profile = {
        "age": 35,
        "region": "Alex",
        "plan_type": "Plus",
        "contract_type": "Monthly",
        "tenure_months": 0,
        "monthly_fee": 200.0,
        "autopay": 1,
        "churned": 0,
    }

    with pytest.raises(
        RuntimeError,
        match="Database insertion failed",
    ):
        customer_repository.insert_new_customer(
            engine=engine,
            customer_profile=customer_profile,
        )

    engine.begin.assert_called_once_with()
    assert connection.execute.call_count == 1
