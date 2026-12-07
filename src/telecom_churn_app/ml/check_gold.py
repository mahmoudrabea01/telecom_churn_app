"""Validate the Gold customer churn dataset before model training."""

import os
import sys
from dataclasses import dataclass, field

from sqlalchemy import create_engine, inspect, text
from sqlalchemy.engine import Engine, URL

SCHEMA = "analytics"
TABLE = "ml_customer_churn_dataset"
MINIMUM_ROW_COUNT = 500

REQUIRED_COLUMNS = {
    "customer_id",
    "age",
    "region",
    "plan_type",
    "contract_type",
    "tenure_months",
    "monthly_fee",
    "autopay",
    "total_usage_minutes",
    "total_data_gb",
    "total_support_calls",
    "total_late_payments",
    "avg_usage_minutes",
    "avg_data_gb",
    "activity_days",
    "churned",
}


@dataclass
class ValidationReport:
    passed: list[str] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)
    failed: list[str] = field(default_factory=list)

    def print_report(self) -> None:
        print("\n========== GOLD DATASET VALIDATION ==========")

        for message in self.passed:
            print(f"[PASS] {message}")

        for message in self.warnings:
            print(f"[WARNING] {message}")

        for message in self.failed:
            print(f"[FAIL] {message}")

        print("\n---------------------------------------------")
        print(f"Passed:   {len(self.passed)}")
        print(f"Warnings: {len(self.warnings)}")
        print(f"Failed:   {len(self.failed)}")
        print("---------------------------------------------")

        if self.failed:
            print("Result: VALIDATION FAILED")
        else:
            print("Result: STRUCTURAL VALIDATION PASSED")


def get_db_engine() -> Engine:
    """Create a SQLAlchemy engine using environment variables."""

    database_url = os.getenv("DATABASE_URL")

    if database_url:
        return create_engine(database_url, pool_pre_ping=True)

    database_url = URL.create(
        drivername=os.getenv("DB_DRIVER", "postgresql+psycopg"),
        username=os.getenv("DB_USER", "postgres"),
        password=os.getenv("DB_PASSWORD"),
        host=os.getenv("DB_HOST", "localhost"),
        port=int(os.getenv("DB_PORT", "5433")),
        database=os.getenv("DB_NAME", "DB_TELECOM"),
    )

    return create_engine(database_url, pool_pre_ping=True)


def check_connection(engine: Engine, report: ValidationReport) -> bool:
    """Check whether PostgreSQL is reachable."""

    try:
        with engine.connect() as connection:
            connection.execute(text("SELECT 1"))

        report.passed.append("PostgreSQL connection successful.")
        return True

    except Exception as error:
        report.failed.append(f"PostgreSQL connection failed: {error}")
        return False


def check_table_exists(engine: Engine, report: ValidationReport) -> bool:
    """Check whether the Gold ML table exists."""

    inspector = inspect(engine)

    if inspector.has_table(TABLE, schema=SCHEMA):
        report.passed.append(f"Table {SCHEMA}.{TABLE} exists.")
        return True

    report.failed.append(f"Table {SCHEMA}.{TABLE} does not exist.")
    return False


def check_required_columns(
    engine: Engine,
    report: ValidationReport,
) -> bool:
    """Check that all expected columns exist."""

    inspector = inspect(engine)

    actual_columns = {
        column["name"] for column in inspector.get_columns(TABLE, schema=SCHEMA)
    }

    missing_columns = REQUIRED_COLUMNS - actual_columns

    if missing_columns:
        report.failed.append(f"Missing required columns: {sorted(missing_columns)}")
        return False

    report.passed.append("All required columns exist.")
    return True


def check_row_count(engine: Engine, report: ValidationReport) -> int:
    """Check whether the dataset meets the minimum record requirement."""

    query = text(f"SELECT COUNT(*) FROM {SCHEMA}.{TABLE}")

    with engine.connect() as connection:
        row_count = connection.execute(query).scalar_one()

    if row_count > MINIMUM_ROW_COUNT:
        report.passed.append(f"Dataset contains {row_count:,} records.")
    else:
        report.failed.append(
            f"Gold ML dataset contains only {row_count:,} records. "
            f"Minimum required: {MINIMUM_ROW_COUNT + 1:,}."
        )

    return row_count


def check_duplicates(engine: Engine, report: ValidationReport) -> None:
    """Check whether customer_id is unique."""

    query = text(f"""
        SELECT COUNT(*)
        FROM (
            SELECT customer_id
            FROM {SCHEMA}.{TABLE}
            GROUP BY customer_id
            HAVING COUNT(*) > 1
        ) AS duplicates
    """)

    with engine.connect() as connection:
        duplicate_count = connection.execute(query).scalar_one()

    if duplicate_count == 0:
        report.passed.append("No duplicate customer_id values found.")
    else:
        report.failed.append(f"Found {duplicate_count:,} duplicated customer IDs.")


def check_missing_values(engine: Engine, report: ValidationReport) -> None:
    """Check for NULL values in required columns."""

    columns_sql = ", ".join(
        f'COUNT(*) FILTER (WHERE "{column}" IS NULL) AS "{column}"'
        for column in sorted(REQUIRED_COLUMNS)
    )

    query = text(f"SELECT {columns_sql} FROM {SCHEMA}.{TABLE}")

    with engine.connect() as connection:
        result = connection.execute(query).mappings().one()

    missing_values = {column: count for column, count in result.items() if count > 0}

    if not missing_values:
        report.passed.append("No missing values in required columns.")
    else:
        report.failed.append(f"Missing values found: {missing_values}")


def check_invalid_values(engine: Engine, report: ValidationReport) -> None:
    """Check basic domain constraints for numeric and binary fields."""

    query = text(f"""
        SELECT
            COUNT(*) FILTER (
                WHERE age < 0 OR age > 120
            ) AS invalid_age,

            COUNT(*) FILTER (
                WHERE tenure_months < 0
            ) AS invalid_tenure,

            COUNT(*) FILTER (
                WHERE monthly_fee < 0
            ) AS invalid_monthly_fee,

            COUNT(*) FILTER (
                WHERE autopay NOT IN (0, 1)
            ) AS invalid_autopay,

            COUNT(*) FILTER (
                WHERE churned NOT IN (0, 1)
            ) AS invalid_churned,

            COUNT(*) FILTER (
                WHERE total_usage_minutes < 0
                   OR total_data_gb < 0
                   OR total_support_calls < 0
                   OR total_late_payments < 0
                   OR avg_usage_minutes < 0
                   OR avg_data_gb < 0
                   OR activity_days < 0
            ) AS invalid_activity_features

        FROM {SCHEMA}.{TABLE}
    """)

    with engine.connect() as connection:
        result = connection.execute(query).mappings().one()

    invalid_values = {column: count for column, count in result.items() if count > 0}

    if not invalid_values:
        report.passed.append("No invalid numeric or binary values found.")
    else:
        report.failed.append(f"Invalid values found: {invalid_values}")


def check_target_distribution(
    engine: Engine,
    report: ValidationReport,
) -> None:
    """Check whether both churn classes are represented."""

    query = text(f"""
        SELECT churned, COUNT(*) AS customer_count
        FROM {SCHEMA}.{TABLE}
        GROUP BY churned
        ORDER BY churned
    """)

    with engine.connect() as connection:
        rows = connection.execute(query).mappings().all()

    distribution = {row["churned"]: row["customer_count"] for row in rows}

    if 0 not in distribution or 1 not in distribution:
        report.failed.append(f"Both target classes are required. Found: {distribution}")
        return

    report.passed.append(f"Target distribution: {distribution}")


def check_provisional_labels(
    engine: Engine,
    report: ValidationReport,
) -> None:
    """
    Detect possible provisional labels.

    This is a temporary safety check, not a definitive
    determination of training eligibility.
    """

    query = text(f"""
        SELECT COUNT(*)
        FROM {SCHEMA}.{TABLE}
        WHERE tenure_months = 0
          AND churned = 0
    """)

    with engine.connect() as connection:
        count = connection.execute(query).scalar_one()

    if count > 0:
        report.failed.append(
            f"Found {count:,} possible provisional labels. "
            "Training is blocked until their eligibility is verified."
        )
    else:
        report.passed.append("No suspected provisional labels were found.")


def run_gold_checks() -> ValidationReport:
    """Run all Gold dataset validation checks."""

    report = ValidationReport()
    engine = get_db_engine()

    try:
        if not check_connection(engine, report):
            return report

        if not check_table_exists(engine, report):
            return report

        if not check_required_columns(engine, report):
            return report

        row_count = check_row_count(engine, report)

        if row_count <= MINIMUM_ROW_COUNT:
            return report

        check_duplicates(engine, report)
        check_missing_values(engine, report)
        check_invalid_values(engine, report)
        check_target_distribution(engine, report)
        check_provisional_labels(engine, report)

        return report

    finally:
        engine.dispose()


def main() -> None:
    try:
        report = run_gold_checks()
        report.print_report()

        if report.failed:
            sys.exit(1)

    except Exception as error:
        print(f"\nUnexpected validation error: {error}")
        sys.exit(1)


if __name__ == "__main__":
    main()
