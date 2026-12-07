"""Preprocessing pipeline for customer churn features."""

from collections import Counter

from sklearn.compose import ColumnTransformer
from sklearn.impute import SimpleImputer
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder, StandardScaler

from telecom_churn_app.ml.dataset import FEATURE_COLUMNS

NUMERICAL_FEATURES = [
    "age",
    "tenure_months",
    "monthly_fee",
    "total_usage_minutes",
    "total_data_gb",
    "total_support_calls",
    "total_late_payments",
    "avg_usage_minutes",
    "avg_data_gb",
    "activity_days",
]

CATEGORICAL_FEATURES = [
    "region",
    "plan_type",
    "contract_type",
]

BINARY_FEATURES = [
    "autopay",
]


def validate_feature_groups() -> None:
    """Ensure every ML feature belongs to exactly one group."""

    all_features = NUMERICAL_FEATURES + CATEGORICAL_FEATURES + BINARY_FEATURES

    feature_counts = Counter(all_features)

    duplicate_features = [
        feature for feature, count in feature_counts.items() if count > 1
    ]

    if duplicate_features:
        raise ValueError(f"Features assigned to multiple groups: {duplicate_features}")

    expected_features = set(FEATURE_COLUMNS)
    actual_features = set(all_features)

    missing_features = expected_features - actual_features
    unexpected_features = actual_features - expected_features

    if missing_features or unexpected_features:
        raise ValueError(
            "Preprocessing feature groups do not match FEATURE_COLUMNS. "
            f"Missing: {sorted(missing_features)}. "
            f"Unexpected: {sorted(unexpected_features)}."
        )


def create_preprocessor() -> ColumnTransformer:
    """Create a reusable preprocessing pipeline."""

    validate_feature_groups()

    numerical_pipeline = Pipeline(
        steps=[
            ("imputer", SimpleImputer(strategy="median")),
            ("scaler", StandardScaler()),
        ]
    )

    categorical_pipeline = Pipeline(
        steps=[
            ("imputer", SimpleImputer(strategy="most_frequent")),
            (
                "encoder",
                OneHotEncoder(
                    handle_unknown="ignore",
                    sparse_output=True,
                ),
            ),
        ]
    )

    binary_pipeline = Pipeline(
        steps=[
            ("imputer", SimpleImputer(strategy="most_frequent")),
        ]
    )

    preprocessor = ColumnTransformer(
        transformers=[
            ("numerical", numerical_pipeline, NUMERICAL_FEATURES),
            ("categorical", categorical_pipeline, CATEGORICAL_FEATURES),
            ("binary", binary_pipeline, BINARY_FEATURES),
        ],
        remainder="drop",
    )

    return preprocessor
