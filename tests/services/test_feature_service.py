"""
Test purpose:
    Verify FeatureService retrieves customer features, validates customer
    data, and prepares single-customer and batch feature outputs.

When to create:
    When creating or modifying FeatureService tests.

When to run:
    - After modifying FeatureService.
    - After changing feature validation.
    - After changing the feature output structure.
    - Before testing components that use FeatureService.

Related application files:
    src/telecom_churn_app/services/feature_service.py
    src/telecom_churn_app/repositories/feature_repository.py
    src/telecom_churn_app/ml/dataset.py
"""

from unittest.mock import MagicMock

import pandas as pd
import pytest

from telecom_churn_app.ml.dataset import FEATURE_COLUMNS
from telecom_churn_app.services.feature_service import FeatureService


@pytest.fixture
def feature_repository() -> MagicMock:
    """Provide a mocked FeatureRepository."""
    return MagicMock()


@pytest.fixture
def feature_service(
    feature_repository: MagicMock,
) -> FeatureService:
    """Create FeatureService with a mocked repository."""
    return FeatureService(feature_repository=feature_repository)


@pytest.fixture
def valid_features() -> dict[str, int | float]:
    """Provide a complete set of valid customer features."""
    features = {column: 1 for column in FEATURE_COLUMNS}
    features["activity_days"] = 5

    return features


def test_get_customer_features(
    feature_service: FeatureService,
    feature_repository: MagicMock,
    valid_features: dict[str, int | float],
) -> None:
    """Verify customer features are retrieved and returned correctly."""

    feature_repository.get_customer_features.return_value = valid_features

    result = feature_service.get_customer_features(73)

    feature_repository.get_customer_features.assert_called_once_with(73)

    assert result["customer_id"] == 73

    for column in FEATURE_COLUMNS:
        assert result[column] == valid_features[column]

    assert list(result.keys()) == ["customer_id", *FEATURE_COLUMNS]


def test_get_customer_features_rejects_invalid_id(
    feature_service: FeatureService,
    feature_repository: MagicMock,
) -> None:
    """Verify non-positive customer IDs are rejected."""

    with pytest.raises(
        ValueError,
        match="Customer ID must be greater than zero",
    ):
        feature_service.get_customer_features(0)

    feature_repository.get_customer_features.assert_not_called()


def test_get_customer_features_rejects_unknown_customer(
    feature_service: FeatureService,
    feature_repository: MagicMock,
) -> None:
    """Verify missing customer features raise ValueError."""

    feature_repository.get_customer_features.return_value = None

    with pytest.raises(
        ValueError,
        match="No historical ML dataset found for customer 73",
    ):
        feature_service.get_customer_features(73)


def test_get_customer_features_rejects_missing_features(
    feature_service: FeatureService,
    feature_repository: MagicMock,
    valid_features: dict[str, int | float],
) -> None:
    """Verify incomplete customer features raise ValueError."""

    incomplete_features = valid_features.copy()
    missing_column = FEATURE_COLUMNS[0]
    incomplete_features.pop(missing_column)

    feature_repository.get_customer_features.return_value = incomplete_features

    with pytest.raises(
        ValueError,
        match="Customer features are missing required columns",
    ):
        feature_service.get_customer_features(73)


def test_get_customer_features_rejects_no_activity(
    feature_service: FeatureService,
    feature_repository: MagicMock,
    valid_features: dict[str, int | float],
) -> None:
    """Verify customers without recorded activity are rejected."""

    inactive_features = valid_features.copy()
    inactive_features["activity_days"] = 0

    feature_repository.get_customer_features.return_value = inactive_features

    with pytest.raises(
        ValueError,
        match="Customer 73 has no recorded activity",
    ):
        feature_service.get_customer_features(73)


def test_get_customers_features(
    feature_service: FeatureService,
    feature_repository: MagicMock,
    valid_features: dict[str, int | float],
) -> None:
    """Verify batch customer features are returned as a DataFrame."""

    feature_repository.get_customer_features.side_effect = [
        valid_features,
        valid_features,
        valid_features,
    ]

    customer_ids = [73, 74, 75]

    result = feature_service.get_customers_features(customer_ids)

    assert isinstance(result, pd.DataFrame)
    assert result.shape == (3, len(FEATURE_COLUMNS) + 1)

    assert result["customer_id"].tolist() == customer_ids
    assert result.columns.tolist() == ["customer_id", *FEATURE_COLUMNS]

    assert feature_repository.get_customer_features.call_count == 3


def test_get_customers_features_rejects_empty_list(
    feature_service: FeatureService,
    feature_repository: MagicMock,
) -> None:
    """Verify an empty customer ID list is rejected."""

    with pytest.raises(
        ValueError,
        match="Customer IDs cannot be empty",
    ):
        feature_service.get_customers_features([])

    feature_repository.get_customer_features.assert_not_called()


def test_get_customers_features_rejects_duplicates(
    feature_service: FeatureService,
    feature_repository: MagicMock,
) -> None:
    """Verify duplicate customer IDs are rejected."""

    with pytest.raises(
        ValueError,
        match="Duplicate customer IDs are not allowed",
    ):
        feature_service.get_customers_features([73, 73, 74])

    feature_repository.get_customer_features.assert_not_called()
