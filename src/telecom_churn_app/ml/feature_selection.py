"""Feature selection for customer churn prediction."""

from collections.abc import Sequence
from typing import Any

from sklearn.feature_selection import SelectFromModel
from sklearn.linear_model import LogisticRegression


def create_feature_selector(
    random_state: int = 42,
    regularization_strength: float = 0.1,
    threshold: float = 1e-5,
) -> SelectFromModel:
    """Create an L1-based feature selection model."""

    if regularization_strength <= 0:
        raise ValueError("Regularization strength must be greater than zero.")

    if threshold < 0:
        raise ValueError("Feature selection threshold cannot be negative.")

    estimator = LogisticRegression(
        penalty="l1",
        solver="liblinear",
        C=regularization_strength,
        class_weight="balanced",
        max_iter=2000,
        random_state=random_state,
    )

    selector = SelectFromModel(
        estimator=estimator,
        threshold=threshold,
    )

    return selector


def fit_feature_selector(
    selector: SelectFromModel,
    X_train: Any,
    y_train: Any,
) -> SelectFromModel:
    """Fit the feature selector using training data only."""

    selector.fit(X_train, y_train)

    return selector


def get_selected_feature_names(
    selector: SelectFromModel,
    feature_names: Sequence[str],
) -> list[str]:
    """Return the names of features selected by the fitted selector."""

    if not hasattr(selector, "estimator_"):
        raise ValueError(
            "Feature selector must be fitted before retrieving feature names."
        )

    support_mask = selector.get_support()

    if len(feature_names) != len(support_mask):
        raise ValueError(
            "Feature names count does not match the transformed " "feature count."
        )

    selected_features = [
        name
        for name, is_selected in zip(
            feature_names,
            support_mask,
            strict=True,
        )
        if is_selected
    ]

    if not selected_features:
        raise ValueError(
            "Feature selection removed all features. "
            "Consider adjusting the regularization strength or threshold."
        )

    return selected_features
