"""Train and save the customer churn prediction model."""

from dataclasses import dataclass
from pathlib import Path
from typing import Any

import joblib

from sklearn.linear_model import LogisticRegression
from sklearn.model_selection import train_test_split

from telecom_churn_app.ml.dataset import (
    FEATURE_COLUMNS,
    PreparedDataset,
    get_training_dataset,
)
from telecom_churn_app.ml.feature_selection import (
    create_feature_selector,
    fit_feature_selector,
    get_selected_feature_names,
)
from telecom_churn_app.ml.preprocessing import create_preprocessor

RANDOM_STATE = 42
TEST_SIZE = 0.20
MODEL_VERSION = "1.0.0"

PROJECT_ROOT = Path(__file__).resolve().parents[3]

MODEL_PATH = PROJECT_ROOT / "artifacts" / "models" / "churn_model.joblib"


@dataclass
class TrainingResult:
    """Store the trained model and testing data for evaluation."""

    preprocessor: Any
    selector: Any
    model: LogisticRegression
    X_test: Any
    y_test: Any
    customer_ids_test: Any
    selected_features: list[str]


def split_dataset(
    X,
    y,
    customer_ids,
):
    """Split the dataset into stratified training and testing sets."""

    if len(X) != len(y) or len(X) != len(customer_ids):
        raise ValueError("Features, target, and customer IDs must have equal lengths.")

    if len(X) < 2:
        raise ValueError("At least two records are required for training.")

    class_counts = y.value_counts()

    if len(class_counts) != 2:
        raise ValueError("Training requires exactly two target classes: 0 and 1.")

    if class_counts.min() < 2:
        raise ValueError(
            "Each target class must contain at least two records "
            "for stratified splitting."
        )

    return train_test_split(
        X,
        y,
        customer_ids,
        test_size=TEST_SIZE,
        random_state=RANDOM_STATE,
        stratify=y,
    )


def train_model() -> TrainingResult:
    """Train the customer churn classification model."""

    dataset: PreparedDataset = get_training_dataset()

    (
        X_train,
        X_test,
        y_train,
        y_test,
        customer_ids_train,
        customer_ids_test,
    ) = split_dataset(
        dataset.X,
        dataset.y,
        dataset.customer_ids,
    )

    del customer_ids_train

    # Preprocessing
    preprocessor = create_preprocessor()

    X_train_processed = preprocessor.fit_transform(X_train)
    X_test_processed = preprocessor.transform(X_test)

    # Feature selection
    feature_names = [str(name) for name in preprocessor.get_feature_names_out()]

    selector = create_feature_selector(
        random_state=RANDOM_STATE,
    )

    selector = fit_feature_selector(
        selector,
        X_train_processed,
        y_train,
    )

    X_train_selected = selector.transform(X_train_processed)
    X_test_selected = selector.transform(X_test_processed)

    selected_features = get_selected_feature_names(
        selector,
        feature_names,
    )

    # Model training
    model = LogisticRegression(
        class_weight="balanced",
        max_iter=2000,
        random_state=RANDOM_STATE,
    )

    model.fit(X_train_selected, y_train)

    return TrainingResult(
        preprocessor=preprocessor,
        selector=selector,
        model=model,
        X_test=X_test_selected,
        y_test=y_test,
        customer_ids_test=customer_ids_test,
        selected_features=selected_features,
    )


def save_model_artifact(result: TrainingResult) -> Path:
    """Save the fitted preprocessing, selection, and model components."""

    MODEL_PATH.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    artifact = {
        "model_version": MODEL_VERSION,
        "preprocessor": result.preprocessor,
        "selector": result.selector,
        "model": result.model,
        "selected_features": result.selected_features,
        "feature_columns": FEATURE_COLUMNS,
        "random_state": RANDOM_STATE,
    }

    joblib.dump(artifact, MODEL_PATH)

    return MODEL_PATH


def run_training() -> TrainingResult:
    """Execute model training and save the resulting artifact."""

    result = train_model()

    artifact_path = save_model_artifact(result)

    print("Model training completed successfully.")
    print(f"Model version: {MODEL_VERSION}")
    print(f"Training random state: {RANDOM_STATE}")
    print(f"Selected features: {len(result.selected_features)}")

    for feature in result.selected_features:
        print(f"  - {feature}")

    print(f"Artifact saved to: {artifact_path}")

    return result


if __name__ == "__main__":
    run_training()
