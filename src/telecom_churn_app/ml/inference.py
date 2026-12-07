"""Load the trained model and generate customer churn predictions."""

from pathlib import Path
from typing import Any

import joblib
import numpy as np
import pandas as pd

from telecom_churn_app.ml.dataset import FEATURE_COLUMNS, ID_COLUMN
from telecom_churn_app.ml.train import MODEL_PATH

CHURN_THRESHOLD = 0.50

MEDIUM_RISK_THRESHOLD = 0.40
HIGH_RISK_THRESHOLD = 0.70

REQUIRED_ARTIFACT_KEYS = {
    "model_version",
    "preprocessor",
    "selector",
    "model",
    "selected_features",
}


def validate_thresholds() -> None:
    """Validate prediction and risk thresholds."""

    if not 0 <= CHURN_THRESHOLD <= 1:
        raise ValueError("CHURN_THRESHOLD must be between 0 and 1.")

    if not 0 <= MEDIUM_RISK_THRESHOLD <= HIGH_RISK_THRESHOLD <= 1:
        raise ValueError(
            "Risk thresholds must satisfy: "
            "0 <= MEDIUM_RISK_THRESHOLD <= HIGH_RISK_THRESHOLD <= 1."
        )


def load_model_artifact(
    model_path: Path = MODEL_PATH,
) -> dict[str, Any]:
    """Load the saved preprocessing, selector, and model artifact."""

    if not model_path.exists():
        raise FileNotFoundError(
            f"Model artifact not found: {model_path}. Train the model first."
        )

    artifact = joblib.load(model_path)

    if not isinstance(artifact, dict):
        raise ValueError("Invalid model artifact format.")

    missing_keys = REQUIRED_ARTIFACT_KEYS - artifact.keys()

    if missing_keys:
        raise ValueError(f"Model artifact is missing keys: {sorted(missing_keys)}")

    # Validate feature metadata when available.
    artifact_features = artifact.get("feature_columns")

    if artifact_features is not None:
        if list(artifact_features) != FEATURE_COLUMNS:
            raise ValueError(
                "Model artifact features do not match the current "
                "FEATURE_COLUMNS definition."
            )

    # Validate required model interfaces.
    if not callable(getattr(artifact["preprocessor"], "transform", None)):
        raise ValueError("Invalid preprocessor in model artifact.")

    if not callable(getattr(artifact["selector"], "transform", None)):
        raise ValueError("Invalid feature selector in model artifact.")

    if not callable(getattr(artifact["model"], "predict_proba", None)):
        raise ValueError("The loaded model does not support predict_proba().")

    return artifact


def validate_input(customers: pd.DataFrame) -> None:
    """Validate incoming customer records."""

    if customers.empty:
        raise ValueError("Cannot generate predictions for an empty dataset.")

    required_columns = [ID_COLUMN, *FEATURE_COLUMNS]

    missing_columns = [
        column for column in required_columns if column not in customers.columns
    ]

    if missing_columns:
        raise ValueError(
            f"Incoming data is missing required columns: {missing_columns}"
        )

    if customers[ID_COLUMN].isna().any():
        raise ValueError("Customer IDs cannot contain missing values.")

    if customers[ID_COLUMN].duplicated().any():
        raise ValueError("Incoming data contains duplicate customer IDs.")

    # Validate binary autopay values.
    autopay = customers["autopay"].dropna()

    if not autopay.isin([0, 1]).all():
        raise ValueError("The autopay feature must contain only 0 or 1.")


def get_risk_level(probability: float) -> str:
    """Convert churn probability into a business risk category."""

    if not 0 <= probability <= 1:
        raise ValueError("Churn probability must be between 0 and 1.")

    if probability >= HIGH_RISK_THRESHOLD:
        return "High"

    if probability >= MEDIUM_RISK_THRESHOLD:
        return "Medium"

    return "Low"


def predict_churn(
    customers: pd.DataFrame,
    artifact: dict[str, Any] | None = None,
) -> pd.DataFrame:
    """Generate churn predictions for incoming customers."""

    validate_thresholds()
    validate_input(customers)

    if artifact is None:
        artifact = load_model_artifact()

    # Extract features in the exact order expected during training.
    X = customers.loc[:, FEATURE_COLUMNS].copy()

    # Apply the transformations learned during training.
    X_processed = artifact["preprocessor"].transform(X)

    X_selected = artifact["selector"].transform(X_processed)

    model = artifact["model"]

    # Generate churn probabilities.
    classes = list(model.classes_)

    if 1 not in classes:
        raise ValueError("The loaded model does not contain the churn class (1).")

    churn_class_index = classes.index(1)

    probabilities = model.predict_proba(X_selected)[:, churn_class_index]

    if not np.isfinite(probabilities).all():
        raise ValueError("The model generated invalid churn probabilities.")

    if ((probabilities < 0) | (probabilities > 1)).any():
        raise ValueError("The model generated probabilities outside the range [0, 1].")

    # Generate binary predictions.
    predictions = (probabilities >= CHURN_THRESHOLD).astype("int8")

    # Assign business risk levels.
    risk_levels = [get_risk_level(float(probability)) for probability in probabilities]

    # Build prediction output.
    results = pd.DataFrame(
        {
            ID_COLUMN: customers[ID_COLUMN].to_numpy(),
            "churn_probability": probabilities,
            "predicted_churn": predictions,
            "risk_level": risk_levels,
            "model_version": artifact["model_version"],
        }
    )

    return results
