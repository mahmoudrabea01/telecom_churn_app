"""Evaluate the customer churn classification model."""

from dataclasses import dataclass
from typing import Any, cast

from sklearn.metrics import (
    accuracy_score,
    average_precision_score,
    balanced_accuracy_score,
    classification_report,
    confusion_matrix,
    f1_score,
    precision_score,
    recall_score,
    roc_auc_score,
)

from telecom_churn_app.ml.train import TrainingResult


@dataclass
class EvaluationResult:
    """Store model evaluation metrics and detailed results."""

    metrics: dict[str, float]
    confusion_matrix: list[list[int]]
    classification_report: dict[str, Any]


def evaluate_model(result: TrainingResult) -> EvaluationResult:
    """Evaluate the trained model using its held-out test dataset."""

    y_true = result.y_test

    # Generate predictions.
    y_pred = result.model.predict(result.X_test)

    # Generate churn probabilities.
    classes = list(result.model.classes_)

    if 1 not in classes:
        raise ValueError("The trained model does not contain the churn class (1).")

    churn_class_index = classes.index(1)

    y_probability = result.model.predict_proba(result.X_test)[:, churn_class_index]

    # Calculate classification metrics.
    metrics = {
        "accuracy": float(accuracy_score(y_true, y_pred)),
        "balanced_accuracy": float(balanced_accuracy_score(y_true, y_pred)),
        "precision": float(precision_score(y_true, y_pred, zero_division=0)),
        "recall": float(recall_score(y_true, y_pred, zero_division=0)),
        "f1_score": float(f1_score(y_true, y_pred, zero_division=0)),
    }

    # Calculate probability-based metrics.
    if len(set(y_true)) == 2:
        metrics["roc_auc"] = float(roc_auc_score(y_true, y_probability))
        metrics["pr_auc"] = float(average_precision_score(y_true, y_probability))
    else:
        metrics["roc_auc"] = float("nan")
        metrics["pr_auc"] = float("nan")

    # Generate confusion matrix.
    matrix = confusion_matrix(
        y_true,
        y_pred,
        labels=[0, 1],
    )

    # Generate classification report.
    report = classification_report(
        y_true,
        y_pred,
        labels=[0, 1],
        target_names=["Not Churned", "Churned"],
        output_dict=True,
        zero_division=0,
    )

    report = cast(dict[str, Any], report)

    matrix_rows = [[int(value) for value in row] for row in matrix]

    return EvaluationResult(
        metrics=metrics,
        confusion_matrix=matrix_rows,
        classification_report=report,
    )


def print_evaluation_report(result: EvaluationResult) -> None:
    """Display the model evaluation results."""

    print("\n========== MODEL EVALUATION ==========")

    print("\nEvaluation Metrics:")

    for metric, value in result.metrics.items():
        print(f"{metric.replace('_', ' ').title()}: {value:.4f}")

    print("\nConfusion Matrix:")
    print("Rows = Actual | Columns = Predicted")
    print("Labels: 0 = Not Churned, 1 = Churned")

    for row in result.confusion_matrix:
        print(row)

    print("\nClassification Report:")

    for label, values in result.classification_report.items():
        if isinstance(values, dict):
            print(f"\n{label}:")

            for metric, value in values.items():
                print(f"  {metric}: {value:.4f}")
        else:
            print(f"\n{label}: {values:.4f}")

    print("\n======================================")
