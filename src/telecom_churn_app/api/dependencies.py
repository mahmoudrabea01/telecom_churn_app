"""Shared dependencies for FastAPI endpoints."""

from functools import lru_cache

from telecom_churn_app.repositories.prediction_repository import (
    PredictionRepository,
)
from telecom_churn_app.services.scoring_service import ScoringService


@lru_cache(maxsize=1)
def get_prediction_repository() -> PredictionRepository:
    """Return a reusable prediction repository."""

    return PredictionRepository()


@lru_cache(maxsize=1)
def get_scoring_service() -> ScoringService:
    """Return a reusable scoring service."""

    return ScoringService(
        prediction_repository=get_prediction_repository(),
    )
