"""Pydantic schemas for customer churn prediction endpoints."""

from datetime import datetime
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field


class CustomerFeatures(BaseModel):
    """Customer features required by the churn prediction model."""

    model_config = ConfigDict(extra="forbid")

    customer_id: int = Field(gt=0)
    age: int = Field(ge=0)
    region: str
    plan_type: str
    contract_type: str
    tenure_months: int = Field(ge=0)
    monthly_fee: float = Field(ge=0)
    autopay: Literal[0, 1]

    total_usage_minutes: float = Field(ge=0)
    total_data_gb: float = Field(ge=0)
    total_support_calls: int = Field(ge=0)
    total_late_payments: int = Field(ge=0)

    avg_usage_minutes: float = Field(ge=0)
    avg_data_gb: float = Field(ge=0)
    activity_days: int = Field(gt=0)


class PredictionResponse(BaseModel):
    """Response containing one customer's churn prediction."""

    customer_id: int
    churn_probability: float = Field(ge=0, le=1)
    risk_level: Literal["Low", "Medium", "High"]
    model_version: str


class BatchPredictionRequest(BaseModel):
    """Request containing multiple customers to score."""

    customers: list[CustomerFeatures] = Field(
        min_length=1,
        max_length=1000,
    )


class BatchPredictionResponse(BaseModel):
    """Response containing multiple churn predictions."""

    total_predictions: int
    predictions: list[PredictionResponse]


class PredictionRecord(PredictionResponse):
    """Stored prediction including its last update timestamp."""

    updated_at: datetime
