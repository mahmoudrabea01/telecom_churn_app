"""Customer churn prediction endpoints."""

import pandas as pd


from fastapi import APIRouter, Depends, HTTPException, Query

from telecom_churn_app.api.dependencies import (
    get_prediction_repository,
    get_scoring_service,
)
from telecom_churn_app.api.schemas.prediction import (
    BatchPredictionRequest,
    BatchPredictionResponse,
    PredictionRecord,
    PredictionResponse,
    CustomerFeatures,
)
from telecom_churn_app.repositories.prediction_repository import (
    PredictionRepository,
)
from telecom_churn_app.services.scoring_service import ScoringService

router = APIRouter(
    prefix="/predictions",
    tags=["Predictions"],
)


@router.post("/score", response_model=PredictionResponse)
def score_customer(
    customer: CustomerFeatures,
    scoring_service: ScoringService = Depends(get_scoring_service),
) -> PredictionResponse:
    """Generate and persist a prediction for one customer."""

    result = scoring_service.score_customer(
        customer=customer.model_dump(),
    )

    return PredictionResponse(**result)


@router.post("/score/batch", response_model=BatchPredictionResponse)
def score_customers(
    request: BatchPredictionRequest,
    scoring_service: ScoringService = Depends(get_scoring_service),
) -> BatchPredictionResponse:
    """Generate and persist predictions for multiple customers."""

    customers = pd.DataFrame([customer.model_dump() for customer in request.customers])

    results = scoring_service.score_customers(customers)

    records = results.to_dict(orient="records")

    predictions = [
        PredictionResponse.model_validate(
            {str(key): value for key, value in record.items()}
        )
        for record in records
    ]

    return BatchPredictionResponse(
        total_predictions=len(predictions),
        predictions=predictions,
    )


@router.get("/{customer_id}", response_model=PredictionRecord)
def get_customer_prediction(
    customer_id: int,
    repository: PredictionRepository = Depends(get_prediction_repository),
) -> PredictionRecord:
    """Retrieve the latest prediction for one customer."""

    result = repository.get_prediction(customer_id)

    if result is None:
        raise HTTPException(
            status_code=404,
            detail=f"No prediction found for customer {customer_id}.",
        )

    return PredictionRecord(**result)


@router.get("", response_model=list[PredictionRecord])
def get_predictions(
    limit: int = Query(default=100, ge=1, le=1000),
    repository: PredictionRepository = Depends(get_prediction_repository),
) -> list[PredictionRecord]:
    """Retrieve the latest stored customer predictions."""

    results = repository.get_predictions(limit=limit)

    return [PredictionRecord(**result) for result in results]
