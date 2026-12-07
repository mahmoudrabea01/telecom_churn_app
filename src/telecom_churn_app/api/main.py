"""FastAPI application entry point."""

from fastapi import FastAPI

from telecom_churn_app.api.routes.health import router as health_router
from telecom_churn_app.api.routes.predictions import (
    router as predictions_router,
)

app = FastAPI(
    title="Telecom Customer Churn API",
    description="API for customer churn prediction and monitoring.",
    version="1.0.0",
)

app.include_router(health_router)
app.include_router(predictions_router)
