"""Health-check endpoint."""

from fastapi import APIRouter

router = APIRouter(tags=["Health"])


@router.get("/health")
def health_check() -> dict[str, str]:
    """Check whether the API is running."""

    return {
        "status": "healthy",
        "service": "telecom-churn-api",
    }
