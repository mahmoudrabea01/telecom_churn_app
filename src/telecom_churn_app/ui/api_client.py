"""HTTP client for communicating with the Telecom Churn API."""

import os
from typing import Any

import requests

API_BASE_URL = os.getenv("API_BASE_URL", "http://api:8000")


class APIClient:
    """Client for the Telecom Customer Churn FastAPI backend."""

    def __init__(self, base_url: str = API_BASE_URL) -> None:
        self.base_url = base_url.rstrip("/")
        self.session = requests.Session()
        self.session.headers.update({"Content-Type": "application/json"})

    def _request(
        self,
        method: str,
        endpoint: str,
        **kwargs: Any,
    ) -> Any:
        """Send an HTTP request and handle API errors."""

        url = f"{self.base_url}{endpoint}"
        response: requests.Response | None = None

        try:
            response = self.session.request(
                method=method,
                url=url,
                timeout=30,
                **kwargs,
            )
            response.raise_for_status()
            return response.json()

        except requests.exceptions.ConnectionError as exc:
            raise RuntimeError(
                f"Cannot connect to the API at {self.base_url}. "
                "Make sure the FastAPI service is running."
            ) from exc

        except requests.exceptions.Timeout as exc:
            raise RuntimeError("The API request timed out.") from exc

        except requests.exceptions.HTTPError as exc:
            if response is not None:
                try:
                    error_detail = response.json().get(
                        "detail",
                        response.text,
                    )
                except ValueError:
                    error_detail = response.text
            else:
                error_detail = str(exc)

            status_code = response.status_code if response else "unknown"

            raise RuntimeError(f"API error ({status_code}): {error_detail}") from exc

    def health_check(self) -> dict[str, Any]:
        """Check whether the API is healthy."""

        return self._request("GET", "/health")

    def predict_customer(
        self,
        customer: dict[str, Any],
    ) -> dict[str, Any]:
        """Generate a churn prediction for one customer."""

        return self._request(
            "POST",
            "/predictions/score",
            json=customer,
        )

    def predict_batch(
        self,
        customers: list[dict[str, Any]],
    ) -> dict[str, Any]:
        """Generate churn predictions for multiple customers."""

        return self._request(
            "POST",
            "/predictions/score/batch",
            json={"customers": customers},
        )

    def get_customer_prediction(
        self,
        customer_id: int,
    ) -> dict[str, Any]:
        """Retrieve the latest prediction for one customer."""

        return self._request(
            "GET",
            f"/predictions/{customer_id}",
        )

    def get_predictions(
        self,
        limit: int = 100,
    ) -> dict[str, Any]:
        """Retrieve the latest saved predictions."""

        return self._request(
            "GET",
            "/predictions",
            params={"limit": limit},
        )

    def close(self) -> None:
        """Close the underlying HTTP session."""

        self.session.close()
