import random
import uuid
from collections.abc import Mapping, Sequence
from datetime import UTC, date, datetime
from typing import Any

VARIATION_RATIO = 0.20
VARIATION_RANGE = 0.10
REFERENCE_DAYS = 3


def _parse_activity_date(value: Any) -> date:
    """Convert an activity date into a Python date."""

    if isinstance(value, datetime):
        return value.date()

    if isinstance(value, date):
        return value

    return datetime.fromisoformat(str(value)).date()


def select_reference_records(
    activity_records: Sequence[Mapping[str, Any]],
    customer_ids: Sequence[int],
) -> list[dict[str, Any]]:
    """
    Select one historical activity record per customer.

    Prefer records from the latest three distinct activity dates.
    If a customer has no record in that window, use their latest record.
    """

    if not activity_records:
        raise ValueError("activity_records cannot be empty")

    if not customer_ids:
        raise ValueError("customer_ids cannot be empty")

    latest_dates = sorted(
        {_parse_activity_date(record["activity_date"]) for record in activity_records},
        reverse=True,
    )[:REFERENCE_DAYS]

    reference_dates = set(latest_dates)

    selected_records = []

    for customer_id in customer_ids:
        customer_records = [
            record
            for record in activity_records
            if int(record["customer_id"]) == int(customer_id)
        ]

        if not customer_records:
            continue

        recent_records = [
            record
            for record in customer_records
            if _parse_activity_date(record["activity_date"]) in reference_dates
        ]

        candidates = recent_records or customer_records

        selected_records.append(dict(random.choice(candidates)))

    return selected_records


def _apply_variation(value: float) -> float:
    """Apply a random numerical variation within ±10%."""

    variation_factor = random.uniform(
        1 - VARIATION_RANGE,
        1 + VARIATION_RANGE,
    )

    return max(0, round(float(value) * variation_factor, 2))


def generate_activity_events(
    activity_records: Sequence[Mapping[str, Any]],
    customer_ids: Sequence[int],
) -> list[dict[str, Any]]:
    """
    Generate Kafka events from historical customer activity.

    Twenty percent of selected historical records receive
    numerical variation. Binary behavior remains unchanged.
    """

    reference_records = select_reference_records(
        activity_records=activity_records,
        customer_ids=customer_ids,
    )

    modified_count = round(len(reference_records) * VARIATION_RATIO)

    modified_indices = set(
        random.sample(
            range(len(reference_records)),
            k=modified_count,
        )
    )

    generated_events = []

    for index, record in enumerate(reference_records):
        usage_minutes = float(record["usage_minutes"])
        data_gb = float(record["data_gb"])

        # Modify only the selected 20% of historical records.
        if index in modified_indices:
            usage_minutes = _apply_variation(usage_minutes)
            data_gb = _apply_variation(data_gb)

        customer_id = int(record["customer_id"])
        created_at = datetime.now(UTC).isoformat()

        # Every activity record generates a usage event.
        generated_events.append(
            {
                "event_id": str(uuid.uuid4()),
                "customer_id": customer_id,
                "event_type": "usage",
                "usage_minutes": usage_minutes,
                "data_gb": data_gb,
                "created_at": created_at,
            }
        )

        # A support event is generated only when support_call = 1.
        if int(record["support_call"]) == 1:
            generated_events.append(
                {
                    "event_id": str(uuid.uuid4()),
                    "customer_id": customer_id,
                    "event_type": "support",
                    "usage_minutes": None,
                    "data_gb": None,
                    "created_at": created_at,
                }
            )

        # A late-payment event is generated only when late_payment = 1.
        if int(record["late_payment"]) == 1:
            generated_events.append(
                {
                    "event_id": str(uuid.uuid4()),
                    "customer_id": customer_id,
                    "event_type": "late_payment",
                    "usage_minutes": None,
                    "data_gb": None,
                    "created_at": created_at,
                }
            )

    return generated_events


def generate_customer_profile(
    reference_profiles: Sequence[Mapping[str, Any]],
) -> dict[str, Any]:
    """
    Generate a new customer profile using an existing
    customer profile as a behavioral reference.

    A new customer starts with zero tenure and is
    initially considered active.
    """

    if not reference_profiles:
        raise ValueError("reference_profiles cannot be empty")

    reference = random.choice(reference_profiles)

    new_customer = {
        "age": int(reference["age"]),
        "region": reference["region"],
        "plan_type": reference["plan_type"],
        "contract_type": reference["contract_type"],
        "tenure_months": 0,
        "monthly_fee": float(reference["monthly_fee"]),
        "autopay": int(reference["autopay"]),
        "churned": 0,
    }

    return new_customer
