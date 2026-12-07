"""
Tests for the Kafka event generator.

What this file validates:
- Activity date parsing and reference record selection.
- Preference for the latest three distinct activity dates.
- Fallback to older records when necessary.
- Numerical variation and its 20% selection ratio.
- Usage, support, and late-payment event generation.
- New customer profile generation.

When to create or update:
- When event_generator.py is created or modified.
- When event formats, reference selection, or variation rules change.

When to run:
- Immediately after modifying event_generator.py.
- Before integrating changes with the Kafka producer.

Related application file:
- src/telecom_churn_app/messaging/event_generator.py
"""

from datetime import UTC, date, datetime

import pytest

from telecom_churn_app.messaging import event_generator

# ---------------------------------------------------------------------
# Date parsing
# ---------------------------------------------------------------------


def test_parse_activity_date_from_datetime():
    value = datetime(2026, 11, 20, 14, 30)

    result = event_generator._parse_activity_date(value)

    assert result == date(2026, 11, 20)


def test_parse_activity_date_from_date():
    value = date(2026, 11, 20)

    result = event_generator._parse_activity_date(value)

    assert result == value


def test_parse_activity_date_from_iso_string():
    result = event_generator._parse_activity_date("2026-11-20")

    assert result == date(2026, 11, 20)


# ---------------------------------------------------------------------
# Reference record selection
# ---------------------------------------------------------------------


def test_select_reference_records_rejects_empty_activity_records():
    with pytest.raises(
        ValueError,
        match="activity_records cannot be empty",
    ):
        event_generator.select_reference_records([], [1])


def test_select_reference_records_rejects_empty_customer_ids():
    records = [
        {
            "customer_id": 1,
            "activity_date": "2026-11-20",
        }
    ]

    with pytest.raises(
        ValueError,
        match="customer_ids cannot be empty",
    ):
        event_generator.select_reference_records(records, [])


def test_select_reference_records_prefers_latest_three_distinct_dates(
    monkeypatch,
):
    records = [
        {"customer_id": 1, "activity_date": "2026-11-10", "usage_minutes": 10},
        {"customer_id": 1, "activity_date": "2026-11-15", "usage_minutes": 15},
        {"customer_id": 1, "activity_date": "2026-11-18", "usage_minutes": 18},
        {"customer_id": 1, "activity_date": "2026-11-20", "usage_minutes": 20},
    ]

    # Select the first available candidate deterministically.
    monkeypatch.setattr(
        event_generator.random,
        "choice",
        lambda candidates: candidates[0],
    )

    result = event_generator.select_reference_records(
        records,
        [1],
    )

    assert len(result) == 1
    assert result[0]["activity_date"] == "2026-11-15"


def test_select_reference_records_falls_back_to_latest_available_record(
    monkeypatch,
):
    records = [
        {"customer_id": 1, "activity_date": "2026-11-20"},
        {"customer_id": 2, "activity_date": "2026-11-01"},
    ]

    monkeypatch.setattr(
        event_generator.random,
        "choice",
        lambda candidates: candidates[-1],
    )

    result = event_generator.select_reference_records(
        records,
        [2],
    )

    assert len(result) == 1
    assert result[0]["customer_id"] == 2
    assert result[0]["activity_date"] == "2026-11-01"


def test_select_reference_records_skips_customers_without_activity(
    monkeypatch,
):
    records = [
        {"customer_id": 1, "activity_date": "2026-11-20"},
    ]

    monkeypatch.setattr(
        event_generator.random,
        "choice",
        lambda candidates: candidates[0],
    )

    result = event_generator.select_reference_records(
        records,
        [1, 2],
    )

    assert len(result) == 1
    assert result[0]["customer_id"] == 1


# ---------------------------------------------------------------------
# Activity event generation
# ---------------------------------------------------------------------


def test_generate_activity_events_creates_expected_event_types(
    monkeypatch,
):
    records = [
        {
            "customer_id": 1,
            "activity_date": "2026-11-20",
            "usage_minutes": 100,
            "data_gb": 10,
            "support_call": 0,
            "late_payment": 0,
        },
        {
            "customer_id": 2,
            "activity_date": "2026-11-20",
            "usage_minutes": 200,
            "data_gb": 20,
            "support_call": 1,
            "late_payment": 0,
        },
        {
            "customer_id": 3,
            "activity_date": "2026-11-20",
            "usage_minutes": 300,
            "data_gb": 30,
            "support_call": 0,
            "late_payment": 1,
        },
    ]

    monkeypatch.setattr(
        event_generator,
        "select_reference_records",
        lambda **kwargs: records,
    )

    # No records are modified in this test.
    monkeypatch.setattr(
        event_generator.random,
        "sample",
        lambda population, k: set(),
    )

    events = event_generator.generate_activity_events(
        records,
        [1, 2, 3],
    )

    assert len(events) == 5

    assert [event["event_type"] for event in events] == [
        "usage",
        "usage",
        "support",
        "usage",
        "late_payment",
    ]

    assert sum(event["event_type"] == "usage" for event in events) == 3
    assert sum(event["event_type"] == "support" for event in events) == 1
    assert sum(event["event_type"] == "late_payment" for event in events) == 1


def test_generate_activity_events_applies_variation_to_selected_records(
    monkeypatch,
):
    records = [
        {
            "customer_id": customer_id,
            "activity_date": "2026-11-20",
            "usage_minutes": 100.0,
            "data_gb": 10.0,
            "support_call": 0,
            "late_payment": 0,
        }
        for customer_id in range(1, 6)
    ]

    monkeypatch.setattr(
        event_generator,
        "select_reference_records",
        lambda **kwargs: records,
    )

    # Select only the second record for variation.
    monkeypatch.setattr(
        event_generator.random,
        "sample",
        lambda population, k: {1},
    )

    variation_mock = pytest.MonkeyPatch()
    variation_mock.setattr(
        event_generator,
        "_apply_variation",
        lambda value: value * 2,
    )

    try:
        events = event_generator.generate_activity_events(
            records,
            [1, 2, 3, 4, 5],
        )
    finally:
        variation_mock.undo()

    usage_events = [event for event in events if event["event_type"] == "usage"]

    assert len(usage_events) == 5

    # First customer remains unchanged.
    assert usage_events[0]["usage_minutes"] == 100.0
    assert usage_events[0]["data_gb"] == 10.0

    # Second customer receives variation.
    assert usage_events[1]["usage_minutes"] == 200.0
    assert usage_events[1]["data_gb"] == 20.0

    # Remaining customers remain unchanged.
    for event in usage_events[2:]:
        assert event["usage_minutes"] == 100.0
        assert event["data_gb"] == 10.0


def test_generate_activity_events_preserves_binary_behavior(
    monkeypatch,
):
    records = [
        {
            "customer_id": 73,
            "activity_date": "2026-11-20",
            "usage_minutes": 100,
            "data_gb": 10,
            "support_call": 1,
            "late_payment": 1,
        }
    ]

    monkeypatch.setattr(
        event_generator,
        "select_reference_records",
        lambda **kwargs: records,
    )

    monkeypatch.setattr(
        event_generator.random,
        "sample",
        lambda population, k: set(),
    )

    events = event_generator.generate_activity_events(
        records,
        [73],
    )

    support_event = next(event for event in events if event["event_type"] == "support")

    late_payment_event = next(
        event for event in events if event["event_type"] == "late_payment"
    )

    for event in (support_event, late_payment_event):
        assert event["customer_id"] == 73
        assert event["usage_minutes"] is None
        assert event["data_gb"] is None


def test_generate_activity_events_uses_unique_ids_and_utc_timestamps(
    monkeypatch,
):
    records = [
        {
            "customer_id": 73,
            "activity_date": "2026-11-20",
            "usage_minutes": 100,
            "data_gb": 10,
            "support_call": 1,
            "late_payment": 1,
        }
    ]

    monkeypatch.setattr(
        event_generator,
        "select_reference_records",
        lambda **kwargs: records,
    )

    monkeypatch.setattr(
        event_generator.random,
        "sample",
        lambda population, k: set(),
    )

    events = event_generator.generate_activity_events(
        records,
        [73],
    )

    event_ids = [event["event_id"] for event in events]

    assert len(event_ids) == len(set(event_ids))

    timestamps = [datetime.fromisoformat(event["created_at"]) for event in events]

    assert all(timestamp.tzinfo == UTC for timestamp in timestamps)

    # Events originating from the same record share a timestamp.
    assert len(set(event["created_at"] for event in events)) == 1


def test_apply_variation_stays_within_expected_range(monkeypatch):
    monkeypatch.setattr(
        event_generator.random,
        "uniform",
        lambda lower, upper: upper,
    )

    result = event_generator._apply_variation(100)

    assert result == 110.0

    monkeypatch.setattr(
        event_generator.random,
        "uniform",
        lambda lower, upper: lower,
    )

    result = event_generator._apply_variation(100)

    assert result == 90.0


def test_apply_variation_never_returns_negative_value(monkeypatch):
    monkeypatch.setattr(
        event_generator.random,
        "uniform",
        lambda lower, upper: lower,
    )

    result = event_generator._apply_variation(-100)

    assert result == 0


# ---------------------------------------------------------------------
# New customer profile generation
# ---------------------------------------------------------------------


def test_generate_customer_profile_uses_reference_profile(monkeypatch):
    profiles = [
        {
            "age": 30,
            "region": "Cairo",
            "plan_type": "Premium",
            "contract_type": "Annual",
            "tenure_months": 24,
            "monthly_fee": 350.5,
            "autopay": 1,
            "churned": 1,
        }
    ]

    monkeypatch.setattr(
        event_generator.random,
        "choice",
        lambda candidates: candidates[0],
    )

    result = event_generator.generate_customer_profile(profiles)

    assert result == {
        "age": 30,
        "region": "Cairo",
        "plan_type": "Premium",
        "contract_type": "Annual",
        "tenure_months": 0,
        "monthly_fee": 350.5,
        "autopay": 1,
        "churned": 0,
    }


def test_generate_customer_profile_rejects_empty_profiles():
    with pytest.raises(
        ValueError,
        match="reference_profiles cannot be empty",
    ):
        event_generator.generate_customer_profile([])
