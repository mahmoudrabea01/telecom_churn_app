"""
Tests for the Kafka producer.

What this file validates:
- Kafka producer configuration and connection retries.
- Event publishing, failures, and producer flushing.
- Customer-created event structure.
- Customer and activity data loading.
- Filtering customers without historical activity.
- Periodic new-customer creation and publication.
- Resource cleanup after normal shutdown or application errors.

When to create or update:
- When messaging/producer.py is created or modified.
- When Kafka configuration, publishing, or producer orchestration changes.

When to run:
- Immediately after modifying messaging/producer.py.
- Before integrating producer changes with the streaming pipeline.

Related application files:
- src/telecom_churn_app/messaging/producer.py
- src/telecom_churn_app/messaging/customer_repository.py
- src/telecom_churn_app/messaging/event_generator.py
"""

import uuid
from datetime import UTC, datetime
from unittest.mock import MagicMock, call

import pytest
from kafka.errors import KafkaError

from telecom_churn_app.messaging import producer

# ---------------------------------------------------------------------
# Kafka producer creation
# ---------------------------------------------------------------------


def test_create_kafka_producer_uses_expected_configuration(monkeypatch):
    kafka_instance = MagicMock()
    kafka_mock = MagicMock(return_value=kafka_instance)

    monkeypatch.setattr(producer, "KafkaProducer", kafka_mock)

    result = producer.create_kafka_producer()

    assert result is kafka_instance

    kwargs = kafka_mock.call_args.kwargs

    assert kwargs["bootstrap_servers"] == producer.KAFKA_BOOTSTRAP_SERVERS
    assert kwargs["acks"] == "all"
    assert kwargs["retries"] == 5
    assert kwargs["request_timeout_ms"] == 30000
    assert kwargs["max_block_ms"] == 30000

    assert kwargs["key_serializer"](73) == b"73"
    assert kwargs["value_serializer"]({"customer_id": 73}) == (b'{"customer_id": 73}')


def test_create_kafka_producer_retries_after_connection_failure(monkeypatch):
    kafka_instance = MagicMock()

    kafka_mock = MagicMock(
        side_effect=[
            OSError("Kafka unavailable"),
            kafka_instance,
        ]
    )

    sleep_mock = MagicMock()

    monkeypatch.setattr(producer, "KafkaProducer", kafka_mock)
    monkeypatch.setattr(producer.time, "sleep", sleep_mock)

    result = producer.create_kafka_producer()

    assert result is kafka_instance
    assert kafka_mock.call_count == 2

    sleep_mock.assert_called_once_with(producer.KAFKA_RETRY_INTERVAL)


def test_create_kafka_producer_retries_after_kafka_error(monkeypatch):
    kafka_instance = MagicMock()

    kafka_mock = MagicMock(
        side_effect=[
            KafkaError("Kafka unavailable"),
            kafka_instance,
        ]
    )

    sleep_mock = MagicMock()

    monkeypatch.setattr(producer, "KafkaProducer", kafka_mock)
    monkeypatch.setattr(producer.time, "sleep", sleep_mock)

    result = producer.create_kafka_producer()

    assert result is kafka_instance
    assert kafka_mock.call_count == 2

    sleep_mock.assert_called_once_with(producer.KAFKA_RETRY_INTERVAL)


# ---------------------------------------------------------------------
# Event publishing
# ---------------------------------------------------------------------


def test_publish_events_publishes_all_events_and_flushes():
    producer_mock = MagicMock()

    metadata = MagicMock()
    metadata.topic = producer.KAFKA_TOPIC
    metadata.partition = 0
    metadata.offset = 10

    first_future = MagicMock()
    first_future.get.return_value = metadata

    second_future = MagicMock()
    second_future.get.return_value = metadata

    producer_mock.send.side_effect = [
        first_future,
        second_future,
    ]

    events = [
        {"customer_id": 73, "event_type": "usage"},
        {"customer_id": 74, "event_type": "support"},
    ]

    result = producer.publish_events(
        producer=producer_mock,
        events=events,
    )

    assert result == 2

    assert producer_mock.send.call_args_list == [
        call(
            producer.KAFKA_TOPIC,
            key=73,
            value=events[0],
        ),
        call(
            producer.KAFKA_TOPIC,
            key=74,
            value=events[1],
        ),
    ]

    first_future.get.assert_called_once_with(timeout=10)
    second_future.get.assert_called_once_with(timeout=10)

    producer_mock.flush.assert_called_once()


def test_publish_events_continues_after_individual_failure():
    producer_mock = MagicMock()

    failed_future = MagicMock()
    failed_future.get.side_effect = TimeoutError("Publication timed out")

    successful_future = MagicMock()
    successful_future.get.return_value = MagicMock(
        topic=producer.KAFKA_TOPIC,
        partition=0,
        offset=11,
    )

    producer_mock.send.side_effect = [
        failed_future,
        successful_future,
    ]

    events = [
        {"customer_id": 73, "event_type": "usage"},
        {"customer_id": 74, "event_type": "support"},
    ]

    result = producer.publish_events(
        producer=producer_mock,
        events=events,
    )

    assert result == 1
    assert producer_mock.send.call_count == 2
    producer_mock.flush.assert_called_once()


def test_publish_events_continues_after_kafka_error():
    producer_mock = MagicMock()

    failed_future = MagicMock()
    failed_future.get.side_effect = KafkaError("Broker unavailable")

    successful_future = MagicMock()
    successful_future.get.return_value = MagicMock(
        topic=producer.KAFKA_TOPIC,
        partition=0,
        offset=12,
    )

    producer_mock.send.side_effect = [
        failed_future,
        successful_future,
    ]

    events = [
        {"customer_id": 73, "event_type": "usage"},
        {"customer_id": 74, "event_type": "support"},
    ]

    result = producer.publish_events(
        producer=producer_mock,
        events=events,
    )

    assert result == 1
    assert producer_mock.send.call_count == 2
    producer_mock.flush.assert_called_once()


def test_publish_events_returns_zero_for_empty_events():
    producer_mock = MagicMock()

    result = producer.publish_events(
        producer=producer_mock,
        events=[],
    )

    assert result == 0
    producer_mock.send.assert_not_called()
    producer_mock.flush.assert_called_once()


def test_publish_events_supports_custom_topic():
    producer_mock = MagicMock()

    metadata = MagicMock(
        topic=producer.CUSTOMER_CREATED_TOPIC,
        partition=0,
        offset=1,
    )

    future = MagicMock()
    future.get.return_value = metadata

    producer_mock.send.return_value = future

    event = {
        "customer_id": 1001,
        "event_type": "customer_created",
    }

    result = producer.publish_events(
        producer=producer_mock,
        events=[event],
        topic=producer.CUSTOMER_CREATED_TOPIC,
    )

    assert result == 1

    producer_mock.send.assert_called_once_with(
        producer.CUSTOMER_CREATED_TOPIC,
        key=1001,
        value=event,
    )


# ---------------------------------------------------------------------
# Customer-created event
# ---------------------------------------------------------------------


def test_build_customer_created_event_contains_expected_fields():
    profile = {
        "age": 30,
        "region": "Cairo",
        "plan_type": "Premium",
        "contract_type": "Annual",
        "tenure_months": 0,
        "monthly_fee": 350.5,
        "autopay": 1,
        "churned": 0,
    }

    event = producer.build_customer_created_event(
        customer_id=1001,
        customer_profile=profile,
    )

    assert event["customer_id"] == 1001
    assert event["event_type"] == "customer_created"

    assert event["age"] == 30
    assert event["region"] == "Cairo"
    assert event["plan_type"] == "Premium"
    assert event["contract_type"] == "Annual"
    assert event["tenure_months"] == 0
    assert event["monthly_fee"] == 350.5
    assert event["autopay"] == 1

    assert "churned" not in event

    # Validate UUID format.
    parsed_uuid = uuid.UUID(event["event_id"])
    assert str(parsed_uuid) == event["event_id"]

    created_at = datetime.fromisoformat(event["created_at"])
    assert created_at.tzinfo == UTC


# ---------------------------------------------------------------------
# Shared producer test fixtures
# ---------------------------------------------------------------------


def configure_producer_mocks(monkeypatch):
    """Configure and return mocks for run_producer tests."""

    engine = MagicMock()
    kafka_instance = MagicMock()

    customer_ids = [73, 74, 75]

    customer_profiles = [
        {
            "age": 30,
            "region": "Cairo",
            "plan_type": "Premium",
            "contract_type": "Annual",
            "tenure_months": 12,
            "monthly_fee": 350.0,
            "autopay": 1,
            "churned": 0,
        }
    ]

    activity_records = [
        {
            "customer_id": 73,
            "activity_date": "2026-11-20",
            "usage_minutes": 100,
            "data_gb": 10,
            "support_call": 0,
            "late_payment": 0,
        },
        {
            "customer_id": 74,
            "activity_date": "2026-11-20",
            "usage_minutes": 200,
            "data_gb": 20,
            "support_call": 1,
            "late_payment": 0,
        },
    ]

    mocks = {
        "engine": engine,
        "kafka": kafka_instance,
        "customer_ids": customer_ids,
        "customer_profiles": customer_profiles,
        "activity_records": activity_records,
        "create_db_engine": MagicMock(return_value=engine),
        "get_customer_ids": MagicMock(return_value=customer_ids),
        "get_customer_profiles": MagicMock(return_value=customer_profiles),
        "load_activity_records": MagicMock(return_value=activity_records),
        "create_kafka_producer": MagicMock(return_value=kafka_instance),
        "random": MagicMock(),
        "generate_activity_events": MagicMock(
            return_value=[
                {"customer_id": 73, "event_type": "usage"},
            ]
        ),
        "generate_customer_profile": MagicMock(
            return_value={
                "age": 35,
                "region": "Alex",
                "plan_type": "Plus",
                "contract_type": "Monthly",
                "tenure_months": 0,
                "monthly_fee": 200.0,
                "autopay": 1,
                "churned": 0,
            }
        ),
        "insert_new_customer": MagicMock(return_value=1001),
        "build_customer_created_event": MagicMock(
            return_value={
                "customer_id": 1001,
                "event_type": "customer_created",
            }
        ),
        "publish_events": MagicMock(return_value=1),
    }

    mocks["random"].sample.return_value = [73, 74]

    for name in (
        "create_db_engine",
        "get_customer_ids",
        "get_customer_profiles",
        "load_activity_records",
        "create_kafka_producer",
        "random",
        "generate_activity_events",
        "generate_customer_profile",
        "insert_new_customer",
        "build_customer_created_event",
        "publish_events",
    ):
        monkeypatch.setattr(producer, name, mocks[name])

    return mocks


# ---------------------------------------------------------------------
# Main producer process
# ---------------------------------------------------------------------


def test_run_producer_loads_data_and_publishes_activity(monkeypatch):
    mocks = configure_producer_mocks(monkeypatch)

    sleep_mock = MagicMock(side_effect=KeyboardInterrupt)
    monkeypatch.setattr(producer.time, "sleep", sleep_mock)

    producer.run_producer()

    mocks["create_db_engine"].assert_called_once_with()

    mocks["get_customer_ids"].assert_called_once_with(mocks["engine"])

    mocks["get_customer_profiles"].assert_called_once_with(mocks["engine"])

    mocks["load_activity_records"].assert_called_once_with()

    mocks["generate_activity_events"].assert_called_once_with(
        activity_records=mocks["activity_records"],
        customer_ids=[73, 74],
    )

    mocks["publish_events"].assert_called_once()

    assert mocks["publish_events"].call_args.kwargs["topic"] == (producer.KAFKA_TOPIC)

    mocks["kafka"].close.assert_called_once_with(timeout=10)
    mocks["engine"].dispose.assert_called_once_with()


def test_run_producer_filters_customers_without_activity(monkeypatch):
    mocks = configure_producer_mocks(monkeypatch)

    activity_records = [
        {
            "customer_id": 73,
            "activity_date": "2026-11-20",
            "usage_minutes": 100,
            "data_gb": 10,
            "support_call": 0,
            "late_payment": 0,
        }
    ]

    mocks["load_activity_records"].return_value = activity_records
    mocks["random"].sample.return_value = [73]

    monkeypatch.setattr(
        producer.time,
        "sleep",
        MagicMock(side_effect=KeyboardInterrupt),
    )

    producer.run_producer()

    mocks["generate_activity_events"].assert_called_once_with(
        activity_records=activity_records,
        customer_ids=[73],
    )

    mocks["engine"].dispose.assert_called_once_with()


def test_run_producer_raises_when_no_customer_has_activity(monkeypatch):
    mocks = configure_producer_mocks(monkeypatch)

    mocks["load_activity_records"].return_value = []

    with pytest.raises(
        ValueError,
        match="No customers with historical activity records were found",
    ):
        producer.run_producer()

    mocks["create_kafka_producer"].assert_not_called()
    mocks["kafka"].close.assert_not_called()
    mocks["engine"].dispose.assert_called_once_with()


def test_run_producer_creates_customer_on_configured_batch(monkeypatch):
    mocks = configure_producer_mocks(monkeypatch)

    monkeypatch.setattr(
        producer,
        "NEW_CUSTOMER_EVERY_N_BATCHES",
        2,
    )

    sleep_mock = MagicMock(
        side_effect=[
            None,
            KeyboardInterrupt,
        ]
    )

    monkeypatch.setattr(producer.time, "sleep", sleep_mock)

    producer.run_producer()

    expected_activity_call = call(
        activity_records=mocks["activity_records"],
        customer_ids=[73, 74],
    )

    assert mocks["generate_activity_events"].call_args_list == [
        expected_activity_call,
        expected_activity_call,
    ]

    mocks["generate_customer_profile"].assert_called_once_with(
        reference_profiles=mocks["customer_profiles"]
    )

    customer_profile = mocks["generate_customer_profile"].return_value

    mocks["insert_new_customer"].assert_called_once_with(
        engine=mocks["engine"],
        customer_profile=customer_profile,
    )

    mocks["build_customer_created_event"].assert_called_once_with(
        customer_id=1001,
        customer_profile=customer_profile,
    )

    assert mocks["publish_events"].call_count == 3

    customer_created_call = mocks["publish_events"].call_args_list[-1]

    assert customer_created_call.kwargs["topic"] == (producer.CUSTOMER_CREATED_TOPIC)

    assert customer_created_call.kwargs["events"] == [
        {
            "customer_id": 1001,
            "event_type": "customer_created",
        }
    ]

    mocks["kafka"].close.assert_called_once_with(timeout=10)
    mocks["engine"].dispose.assert_called_once_with()


def test_run_producer_does_not_create_customer_before_configured_batch(
    monkeypatch,
):
    mocks = configure_producer_mocks(monkeypatch)

    monkeypatch.setattr(
        producer,
        "NEW_CUSTOMER_EVERY_N_BATCHES",
        3,
    )

    # Stop after two batches.
    sleep_mock = MagicMock(
        side_effect=[
            None,
            KeyboardInterrupt,
        ]
    )

    monkeypatch.setattr(producer.time, "sleep", sleep_mock)

    producer.run_producer()

    mocks["generate_customer_profile"].assert_not_called()
    mocks["insert_new_customer"].assert_not_called()

    assert mocks["publish_events"].call_count == 2

    mocks["kafka"].close.assert_called_once_with(timeout=10)
    mocks["engine"].dispose.assert_called_once_with()
