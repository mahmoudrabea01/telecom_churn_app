"""
Test purpose:
    Verify ScoringWorker processes customer features, validates Kafka
    messages, delegates predictions, and commits Kafka offsets only
    after successful scoring.

When to create:
    When creating or modifying ScoringWorker tests.

When to run:
    - After modifying ScoringWorker.
    - After changing Kafka message deserialization.
    - After changing feature retrieval or scoring behavior.
    - After changing Kafka offset commit logic.

Related application files:
    src/telecom_churn_app/workers/scoring_worker.py
    src/telecom_churn_app/services/feature_service.py
    src/telecom_churn_app/services/scoring_service.py
"""

import json
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest
from kafka.structs import OffsetAndMetadata, TopicPartition

from telecom_churn_app.workers.scoring_worker import (
    CUSTOMER_FEATURES_TOPIC,
    ScoringWorker,
    deserialize_message,
)


@pytest.fixture
def scoring_service() -> MagicMock:
    """Provide a mocked ScoringService."""
    return MagicMock()


@pytest.fixture
def feature_service() -> MagicMock:
    """Provide a mocked FeatureService."""
    return MagicMock()


@pytest.fixture
def scoring_worker(
    scoring_service: MagicMock,
    feature_service: MagicMock,
) -> ScoringWorker:
    """Create ScoringWorker with mocked dependencies."""
    return ScoringWorker(
        scoring_service=scoring_service,
        feature_service=feature_service,
    )


@pytest.fixture
def customer_features() -> dict:
    """Provide a representative customer feature record."""
    return {
        "customer_id": 73,
        "age": 30,
        "region": "Cairo",
        "plan_type": "Premium",
        "contract_type": "Annual",
        "tenure_months": 24,
        "monthly_fee": 250.0,
        "autopay": 1,
        "total_usage_minutes": 500,
        "total_data_gb": 100,
        "total_support_calls": 2,
        "total_late_payments": 1,
        "avg_usage_minutes": 20.0,
        "avg_data_gb": 4.0,
        "activity_days": 25,
    }


def test_deserialize_message() -> None:
    """Verify valid Kafka JSON messages are deserialized."""

    message = {
        "customer_id": 73,
        "event_count": 5,
    }

    result = deserialize_message(json.dumps(message).encode("utf-8"))

    assert result == message


def test_deserialize_message_rejects_empty_value() -> None:
    """Verify empty Kafka messages raise ValueError."""

    with pytest.raises(
        ValueError,
        match="Received an empty Kafka message",
    ):
        deserialize_message(None)


def test_deserialize_message_rejects_non_object_json() -> None:
    """Verify JSON values other than objects are rejected."""

    with pytest.raises(
        ValueError,
        match="Kafka message must contain a JSON object",
    ):
        deserialize_message(b'[{"customer_id": 73}]')


def test_process_batch(
    scoring_worker: ScoringWorker,
    scoring_service: MagicMock,
) -> None:
    """Verify batch processing delegates to ScoringService."""

    customers = pd.DataFrame(
        [
            {"customer_id": 73},
            {"customer_id": 74},
        ]
    )

    expected_predictions = pd.DataFrame(
        [
            {"customer_id": 73, "risk_level": "High"},
            {"customer_id": 74, "risk_level": "Low"},
        ]
    )

    scoring_service.score_customers.return_value = expected_predictions

    result = scoring_worker.process_batch(customers)

    scoring_service.score_customers.assert_called_once_with(customers)

    pd.testing.assert_frame_equal(result, expected_predictions)


def test_process_customer(
    scoring_worker: ScoringWorker,
    scoring_service: MagicMock,
) -> None:
    """Verify single-customer processing delegates to ScoringService."""

    customer = {"customer_id": 73}

    expected_prediction = {
        "customer_id": 73,
        "churn_probability": 0.75,
        "risk_level": "High",
    }

    scoring_service.score_customer.return_value = expected_prediction

    result = scoring_worker.process_customer(customer)

    scoring_service.score_customer.assert_called_once_with(customer)

    assert result == expected_prediction


def test_process_feature_message(
    scoring_worker: ScoringWorker,
    feature_service: MagicMock,
    scoring_service: MagicMock,
    customer_features: dict,
) -> None:
    """Verify Kafka feature messages retrieve and score customer features."""

    message = {"customer_id": 73}

    expected_prediction = {
        "customer_id": 73,
        "churn_probability": 0.75,
        "risk_level": "High",
    }

    feature_service.get_customer_features.return_value = customer_features
    scoring_service.score_customer.return_value = expected_prediction

    result = scoring_worker.process_feature_message(message)

    feature_service.get_customer_features.assert_called_once_with(73)
    scoring_service.score_customer.assert_called_once_with(customer_features)

    assert result == expected_prediction


def test_process_feature_message_rejects_missing_customer_id(
    scoring_worker: ScoringWorker,
    feature_service: MagicMock,
) -> None:
    """Verify messages without customer_id are rejected."""

    with pytest.raises(
        ValueError,
        match="Kafka feature message has no customer_id",
    ):
        scoring_worker.process_feature_message({"event_count": 5})

    feature_service.get_customer_features.assert_not_called()


def test_run_consumer_commits_after_successful_processing(
    scoring_worker: ScoringWorker,
    feature_service: MagicMock,
    scoring_service: MagicMock,
    customer_features: dict,
) -> None:
    """Verify Kafka offsets are committed after successful scoring."""

    kafka_message = MagicMock()
    kafka_message.value = {"customer_id": 73}
    kafka_message.topic = CUSTOMER_FEATURES_TOPIC
    kafka_message.partition = 0
    kafka_message.offset = 10

    consumer = MagicMock()
    consumer.__iter__.return_value = iter([kafka_message])

    feature_service.get_customer_features.return_value = customer_features
    scoring_service.score_customer.return_value = {
        "customer_id": 73,
        "churn_probability": 0.75,
        "risk_level": "High",
    }

    with patch(
        "telecom_churn_app.workers.scoring_worker.KafkaConsumer",
        return_value=consumer,
    ) as consumer_class:
        scoring_worker.run_consumer()

    consumer_class.assert_called_once()

    consumer_class.assert_called_once_with(
        CUSTOMER_FEATURES_TOPIC,
        bootstrap_servers=consumer_class.call_args.kwargs["bootstrap_servers"],
        group_id=consumer_class.call_args.kwargs["group_id"],
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        value_deserializer=deserialize_message,
    )

    expected_commit = {
        TopicPartition(CUSTOMER_FEATURES_TOPIC, 0): OffsetAndMetadata(11, "", -1)
    }

    consumer.commit.assert_called_once_with(expected_commit)
    consumer.close.assert_called_once()


def test_run_consumer_does_not_commit_when_scoring_fails(
    scoring_worker: ScoringWorker,
    feature_service: MagicMock,
    scoring_service: MagicMock,
    customer_features: dict,
) -> None:
    """Verify failed scoring does not commit the Kafka offset."""

    kafka_message = MagicMock()
    kafka_message.value = {"customer_id": 73}
    kafka_message.topic = CUSTOMER_FEATURES_TOPIC
    kafka_message.partition = 0
    kafka_message.offset = 10

    consumer = MagicMock()
    consumer.__iter__.return_value = iter([kafka_message])

    feature_service.get_customer_features.return_value = customer_features
    scoring_service.score_customer.side_effect = RuntimeError("Prediction failed")

    with patch(
        "telecom_churn_app.workers.scoring_worker.KafkaConsumer",
        return_value=consumer,
    ):
        with pytest.raises(RuntimeError, match="Prediction failed"):
            scoring_worker.run_consumer()

    consumer.commit.assert_not_called()
    consumer.close.assert_called_once()
