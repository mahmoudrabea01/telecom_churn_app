"""
Tests for Kafka topic setup.

What this file validates:
- Kafka admin client configuration and connection retries.
- Creation of missing Kafka topics.
- Topic partition and replication configuration.
- Handling of existing topics.
- Supported Kafka topic creation response formats.
- Kafka topic creation failures.
- Validation of required topics.
- Admin client cleanup after success or failure.

When to create or update:
- When messaging/setup_topics.py is created or modified.
- When Kafka topic configuration or setup behavior changes.

When to run:
- Immediately after modifying messaging/setup_topics.py.
- Before starting the Kafka producer or streaming pipeline.

Related application files:
- src/telecom_churn_app/messaging/setup_topics.py
- src/telecom_churn_app/messaging/producer.py
- src/telecom_churn_app/pipelines/stream/streaming.py
"""

from unittest.mock import MagicMock, call

import pytest
from kafka.errors import KafkaError

from telecom_churn_app.messaging import setup_topics

# ---------------------------------------------------------------------
# Shared test fixtures
# ---------------------------------------------------------------------


def configure_admin_client(monkeypatch):
    """Configure a mocked Kafka admin client."""

    admin_client = MagicMock()

    admin_mock = MagicMock(return_value=admin_client)

    monkeypatch.setattr(
        setup_topics,
        "KafkaAdminClient",
        admin_mock,
    )

    return admin_client, admin_mock


# ---------------------------------------------------------------------
# Kafka admin client creation
# ---------------------------------------------------------------------


def test_create_admin_client_uses_expected_configuration(monkeypatch):
    admin_client, admin_mock = configure_admin_client(monkeypatch)

    result = setup_topics.create_admin_client()

    assert result is admin_client

    admin_mock.assert_called_once_with(
        bootstrap_servers=setup_topics.KAFKA_BOOTSTRAP_SERVERS,
        client_id="telco-topic-setup",
        request_timeout_ms=30000,
    )


@pytest.mark.parametrize(
    "connection_error",
    [
        OSError("Kafka unavailable"),
        KafkaError("Kafka broker unavailable"),
    ],
)
def test_create_admin_client_retries_after_connection_failure(
    monkeypatch,
    connection_error,
):
    admin_client = MagicMock()

    admin_mock = MagicMock(
        side_effect=[
            connection_error,
            admin_client,
        ]
    )

    sleep_mock = MagicMock()

    monkeypatch.setattr(
        setup_topics,
        "KafkaAdminClient",
        admin_mock,
    )

    monkeypatch.setattr(
        setup_topics.time,
        "sleep",
        sleep_mock,
    )

    result = setup_topics.create_admin_client()

    assert result is admin_client
    assert admin_mock.call_count == 2

    sleep_mock.assert_called_once_with(setup_topics.KAFKA_RETRY_INTERVAL)


# ---------------------------------------------------------------------
# Kafka topic creation
# ---------------------------------------------------------------------


def test_create_topics_creates_only_missing_topics(monkeypatch):
    admin_client = MagicMock()

    admin_client.list_topics.return_value = {
        "customer-activity-events",
    }

    new_topic_mock = MagicMock(side_effect=lambda **kwargs: kwargs)

    monkeypatch.setattr(
        setup_topics,
        "NewTopic",
        new_topic_mock,
    )

    admin_client.create_topics.return_value = {
        "customer-features": (0, None),
        "customer-created-events": (0, None),
    }

    setup_topics.create_topics(admin_client)

    assert new_topic_mock.call_args_list == [
        call(
            name="customer-features",
            num_partitions=3,
            replication_factor=1,
        ),
        call(
            name="customer-created-events",
            num_partitions=3,
            replication_factor=1,
        ),
    ]

    admin_client.create_topics.assert_called_once()

    create_call = admin_client.create_topics.call_args

    assert create_call.kwargs["validate_only"] is False

    created_topics = create_call.kwargs["new_topics"]

    assert len(created_topics) == 2


def test_create_topics_does_nothing_when_all_topics_exist():
    admin_client = MagicMock()

    admin_client.list_topics.return_value = set(setup_topics.TOPICS)

    setup_topics.create_topics(admin_client)

    admin_client.list_topics.assert_called_once_with()
    admin_client.create_topics.assert_not_called()


def test_create_topics_handles_dictionary_response():
    admin_client = MagicMock()

    admin_client.list_topics.return_value = set()

    admin_client.create_topics.return_value = {
        topic: (0, None) for topic in setup_topics.TOPICS
    }

    setup_topics.create_topics(admin_client)

    admin_client.create_topics.assert_called_once()


def test_create_topics_handles_three_element_tuple_response():
    admin_client = MagicMock()

    admin_client.list_topics.return_value = set()

    response = MagicMock()

    response.topic_errors = [(topic, 0, None) for topic in setup_topics.TOPICS]

    admin_client.create_topics.return_value = response

    setup_topics.create_topics(admin_client)

    admin_client.create_topics.assert_called_once()


def test_create_topics_handles_two_element_tuple_response():
    admin_client = MagicMock()

    admin_client.list_topics.return_value = set()

    admin_client.create_topics.return_value = {
        topic: (0, None) for topic in setup_topics.TOPICS
    }

    setup_topics.create_topics(admin_client)

    admin_client.create_topics.assert_called_once()


def test_create_topics_handles_response_object():
    admin_client = MagicMock()

    admin_client.list_topics.return_value = set()

    response = MagicMock()

    response.topic_errors = [
        (
            topic,
            MagicMock(
                error_code=0,
                error_message=None,
            ),
        )
        for topic in setup_topics.TOPICS
    ]

    admin_client.create_topics.return_value = response

    setup_topics.create_topics(admin_client)

    admin_client.create_topics.assert_called_once()


def test_create_topics_accepts_already_existing_topic_error_code():
    admin_client = MagicMock()

    admin_client.list_topics.return_value = set()

    admin_client.create_topics.return_value = {
        topic: (36, "Topic already exists") for topic in setup_topics.TOPICS
    }

    # Error code 36 is treated as an existing topic.
    setup_topics.create_topics(admin_client)

    admin_client.create_topics.assert_called_once()


def test_create_topics_raises_for_unexpected_topic_error():
    admin_client = MagicMock()

    admin_client.list_topics.return_value = set()

    admin_client.create_topics.return_value = {
        "customer-activity-events": (
            10,
            "Invalid topic configuration",
        )
    }

    with pytest.raises(
        RuntimeError,
        match="Failed to create topic",
    ):
        setup_topics.create_topics(admin_client)


def test_create_topics_propagates_kafka_errors():
    admin_client = MagicMock()

    admin_client.list_topics.return_value = set()

    admin_client.create_topics.side_effect = KafkaError("Topic creation failed")

    with pytest.raises(KafkaError):
        setup_topics.create_topics(admin_client)


# ---------------------------------------------------------------------
# Kafka topic validation
# ---------------------------------------------------------------------


def test_validate_topics_succeeds_when_all_topics_exist():
    admin_client = MagicMock()

    admin_client.list_topics.return_value = set(setup_topics.TOPICS)

    setup_topics.validate_topics(admin_client)

    admin_client.list_topics.assert_called_once_with()


def test_validate_topics_raises_when_topics_are_missing():
    admin_client = MagicMock()

    admin_client.list_topics.return_value = {
        "customer-activity-events",
    }

    with pytest.raises(
        RuntimeError,
        match="Kafka topics are missing",
    ):
        setup_topics.validate_topics(admin_client)


# ---------------------------------------------------------------------
# Main topic setup process
# ---------------------------------------------------------------------


def test_run_topic_setup_creates_validates_and_closes_admin_client(
    monkeypatch,
):
    admin_client = MagicMock()

    create_admin_mock = MagicMock(return_value=admin_client)

    create_topics_mock = MagicMock()
    validate_topics_mock = MagicMock()

    monkeypatch.setattr(
        setup_topics,
        "create_admin_client",
        create_admin_mock,
    )

    monkeypatch.setattr(
        setup_topics,
        "create_topics",
        create_topics_mock,
    )

    monkeypatch.setattr(
        setup_topics,
        "validate_topics",
        validate_topics_mock,
    )

    setup_topics.run_topic_setup()

    create_admin_mock.assert_called_once_with()

    create_topics_mock.assert_called_once_with(admin_client)

    validate_topics_mock.assert_called_once_with(admin_client)

    admin_client.close.assert_called_once_with()


def test_run_topic_setup_closes_client_when_topic_creation_fails(
    monkeypatch,
):
    admin_client = MagicMock()

    monkeypatch.setattr(
        setup_topics,
        "create_admin_client",
        MagicMock(return_value=admin_client),
    )

    monkeypatch.setattr(
        setup_topics,
        "create_topics",
        MagicMock(side_effect=RuntimeError("Topic creation failed")),
    )

    validate_topics_mock = MagicMock()

    monkeypatch.setattr(
        setup_topics,
        "validate_topics",
        validate_topics_mock,
    )

    with pytest.raises(
        RuntimeError,
        match="Topic creation failed",
    ):
        setup_topics.run_topic_setup()

    validate_topics_mock.assert_not_called()
    admin_client.close.assert_called_once_with()


def test_run_topic_setup_closes_client_when_validation_fails(
    monkeypatch,
):
    admin_client = MagicMock()

    monkeypatch.setattr(
        setup_topics,
        "create_admin_client",
        MagicMock(return_value=admin_client),
    )

    monkeypatch.setattr(
        setup_topics,
        "create_topics",
        MagicMock(),
    )

    monkeypatch.setattr(
        setup_topics,
        "validate_topics",
        MagicMock(side_effect=RuntimeError("Required topics are missing")),
    )

    with pytest.raises(
        RuntimeError,
        match="Required topics are missing",
    ):
        setup_topics.run_topic_setup()

    admin_client.close.assert_called_once_with()
