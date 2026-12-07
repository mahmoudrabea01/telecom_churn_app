import logging
import os
import time

from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import KafkaError, TopicAlreadyExistsError

# --------------------------------------------------
# Configuration
# --------------------------------------------------

KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "kafka:9092",
)

TOPICS = [
    "customer-activity-events",
    "customer-features",
    "customer-created-events",
]

NUM_PARTITIONS = 3
REPLICATION_FACTOR = 1

KAFKA_RETRY_INTERVAL = 5


# --------------------------------------------------
# Logging
# --------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)

logger = logging.getLogger(__name__)


# --------------------------------------------------
# Kafka Admin Client
# --------------------------------------------------


def create_admin_client() -> KafkaAdminClient:
    while True:
        try:
            admin_client = KafkaAdminClient(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                client_id="telco-topic-setup",
                request_timeout_ms=30000,
            )

            logger.info("Connected to Kafka successfully.")

            return admin_client

        except (KafkaError, OSError) as error:
            logger.error("Kafka connection failed: %s", error)
            logger.info(
                "Retrying connection in %s seconds...",
                KAFKA_RETRY_INTERVAL,
            )

            time.sleep(KAFKA_RETRY_INTERVAL)


# --------------------------------------------------
# Create Kafka Topics
# --------------------------------------------------


def create_topics(admin_client: KafkaAdminClient) -> None:
    existing_topics = set(admin_client.list_topics())

    topics_to_create = [
        NewTopic(
            name=topic_name,
            num_partitions=NUM_PARTITIONS,
            replication_factor=REPLICATION_FACTOR,
        )
        for topic_name in TOPICS
        if topic_name not in existing_topics
    ]

    if not topics_to_create:
        logger.info("All required Kafka topics already exist.")
        return

    try:
        response = admin_client.create_topics(
            new_topics=topics_to_create,
            validate_only=False,
        )

        # kafka-python returns topic results as a dictionary.
        # Each value contains (error_code, error_message).
        if isinstance(response, dict):
            topic_results = response.items()
        else:
            topic_results = response.topic_errors

        for topic_result in topic_results:

            # Support both dictionary-style results and
            # tuple-based topic error responses.
            if len(topic_result) == 3:
                topic_name, error_code, error_message = topic_result

            else:
                topic_name, error_details = topic_result

                if isinstance(error_details, tuple):
                    error_code, error_message = error_details
                else:
                    error_code = error_details.error_code
                    error_message = error_details.error_message

            if error_code == 0:
                logger.info(
                    "Kafka topic created successfully: %s",
                    topic_name,
                )

            elif error_code == 36:
                logger.info(
                    "Kafka topic already exists: %s",
                    topic_name,
                )

            else:
                raise RuntimeError(
                    f"Failed to create topic '{topic_name}'. "
                    f"Kafka error code: {error_code}, "
                    f"message: {error_message}"
                )

    except KafkaError:
        logger.exception("Failed to create Kafka topics.")
        raise


# --------------------------------------------------
# Validate Kafka Topics
# --------------------------------------------------


def validate_topics(admin_client: KafkaAdminClient) -> None:
    existing_topics = set(admin_client.list_topics())

    missing_topics = set(TOPICS) - existing_topics

    if missing_topics:
        raise RuntimeError(f"Kafka topics are missing: {sorted(missing_topics)}")

    logger.info("All required Kafka topics are available.")


# --------------------------------------------------
# Main Setup Process
# --------------------------------------------------


def run_topic_setup() -> None:
    logger.info("Starting Kafka topic setup...")

    admin_client = create_admin_client()

    try:
        create_topics(admin_client)
        validate_topics(admin_client)

    finally:
        admin_client.close()

    logger.info("Kafka topic setup completed successfully.")


# --------------------------------------------------
# Entry Point
# --------------------------------------------------

if __name__ == "__main__":
    run_topic_setup()
