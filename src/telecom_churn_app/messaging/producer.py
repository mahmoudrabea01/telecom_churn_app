import json
import logging
import os
import random
import time
import uuid
from datetime import UTC, datetime

from kafka import KafkaProducer
from kafka.errors import KafkaError

from telecom_churn_app.messaging.customer_repository import (
    create_db_engine,
    get_customer_ids,
    get_customer_profiles,
    insert_new_customer,
    load_activity_records,
)
from telecom_churn_app.messaging.event_generator import (
    generate_activity_events,
    generate_customer_profile,
)

# --------------------------------------------------
# Configuration
# --------------------------------------------------

KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "kafka:9092",
)

KAFKA_TOPIC = os.getenv(
    "KAFKA_TOPIC",
    "customer-activity-events",
)

CUSTOMER_CREATED_TOPIC = os.getenv(
    "CUSTOMER_CREATED_TOPIC",
    "customer-created-events",
)

BATCH_SIZE = int(os.getenv("PRODUCER_BATCH_SIZE", "10"))

INTERVAL_SECONDS = int(os.getenv("PRODUCER_INTERVAL_SECONDS", "5"))

NEW_CUSTOMER_EVERY_N_BATCHES = int(os.getenv("NEW_CUSTOMER_EVERY_N_BATCHES", "12"))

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
# Kafka Producer
# --------------------------------------------------


def create_kafka_producer() -> KafkaProducer:
    while True:
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                acks="all",
                retries=5,
                request_timeout_ms=30000,
                max_block_ms=30000,
                key_serializer=lambda key: str(key).encode("utf-8"),
                value_serializer=lambda value: json.dumps(value).encode("utf-8"),
            )

            logger.info("Connected to Kafka successfully.")

            return producer

        except (KafkaError, OSError) as error:
            logger.error("Kafka connection failed: %s", error)
            logger.info(
                "Retrying Kafka connection in %s seconds...",
                KAFKA_RETRY_INTERVAL,
            )

            time.sleep(KAFKA_RETRY_INTERVAL)


# --------------------------------------------------
# Publish Events
# --------------------------------------------------


def publish_events(
    producer: KafkaProducer,
    events: list[dict],
    topic: str = KAFKA_TOPIC,
) -> int:
    published_count = 0

    for event in events:
        try:
            future = producer.send(
                topic,
                key=event["customer_id"],
                value=event,
            )

            metadata = future.get(timeout=10)

            published_count += 1

            logger.info(
                "Published event | topic=%s | partition=%s | offset=%s | "
                "customer_id=%s | event_type=%s",
                metadata.topic,
                metadata.partition,
                metadata.offset,
                event["customer_id"],
                event["event_type"],
            )

        except (KafkaError, TimeoutError) as error:
            logger.error(
                "Failed to publish event | topic=%s | customer_id=%s | error=%s",
                topic,
                event.get("customer_id"),
                error,
            )

    producer.flush()

    return published_count


# --------------------------------------------------
# Customer Created Event
# --------------------------------------------------


def build_customer_created_event(
    customer_id: int,
    customer_profile: dict,
) -> dict:
    return {
        "event_id": str(uuid.uuid4()),
        "event_type": "customer_created",
        "customer_id": customer_id,
        "age": customer_profile["age"],
        "region": customer_profile["region"],
        "plan_type": customer_profile["plan_type"],
        "contract_type": customer_profile["contract_type"],
        "tenure_months": customer_profile["tenure_months"],
        "monthly_fee": customer_profile["monthly_fee"],
        "autopay": customer_profile["autopay"],
        "created_at": datetime.now(UTC).isoformat(),
    }


# --------------------------------------------------
# Main Producer Process
# --------------------------------------------------


def run_producer() -> None:
    logger.info("Starting Telecom Kafka Producer...")

    engine = create_db_engine()
    producer = None

    try:
        # Load existing customers and their profiles.
        customer_ids = get_customer_ids(engine)
        customer_profiles = get_customer_profiles(engine)

        # Load historical activity data.
        activity_records = load_activity_records()

        logger.info(
            "Loaded %s customer IDs, %s customer profiles, "
            "and %s historical activity records.",
            len(customer_ids),
            len(customer_profiles),
            len(activity_records),
        )

        # Only select customers with historical activity records.
        available_customer_ids = {
            int(record["customer_id"]) for record in activity_records
        }

        customer_ids = [
            customer_id
            for customer_id in customer_ids
            if customer_id in available_customer_ids
        ]

        if not customer_ids:
            raise ValueError(
                "No customers with historical activity records were found."
            )

        # Connect to Kafka.
        producer = create_kafka_producer()

        batch_number = 0

        while True:
            batch_number += 1

            # ------------------------------------------
            # 1. Generate customer activity events
            # ------------------------------------------

            selected_customer_ids = random.sample(
                customer_ids,
                k=min(BATCH_SIZE, len(customer_ids)),
            )

            activity_events = generate_activity_events(
                activity_records=activity_records,
                customer_ids=selected_customer_ids,
            )

            published_activity_count = publish_events(
                producer=producer,
                events=activity_events,
                topic=KAFKA_TOPIC,
            )

            logger.info(
                "Batch %s completed | activity events published: %s/%s",
                batch_number,
                published_activity_count,
                len(activity_events),
            )

            # ------------------------------------------
            # 2. Generate a new customer periodically
            # ------------------------------------------

            if batch_number % NEW_CUSTOMER_EVERY_N_BATCHES == 0:

                customer_profile = generate_customer_profile(
                    reference_profiles=customer_profiles,
                )

                # Insert the new customer into PostgreSQL.
                customer_id = insert_new_customer(
                    engine=engine,
                    customer_profile=customer_profile,
                )

                # Build the Kafka event without the churned field.
                customer_created_event = build_customer_created_event(
                    customer_id=customer_id,
                    customer_profile=customer_profile,
                )

                published_count = publish_events(
                    producer=producer,
                    events=[customer_created_event],
                    topic=CUSTOMER_CREATED_TOPIC,
                )

                logger.info(
                    "New customer created | customer_id=%s | "
                    "notification published: %s/%s",
                    customer_id,
                    published_count,
                    1,
                )

            # Wait before generating the next batch.
            time.sleep(INTERVAL_SECONDS)

    except KeyboardInterrupt:
        logger.info("Producer stopped by user.")

    finally:
        if producer is not None:
            producer.close(timeout=10)

        engine.dispose()

        logger.info("Producer resources closed.")


# --------------------------------------------------
# Entry Point
# --------------------------------------------------

if __name__ == "__main__":
    run_producer()
