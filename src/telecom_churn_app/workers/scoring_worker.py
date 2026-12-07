"""Background worker for customer churn scoring."""

import json
import logging
import os
from typing import Any

import pandas as pd
from kafka import KafkaConsumer
from kafka.structs import OffsetAndMetadata, TopicPartition

from telecom_churn_app.services.feature_service import FeatureService
from telecom_churn_app.services.scoring_service import ScoringService

logger = logging.getLogger(__name__)


KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "kafka:9092",
)

CUSTOMER_FEATURES_TOPIC = os.getenv(
    "CUSTOMER_FEATURES_TOPIC",
    "customer-features",
)

KAFKA_CONSUMER_GROUP = os.getenv(
    "KAFKA_CONSUMER_GROUP",
    "telecom-churn-scoring-workers",
)


def deserialize_message(value: bytes | None) -> dict[str, Any]:
    """Deserialize a Kafka JSON message."""

    if value is None:
        raise ValueError("Received an empty Kafka message.")

    message = json.loads(value.decode("utf-8"))

    if not isinstance(message, dict):
        raise ValueError("Kafka message must contain a JSON object.")

    return message


class ScoringWorker:
    """Execute customer churn scoring workflows."""

    def __init__(
        self,
        scoring_service: ScoringService | None = None,
        feature_service: FeatureService | None = None,
    ) -> None:
        """Initialize the scoring worker."""

        self.scoring_service = (
            scoring_service if scoring_service is not None else ScoringService()
        )

        self.feature_service = (
            feature_service if feature_service is not None else FeatureService()
        )

    def process_batch(
        self,
        customers: pd.DataFrame,
    ) -> pd.DataFrame:
        """Process a batch of customers and generate churn scores."""

        if customers.empty:
            logger.warning("Received an empty customer batch.")

            return pd.DataFrame(
                columns=[
                    "customer_id",
                    "churn_probability",
                    "risk_level",
                    "model_version",
                ]
            )

        logger.info(
            "Starting churn scoring for %d customers.",
            len(customers),
        )

        try:
            results = self.scoring_service.score_customers(customers)

            logger.info(
                "Successfully generated churn scores for %d customers.",
                len(results),
            )

            return results

        except Exception:
            logger.exception("Customer churn scoring failed.")
            raise

    def process_customer(
        self,
        customer: dict[str, Any],
    ) -> dict[str, Any]:
        """Process one customer and generate a churn score."""

        customer_id = customer.get("customer_id")

        logger.info(
            "Starting churn scoring for customer %s.",
            customer_id,
        )

        try:
            result = self.scoring_service.score_customer(customer)

            logger.info(
                "Successfully generated churn score for customer %s.",
                customer_id,
            )

            return result

        except Exception:
            logger.exception(
                "Churn scoring failed for customer %s.",
                customer_id,
            )
            raise

    def process_feature_message(
        self,
        message: dict[str, Any],
    ) -> dict[str, Any]:
        """Retrieve updated features and score the customer."""

        customer_id = message.get("customer_id")

        if customer_id is None:
            raise ValueError("Kafka feature message has no customer_id.")

        customer_id = int(customer_id)

        logger.info(
            "Processing feature notification | customer_id=%s | batch_id=%s",
            customer_id,
            message.get("batch_id"),
        )

        customer_features = self.feature_service.get_customer_features(customer_id)

        return self.process_customer(customer_features)

    def run_consumer(self) -> None:
        """Consume customer feature notifications and generate predictions."""

        consumer = KafkaConsumer(
            CUSTOMER_FEATURES_TOPIC,
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            group_id=KAFKA_CONSUMER_GROUP,
            enable_auto_commit=False,
            auto_offset_reset="earliest",
            value_deserializer=deserialize_message,
        )

        logger.info(
            "Kafka scoring consumer started | topic=%s | group=%s",
            CUSTOMER_FEATURES_TOPIC,
            KAFKA_CONSUMER_GROUP,
        )

        try:
            for kafka_message in consumer:
                message = kafka_message.value

                if not isinstance(message, dict):
                    raise ValueError("Invalid Kafka feature message.")

                # Retrieve current features, score and persist prediction.
                self.process_feature_message(message)

                # Commit only after successful prediction persistence.
                partition = TopicPartition(
                    kafka_message.topic,
                    kafka_message.partition,
                )

                consumer.commit(
                    {
                        partition: OffsetAndMetadata(
                            kafka_message.offset + 1,
                            "",
                            -1,
                        )
                    }
                )

                logger.info(
                    "Kafka message processed and committed | "
                    "customer_id=%s | batch_id=%s | offset=%s",
                    message.get("customer_id"),
                    message.get("batch_id"),
                    kafka_message.offset,
                )

        except Exception:
            logger.exception(
                "Kafka scoring consumer stopped because message processing failed."
            )
            raise

        finally:
            consumer.close()
            logger.info("Kafka scoring consumer closed.")


def main() -> None:
    """Start the background scoring worker."""

    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    )

    worker = ScoringWorker()
    worker.run_consumer()


if __name__ == "__main__":
    main()
