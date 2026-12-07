import logging

from pyspark.sql import SparkSession

from telecom_churn_app.pipelines.batch.extract import extract
from telecom_churn_app.pipelines.batch.transform import transform
from telecom_churn_app.pipelines.batch.load import load

logger = logging.getLogger(__name__)


def run_pipeline() -> dict:
    """Execute the complete batch pipeline."""

    logger.info("Starting Telecom Churn Batch Pipeline.")

    # Step 1: Extract source data into Bronze
    logger.info("Starting extraction...")
    extraction_summary = extract()
    logger.info("Extraction completed: %s", extraction_summary)

    # Step 2: Transform Bronze data into Silver
    logger.info("Starting transformation...")

    spark = SparkSession.builder.appName(  # type: ignore[reportAttributeAccessIssue]
        "Telecom-Churn-Batch-Pipeline"
    ).getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    try:
        transformation_summary = transform(spark)
    finally:
        spark.stop()

    logger.info(
        "Transformation completed: %s",
        transformation_summary,
    )

    # Step 3: Load Silver data into PostgreSQL
    logger.info("Starting loading...")
    loading_summary = load()
    logger.info("Loading completed: %s", loading_summary)

    summary = {
        "extraction": extraction_summary,
        "transformation": transformation_summary,
        "loading": loading_summary,
    }

    logger.info("Batch pipeline completed successfully.")

    return summary


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    )

    summary = run_pipeline()

    logger.info("Final pipeline summary: %s", summary)


if __name__ == "__main__":
    main()
