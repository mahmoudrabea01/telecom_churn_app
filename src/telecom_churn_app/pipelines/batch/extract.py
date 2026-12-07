import logging
import shutil

from telecom_churn_app.core.config import settings

logger = logging.getLogger(__name__)


def extract() -> dict[str, int]:
    """Extract source files into the Bronze layer."""

    source_dir = settings.DATA_SOURCE_DIR
    bronze_dir = settings.BRONZE_DIR

    if not source_dir.is_dir():
        raise FileNotFoundError(f"Source directory does not exist: {source_dir}")

    # Discover customer profile file
    profile_files = list(source_dir.glob("customer_profiles.csv"))

    # Discover daily activity files
    activity_files = sorted(source_dir.glob("activity_*.csv"))

    if not profile_files:
        raise FileNotFoundError("Customer profiles file was not found.")

    if not activity_files:
        raise FileNotFoundError("No activity files were found.")

    # Create Bronze directory
    bronze_dir.mkdir(parents=True, exist_ok=True)

    copied = 0
    skipped = 0

    # Combine the two file groups for ingestion
    source_files = profile_files + activity_files

    for source_file in source_files:
        bronze_file = bronze_dir / source_file.name

        if bronze_file.exists():
            logger.info("Skipping existing file: %s", source_file.name)
            skipped += 1
            continue

        shutil.copy2(source_file, bronze_file)

        logger.info("Ingested file: %s", source_file.name)
        copied += 1

    return {
        "profiles_discovered": len(profile_files),
        "activities_discovered": len(activity_files),
        "copied": copied,
        "skipped": skipped,
    }


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    )

    summary = extract()
    logger.info("Extraction completed: %s", summary)


if __name__ == "__main__":
    main()
