from pathlib import Path

from pydantic import SecretStr, Field
from pydantic_settings import BaseSettings, SettingsConfigDict
from sqlalchemy.engine import URL

PROJECT_ROOT = Path(__file__).resolve().parents[3]


class Settings(BaseSettings):

    model_config = SettingsConfigDict(
        env_file=PROJECT_ROOT / ".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    # Application
    APP_NAME: str = "Telecom Churn Prediction Platform"
    ENVIRONMENT: str = "development"
    DEBUG: bool = True

    # Data paths
    DATA_DIR: Path = PROJECT_ROOT / "data"
    DATA_SOURCE_DIR: Path = DATA_DIR / "source"
    BRONZE_DIR: Path = DATA_DIR / "bronze"
    SILVER_DIR: Path = DATA_DIR / "silver"
    GOLD_DIR: Path = DATA_DIR / "gold"
    CHECKPOINTS_DIR: Path = DATA_DIR / "checkpoints"

    # ML artifacts
    ARTIFACTS_DIR: Path = PROJECT_ROOT / "artifacts"
    MODEL_PATH: Path = ARTIFACTS_DIR / "churn_model.joblib"

    # PostgreSQL
    DB_HOST: str = "localhost"
    DB_PORT: int = 5432
    DB_NAME: str = "DB_TELECOM"
    DB_USER: str = "postgres"
    DB_PASSWORD: SecretStr = Field(default_factory=lambda: SecretStr(""))

    # Kafka
    KAFKA_BOOTSTRAP_SERVERS: str = "localhost:9092"
    KAFKA_TOPIC: str = "telco.activity.raw"

    @property
    def database_url(self) -> URL:
        return URL.create(
            drivername="postgresql+psycopg2",
            username=self.DB_USER,
            password=self.DB_PASSWORD.get_secret_value(),
            host=self.DB_HOST,
            port=self.DB_PORT,
            database=self.DB_NAME,
        )


settings = Settings()
