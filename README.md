
# Telecom Customer Churn — Hybrid Data & ML Platform

An end-to-end data engineering and machine learning platform for customer churn analytics and prediction, combining batch processing and real-time event streaming within a unified architecture.

## 1. Project Purpose

The purpose of this project is to build a production-oriented telecom customer churn platform that integrates data engineering, analytics, machine learning, and application development.

The platform processes historical customer data and continuously generated activity events to:

- Build reliable customer-level analytical datasets.
- Monitor customer behavior through real-time event streaming.
- Engineer features for churn prediction.
- Train and evaluate machine learning models.
- Generate customer churn predictions using historical and live features.
- Expose prediction capabilities through REST APIs.
- Provide an interactive dashboard for monitoring and prediction.

The platform follows a hybrid architecture, combining batch and streaming pipelines while maintaining a shared customer identity through `customer_id`.

## 2. System Architecture

The platform consists of two main data processing paths that converge in a unified machine learning and serving layer.

### High-Level Architecture

```mermaid
flowchart TB
    subgraph BATCH["1. Batch Processing"]
        CSV["Historical CSV Data"]
        AIRFLOW["Apache Airflow"]
        ETL["PySpark Batch ETL"]
        BRONZE["Bronze: CSV"]
        SILVER["Silver: Parquet"]
        PG["PostgreSQL"]
        DBT["dbt Transformation"]
        GOLD["Gold Analytics & ML Dataset"]

        CSV --> AIRFLOW --> ETL
        ETL --> BRONZE
        ETL --> SILVER
        SILVER --> PG
        PG --> DBT --> GOLD
    end

    subgraph STREAM["2. Real-Time Processing"]
        GENERATOR["Event Generator"]
        KAFKA["Apache Kafka"]
        SPARK["PySpark Structured Streaming"]
        LIVE["PostgreSQL Live Events & Features"]

        GENERATOR --> KAFKA --> SPARK --> LIVE
    end

    subgraph ML["3. Machine Learning & Serving"]
        TRAIN["ML Training Pipeline"]
        MODEL["Trained Model"]
        SCORING["Scoring Worker"]
        PRED["Predictions Database"]
        API["FastAPI"]
        UI["Streamlit Dashboard"]

        GOLD --> TRAIN --> MODEL
        GOLD --> SCORING
        LIVE --> SCORING
        MODEL --> SCORING
        SCORING --> PRED
        PRED --> API
        API --> UI
    end
```

### Architecture Components

| Layer | Technology | Responsibility |
|---|---|---|
| Orchestration | Apache Airflow | Schedule and manage data and ML workflows |
| Batch Processing | PySpark | Extract, transform, and load historical data |
| Streaming | Apache Kafka | Receive and distribute activity events |
| Stream Processing | PySpark Structured Streaming | Process incoming events and update live features |
| Storage | PostgreSQL | Store customer, activity, analytical, live, and prediction data |
| Data Transformation | dbt | Build staging, intermediate, and Gold models |
| Machine Learning | Scikit-learn | Feature engineering, model training, evaluation, and inference |
| Model Persistence | Joblib | Serialize and load trained models |
| Backend | FastAPI | Expose prediction and monitoring endpoints |
| Frontend | Streamlit | Provide interactive analytics and prediction interfaces |
| Containerization | Docker & Docker Compose | Package and orchestrate application services |

## 3. Repository Setup — Clone the Project

Clone the repository:

```bash
git clone https://github.com/mahmoudrabea01/telecom_churn_app.git
```

Navigate to the project directory:

```bash
cd telecom_churn_app
```

The project uses Docker Compose to manage its infrastructure and application services.

### Prerequisites

Install the following tools:

- Git
- Docker Desktop with Docker Compose
- Python 3.12 or later (for local development)
- uv (optional, for Python dependency management)

Verify Docker:

```bash
docker --version
docker compose version
```

## 4. Project Configuration

### Environment Variables

Create your local environment file from the provided template:

```powershell
Copy-Item .env.example .env
```

Update `.env` with your local configuration.

The configuration includes:

- Application settings.
- PostgreSQL connection details.
- Kafka bootstrap servers and topic settings.
- Airflow configuration and credentials.

**Important:** Never commit `.env`, database credentials, generated secrets, or other sensitive configuration files.

### Data Requirements

The original customer datasets are not included in the Git repository.

Place the required historical source files under:

```text
data/
└── source/
    ├── customer_profiles.csv
    ├── activity_2026-11-09.csv
    ├── activity_2026-11-10.csv
    └── ...
```

The customer profile dataset contains customer attributes and churn labels, while the activity datasets contain historical customer behavior.

The batch pipeline uses these datasets as its historical data source.

## 5. Running the Platform

Build and start the application services:

```bash
docker compose up --build -d
```

Check running containers:

```bash
docker compose ps
```

View service logs:

```bash
docker compose logs -f
```

Useful service endpoints:

| Service | Local URL |
|---|---|
| Airflow | [http://localhost:8080](http://localhost:8080) |
| FastAPI | [http://localhost:8000](http://localhost:8000) |
| FastAPI Swagger UI | [http://localhost:8000/docs](http://localhost:8000/docs) |
| Streamlit | [http://localhost:8501](http://localhost:8501) |

PostgreSQL and Kafka are also exposed for local development and database or messaging access.

Stop the services:

```bash
docker compose down
```

To stop services and remove their Compose-managed volumes:

```bash
docker compose down -v
```

**Warning:** The second command removes persistent Docker volumes and may delete stored database and Kafka data.

## 6. Detailed Project Structure

```text
telecom_churn_app/
│
├── config/
│   └── config.py
│
├── dags/
│   ├── batch_pipeline.py
│   └── ml_training.py
│
├── dbt/
│   └── telecom/
│       ├── dbt_project.yml
│       ├── macros/
│       └── models/
│           ├── staging/
│           ├── intermediate/
│           └── marts/
│               ├── analytics/
│               └── ml/
│
├── infra/
│   └── create_schema.sql
│
├── src/
│   └── telecom_churn_app/
│       ├── api/
│       ├── core/
│       ├── messaging/
│       ├── ml/
│       ├── pipelines/
│       │   ├── batch/
│       │   └── stream/
│       ├── repositories/
│       ├── services/
│       ├── ui/
│       └── workers/
│
├── tests/
│   ├── api/
│   ├── app/
│   ├── dags/
│   ├── database/
│   ├── ingest/
│   ├── messaging/
│   ├── repos/
│   ├── services/
│   ├── stream/
│   ├── ui/
│   └── workers/
│
├── .dockerignore
├── .env.example
├── .gitignore
├── docker-compose.yml
├── pyproject.toml
├── requirements.txt
└── uv.lock
```

### Main Application Packages

| Package | Description |
|---|---|
| `api/` | FastAPI application, routes, dependencies, and request/response schemas |
| `core/` | Shared configuration, constants, and database connectivity |
| `messaging/` | Kafka topic setup, event generation, and event publishing |
| `ml/` | Dataset preparation, feature selection, preprocessing, training, evaluation, and inference |
| `pipelines/batch/` | Historical data extraction, transformation, and loading |
| `pipelines/stream/` | Streaming event processing and live feature persistence |
| `repositories/` | Database access and data persistence |
| `services/` | Application and prediction business logic |
| `ui/` | Streamlit dashboard and API client |
| `workers/` | Background scoring and prediction processing |

## 7. End-to-End Data Workflow

### Workflow 1: Historical Batch Pipeline

The batch pipeline builds the historical analytical foundation of the platform.

1. **Data Extraction:** Read customer profiles and historical activity CSV files.
2. **Data Transformation:** Use PySpark to clean, validate, and transform the source data.
3. **Bronze Layer:** Preserve extracted source data in CSV format.
4. **Silver Layer:** Store cleaned and transformed data in Parquet format.
5. **Database Loading:** Load processed customer and activity data into PostgreSQL.
6. **Data Modeling:** Use dbt to transform raw data into staging and intermediate models.
7. **Gold Layer:** Build analytical and machine learning datasets.

The resulting Gold datasets provide the foundation for analytics and model training.

### Workflow 2: Real-Time Streaming Pipeline

The streaming pipeline processes incoming customer activity events.

1. **Event Generation:** Generate customer activity events based on historical customer behavior, with controlled variation.
2. **Event Publishing:** Publish events to Kafka topics.
3. **Stream Processing:** Consume events using PySpark Structured Streaming.
4. **Event Persistence:** Store processed live events in PostgreSQL.
5. **Feature Engineering:** Update customer-level live features.
6. **Feature Availability:** Make the latest customer features available to the scoring layer.

The streaming pipeline uses the same `customer_id` as the historical batch pipeline to connect customer records across both processing paths.

### Workflow 3: Machine Learning Pipeline

The machine learning pipeline uses the Gold dataset to develop and evaluate churn prediction models.

1. **Dataset Preparation:** Retrieve the customer-level ML dataset from the Gold layer.
2. **Feature Engineering:** Prepare the input features and target variable.
3. **Feature Selection:** Select relevant features for model development.
4. **Preprocessing:** Apply the required data preprocessing transformations.
5. **Model Training:** Train the churn classification model.
6. **Evaluation:** Evaluate model performance using classification metrics.
7. **Model Persistence:** Save the trained model and required artifacts using Joblib.

Airflow provides orchestration for the ML training workflow.

### Workflow 4: Customer Scoring

The scoring worker connects the trained model with the batch and streaming data layers.

1. Retrieve the trained model.
2. Retrieve the required historical customer features.
3. Retrieve the latest available live customer features.
4. Prepare the model input.
5. Generate churn predictions.
6. Persist prediction results in PostgreSQL.

This enables the platform to generate predictions using both historical and recent customer behavior.

### Workflow 5: API and Dashboard

The application layer makes the platform accessible to users.

**FastAPI Backend**

The API exposes endpoints for:

- Application health checks.
- Single-customer churn prediction.
- Batch prediction requests.
- Retrieving predictions by customer ID.
- Listing prediction history.

Interactive API documentation is available through Swagger UI at `/docs`.

**Streamlit Frontend**

The dashboard provides:

- Churn analytics overview.
- Customer-level prediction.
- Batch prediction interface.
- Prediction history.
- Visual analytics and performance monitoring.

The Streamlit application communicates with the FastAPI backend.

## 8. Airflow Orchestration

The project includes two main Airflow DAGs:

| DAG | Responsibility |
|---|---|
| `batch_pipeline` | Orchestrates historical batch data processing |
| `ml_training` | Orchestrates machine learning dataset preparation, training, and evaluation |

Airflow provides scheduling, task dependencies, execution monitoring, and workflow management.

## 9. Database Architecture

PostgreSQL is organized into three main schemas:

| Schema | Responsibility |
|---|---|
| `raw` | Customer profiles, historical activity, and incoming live events |
| `analytics` | Staging, intermediate, and Gold analytical models |
| `serving` | Application-facing prediction and serving data |

The database acts as the central integration point between batch processing, streaming, analytics, and the serving layer.

## 10. Testing and Validation

The project includes tests for the main application components:

- Application configuration and constants.
- Database connections and schema.
- Batch ETL.
- Kafka messaging and event generation.
- Streaming feature processing.
- Repositories and services.
- Machine learning scoring worker.
- Airflow DAG definitions.
- FastAPI endpoints.
- Streamlit application components.

Run the applicable tests from the project environment:

```bash
pytest tests/
```

Some integration tests require their corresponding infrastructure services, such as PostgreSQL, Kafka, Spark, or Airflow, to be available.

For dbt validation, run:

```bash
dbt test
```

from the configured dbt project environment.

## 11. Engineering Principles

The platform is organized around practical software engineering and production-oriented data engineering principles:

- Separation of concerns between pipelines, services, repositories, and application interfaces.
- Reusable components and centralized configuration.
- Containerized infrastructure and services.
- Independent batch and streaming processing paths.
- Shared customer identity across data processing layers.
- Automated workflow orchestration.
- Data quality checks and automated tests.
- API-based separation between backend and frontend.
- Environment-based configuration and secret management.

## 12. Future Improvements

Potential areas for further development include:

- Model performance monitoring and drift detection.
- Automated model retraining.
- Advanced feature monitoring.
- Improved streaming fault tolerance and observability.
- CI/CD automation.
- Centralized application logging and metrics.
- Model versioning and experiment tracking.

---

## Project Information

**Project:** Telecom Customer Churn — Hybrid Data & ML Platform

**Repository:** [mahmoudrabea01/telecom_churn_app](https://github.com/mahmoudrabea01/telecom_churn_app)

**Primary Technologies:** Python, PySpark, Apache Kafka, Apache Airflow, PostgreSQL, dbt, Scikit-learn, FastAPI, Streamlit, Docker.

**Architecture:** Hybrid Batch Processing + Real-Time Streaming + Machine Learning Serving.
