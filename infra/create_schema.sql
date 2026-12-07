
-- =========================================================
-- Telecom Customer Churn Platform
-- Database Schema Initialization
-- =========================================================
-- 1. Create database schemas

CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS analytics;
CREATE SCHEMA IF NOT EXISTS serving;

-- =========================================================
-- 2. RAW SCHEMA
-- Historical customer profiles
-- =========================================================

CREATE TABLE IF NOT EXISTS raw.customers (
    customer_id     INTEGER PRIMARY KEY,
    age             INTEGER NOT NULL,
    region          VARCHAR(50) NOT NULL,
    plan_type       VARCHAR(50) NOT NULL,
    contract_type   VARCHAR(50) NOT NULL,
    tenure_months   INTEGER NOT NULL,
    monthly_fee     NUMERIC(10, 2) NOT NULL,
    autopay         SMALLINT NOT NULL,
    churned         SMALLINT NOT NULL,

    CONSTRAINT chk_customers_age
        CHECK (age >= 0),

    CONSTRAINT chk_customers_tenure
        CHECK (tenure_months >= 0),

    CONSTRAINT chk_customers_monthly_fee
        CHECK (monthly_fee >= 0),

    CONSTRAINT chk_customers_autopay
        CHECK (autopay IN (0, 1)),

    CONSTRAINT chk_customers_churned
        CHECK (churned IN (0, 1))
);



-- =========================================================
-- Historical daily customer activity
-- =========================================================

CREATE TABLE IF NOT EXISTS raw.daily_activity (
    event_id        VARCHAR(100) PRIMARY KEY,
    customer_id     INTEGER NOT NULL,
    activity_date   DATE NOT NULL,
    usage_minutes   DOUBLE PRECISION NOT NULL,
    data_gb         DOUBLE PRECISION NOT NULL,
    support_call    SMALLINT NOT NULL,
    late_payment    SMALLINT NOT NULL,

    CONSTRAINT fk_activity_customer
        FOREIGN KEY (customer_id)
        REFERENCES raw.customers (customer_id),

    CONSTRAINT chk_activity_usage
        CHECK (usage_minutes >= 0),

    CONSTRAINT chk_activity_data
        CHECK (data_gb >= 0),

    CONSTRAINT chk_activity_support
        CHECK (support_call IN (0, 1)),

    CONSTRAINT chk_activity_payment
        CHECK (late_payment IN (0, 1))
);


-- =========================================================
-- Real-time customer activity events
-- =========================================================

CREATE TABLE IF NOT EXISTS raw.live_events (
    event_id        VARCHAR(100) PRIMARY KEY,
    customer_id     INTEGER NOT NULL,
    event_type      VARCHAR(30) NOT NULL,
    usage_minutes   DOUBLE PRECISION,
    data_gb         DOUBLE PRECISION,
    created_at      TIMESTAMPTZ NOT NULL,

    CONSTRAINT fk_live_events_customer
        FOREIGN KEY (customer_id)
        REFERENCES raw.customers (customer_id),

    CONSTRAINT chk_live_event_type
        CHECK (event_type IN ('usage', 'support', 'late_payment')),

    CONSTRAINT chk_live_usage
        CHECK (usage_minutes IS NULL OR usage_minutes >= 0),

    CONSTRAINT chk_live_data
        CHECK (data_gb IS NULL OR data_gb >= 0)
);




-- =========================================================
-- 3. ANALYTICS SCHEMA
-- Gold features are managed by dbt.
-- dbt will create analytics.customer_churn_features.
-- =========================================================


-- =========================================================
-- 4. SERVING SCHEMA
-- Latest customer churn predictions
-- =========================================================



CREATE TABLE IF NOT EXISTS serving.predictions (
    customer_id         INTEGER PRIMARY KEY,
    churn_probability   DOUBLE PRECISION NOT NULL,
    risk_level          VARCHAR(10) NOT NULL,
    model_version       VARCHAR(100) NOT NULL,
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT fk_predictions_customer
        FOREIGN KEY (customer_id)
        REFERENCES raw.customers (customer_id),

    CONSTRAINT chk_prediction_probability
        CHECK (churn_probability BETWEEN 0 AND 1),

    CONSTRAINT chk_prediction_risk
        CHECK (risk_level IN ('Low', 'Medium', 'High'))
);


-- =========================================================
-- 5. Indexes
-- =========================================================

CREATE INDEX IF NOT EXISTS idx_daily_activity_customer_date
    ON raw.daily_activity (customer_id, activity_date);

CREATE INDEX IF NOT EXISTS idx_live_events_customer_created
    ON raw.live_events (customer_id, created_at);

CREATE INDEX IF NOT EXISTS idx_predictions_updated_at
    ON serving.predictions (updated_at DESC);










