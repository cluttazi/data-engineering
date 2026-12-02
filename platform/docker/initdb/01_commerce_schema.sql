-- Operational schema of the simulated e-commerce source system.
--
-- In a production deployment this database is the Debezium capture target:
-- wal_level=logical is set in docker-compose, and a Debezium Postgres
-- connector would publish row-level changes from these tables to Kafka.
-- The CDC simulator in ingestion/cdc_simulator emits envelopes with the
-- same shape a connector on this schema would produce, so the downstream
-- pipelines are exercised against realistic payloads either way.

CREATE SCHEMA IF NOT EXISTS commerce;

CREATE TABLE commerce.customers (
    customer_id   TEXT PRIMARY KEY,
    full_name     TEXT        NOT NULL,
    email         TEXT        NOT NULL,
    phone         TEXT,
    address       TEXT,
    segment       TEXT        NOT NULL, -- consumer | business | enterprise
    loyalty_tier  TEXT        NOT NULL, -- standard | plus | vip
    created_at    TIMESTAMPTZ NOT NULL,
    updated_at    TIMESTAMPTZ NOT NULL
);

CREATE TABLE commerce.subscriptions (
    subscription_id TEXT PRIMARY KEY,
    customer_id     TEXT        NOT NULL REFERENCES commerce.customers (customer_id),
    plan            TEXT        NOT NULL, -- basic | standard | premium
    currency        TEXT        NOT NULL, -- ISO 4217
    store_credit    NUMERIC(18, 2) NOT NULL,
    status          TEXT        NOT NULL, -- active | paused | cancelled
    started_at      TIMESTAMPTZ NOT NULL,
    updated_at      TIMESTAMPTZ NOT NULL
);

CREATE TABLE commerce.orders (
    order_id        TEXT PRIMARY KEY,
    subscription_id TEXT        NOT NULL REFERENCES commerce.subscriptions (subscription_id),
    amount          NUMERIC(18, 2) NOT NULL,
    currency        TEXT        NOT NULL,
    order_type      TEXT        NOT NULL, -- purchase | renewal | add_on | shipping_fee | refund
    ship_to_city    TEXT,
    channel         TEXT        NOT NULL, -- store | marketplace | web | mobile_app
    status          TEXT        NOT NULL, -- completed | pending | cancelled
    ordered_at      TIMESTAMPTZ NOT NULL
);

CREATE TABLE commerce.return_requests (
    return_id      TEXT PRIMARY KEY,
    customer_id    TEXT        NOT NULL REFERENCES commerce.customers (customer_id),
    reason         TEXT        NOT NULL, -- damaged | wrong_item | not_as_described | changed_mind
    amount         NUMERIC(18, 2) NOT NULL,
    item_count     INTEGER     NOT NULL,
    status         TEXT        NOT NULL, -- submitted | under_review | approved | rejected
    fraud_score    INTEGER,
    submitted_at   TIMESTAMPTZ NOT NULL,
    updated_at     TIMESTAMPTZ NOT NULL
);

-- Publication a real Debezium connector would use.
CREATE PUBLICATION commerce_cdc FOR TABLES IN SCHEMA commerce;
