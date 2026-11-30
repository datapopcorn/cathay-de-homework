-- Warehouse DDL Initialization (Raw landing & Operational audit tables)
-- Executed by the standalone `warehouse-init` service / init_warehouse.py.
-- Analytics models (staging & marts) are managed by dbt.

CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS ops;

-- Raw layer: lossless CSV rows stored as VARCHAR (1:1 with source CSV header)
-- so malformed values (e.g. invalid dates, missing amounts) are preserved for dbt staging.
-- System ingestion metadata columns are placed last.
CREATE TABLE IF NOT EXISTS raw.transactions (
    transaction_id VARCHAR,
    customer_id VARCHAR,
    transaction_time VARCHAR,
    amount VARCHAR,
    status VARCHAR,
    currency VARCHAR,
    batch_date DATE NOT NULL,
    source_file VARCHAR NOT NULL,
    source_row_num INTEGER NOT NULL,
    raw_payload VARCHAR NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL
);

-- Operational audit log: records every batch execution attempt (both SUCCESS and FAILED).
CREATE TABLE IF NOT EXISTS ops.pipeline_runs (
    run_id VARCHAR NOT NULL,
    batch_date DATE NOT NULL,
    try_number INTEGER NOT NULL DEFAULT 1,
    execution_mode VARCHAR NOT NULL,
    status VARCHAR NOT NULL,
    source_file VARCHAR NOT NULL,
    file_size_bytes BIGINT,
    schema_columns VARCHAR,
    schema_drift_detected BOOLEAN DEFAULT FALSE,
    raw_row_count INTEGER DEFAULT 0,
    valid_row_count INTEGER DEFAULT 0,
    quarantined_row_count INTEGER DEFAULT 0,
    recalculated_dates VARCHAR,
    started_at TIMESTAMPTZ NOT NULL,
    finished_at TIMESTAMPTZ NOT NULL,
    duration_sec DOUBLE,
    error_code VARCHAR,
    error_message VARCHAR,
    PRIMARY KEY (run_id, batch_date, try_number)
);

-- Operational alerts table: persists ERROR and DQ WARNING alerts for traceability.
CREATE TABLE IF NOT EXISTS ops.pipeline_alerts (
    alert_id VARCHAR PRIMARY KEY,
    timestamp_utc8 VARCHAR NOT NULL,
    severity VARCHAR NOT NULL,
    event_type VARCHAR NOT NULL,
    dag_id VARCHAR,
    run_id VARCHAR,
    task_id VARCHAR,
    batch_date VARCHAR,
    try_number INTEGER,
    file_path VARCHAR,
    file_size_bytes BIGINT,
    message VARCHAR NOT NULL,
    details VARCHAR,
    log_url VARCHAR
);

