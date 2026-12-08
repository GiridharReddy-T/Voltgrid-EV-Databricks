-- 1. Medallion, Quarantine & Control Schemas
CREATE SCHEMA IF NOT EXISTS IDENTIFIER(:catalog || '.control');
CREATE SCHEMA IF NOT EXISTS IDENTIFIER(:catalog || '.raw');
CREATE SCHEMA IF NOT EXISTS IDENTIFIER(:catalog || '.bronze');
CREATE SCHEMA IF NOT EXISTS IDENTIFIER(:catalog || '.silver');
CREATE SCHEMA IF NOT EXISTS IDENTIFIER(:catalog || '.quarantine');
CREATE SCHEMA IF NOT EXISTS IDENTIFIER(:catalog || '.gold');

-- 2. Managed Volumes (separate Raw Landing from Auto Loader Checkpoints)
CREATE VOLUME IF NOT EXISTS IDENTIFIER(:catalog || '.raw.landing');
CREATE VOLUME IF NOT EXISTS IDENTIFIER(:catalog || '.control.checkpoints');

-- 3. Transactional Watermark Control Table (1 row per entity, updated via MERGE)
CREATE TABLE IF NOT EXISTS IDENTIFIER(:catalog || '.control.watermark_log') (
    entity           STRING    NOT NULL,
    watermark_value  STRING    NOT NULL,
    lookback_minutes INT       NOT NULL,
    run_id           STRING    NOT NULL,
    updated_at       TIMESTAMP NOT NULL,
    CONSTRAINT pk_watermark PRIMARY KEY (entity)
) USING DELTA;

-- 4. Enterprise Pipeline Run Audit Table (append-only telemetry)
CREATE TABLE IF NOT EXISTS IDENTIFIER(:catalog || '.control.run_audit') (
    run_id         STRING    NOT NULL,
    layer          STRING    NOT NULL,
    entity         STRING    NOT NULL,
    load_type      STRING,
    status         STRING    NOT NULL,
    rows_processed BIGINT,
    rows_rejected  BIGINT,
    duration_sec   DOUBLE,
    error_message  STRING,
    finished_at    TIMESTAMP NOT NULL
) USING DELTA
CLUSTER BY (layer, entity);