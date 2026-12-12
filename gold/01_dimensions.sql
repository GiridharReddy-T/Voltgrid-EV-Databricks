-- Ticket #7A: Kimball Star Schema Dimensions (with deterministic xxhash64 SKs and -1 Unknown members)

-- 1. Date Dimension (Continuous calendar spine Oct-Dec 2026)
CREATE OR REPLACE TABLE IDENTIFIER(:catalog || '.gold.dim_date')
USING DELTA
AS
WITH dates AS (
  SELECT explode(sequence(DATE '2026-10-01', DATE '2026-12-31', INTERVAL 1 DAY)) AS full_date
)
SELECT
  CAST(date_format(full_date, 'yyyyMMdd') AS INT) AS date_key,
  full_date,
  year(full_date)                                 AS year,
  quarter(full_date)                              AS quarter,
  month(full_date)                                AS month,
  date_format(full_date, 'MMMM')                  AS month_name,
  day(full_date)                                  AS day_of_month,
  dayofweek(full_date)                            AS day_of_week,
  date_format(full_date, 'EEEE')                  AS day_name,
  dayofweek(full_date) IN (1, 7)                  AS is_weekend
FROM dates;


-- 2. Partner Dimension (SCD2 Snapshot-backed)
CREATE OR REPLACE TABLE IDENTIFIER(:catalog || '.gold.dim_partner')
USING DELTA
AS
WITH ordered AS (
  SELECT
    partner_id,
    partner_name,
    country,
    revenue_share_pct,
    status,
    TO_DATE(__START_AT) AS raw_start_date,
    TO_DATE(__END_AT)   AS raw_end_date,
    ROW_NUMBER() OVER (PARTITION BY partner_id ORDER BY TO_DATE(__START_AT)) AS _rn
  FROM IDENTIFIER(:catalog || '.silver.partners')
),
prepared AS (
  SELECT
    partner_id,
    partner_name,
    country,
    revenue_share_pct,
    status,
    CASE WHEN _rn = 1 THEN DATE '1900-01-01' ELSE raw_start_date END AS effective_from,
    COALESCE(raw_end_date, DATE '9999-12-31')                        AS effective_to,
    (raw_end_date IS NULL)                                           AS is_current
  FROM ordered
)
SELECT
  xxhash64(partner_id, CAST(effective_from AS STRING)) AS partner_sk,
  partner_id,
  partner_name,
  country,
  revenue_share_pct,
  status,
  effective_from,
  effective_to,
  is_current
FROM prepared
UNION ALL
SELECT
  CAST(-1 AS BIGINT)           AS partner_sk,
  'UNKNOWN'                    AS partner_id,
  'Unknown Partner'            AS partner_name,
  'UNKNOWN'                    AS country,
  CAST(NULL AS DECIMAL(12,2))  AS revenue_share_pct,
  'unknown'                    AS status,
  DATE '1900-01-01'            AS effective_from,
  DATE '9999-12-31'            AS effective_to,
  TRUE                         AS is_current;


-- 3. Station Dimension (SCD2)
CREATE OR REPLACE TABLE IDENTIFIER(:catalog || '.gold.dim_station')
USING DELTA
AS
WITH ordered AS (
  SELECT
    station_id,
    partner_id,
    name,
    state_code,
    city,
    latitude,
    longitude,
    max_power_kw,
    num_connectors,
    status,
    __START_AT,
    __END_AT,
    ROW_NUMBER() OVER (PARTITION BY station_id ORDER BY __START_AT) AS _rn
  FROM IDENTIFIER(:catalog || '.silver.stations')
),
prepared AS (
  SELECT
    station_id,
    partner_id,
    name,
    state_code,
    city,
    latitude,
    longitude,
    max_power_kw,
    num_connectors,
    status,
    CASE WHEN _rn = 1 THEN TIMESTAMP '1900-01-01 00:00:00' ELSE __START_AT END AS effective_from,
    COALESCE(__END_AT, TIMESTAMP '9999-12-31 23:59:59')                        AS effective_to,
    (__END_AT IS NULL)                                                         AS is_current
  FROM ordered
)
SELECT
  xxhash64(station_id, CAST(effective_from AS STRING)) AS station_sk,
  station_id,
  partner_id,
  name,
  state_code,
  city,
  latitude,
  longitude,
  max_power_kw,
  num_connectors,
  status,
  effective_from,
  effective_to,
  is_current
FROM prepared
UNION ALL
SELECT
  CAST(-1 AS BIGINT)                  AS station_sk,
  'UNKNOWN'                           AS station_id,
  'UNKNOWN'                           AS partner_id,
  'Unknown Station'                   AS name,
  'UNK'                               AS state_code,
  'Unknown'                           AS city,
  CAST(NULL AS DOUBLE)                AS latitude,
  CAST(NULL AS DOUBLE)                AS longitude,
  CAST(NULL AS DOUBLE)                AS max_power_kw,
  CAST(NULL AS INT)                   AS num_connectors,
  'unknown'                           AS status,
  TIMESTAMP '1900-01-01 00:00:00'     AS effective_from,
  TIMESTAMP '9999-12-31 23:59:59'     AS effective_to,
  TRUE                                AS is_current;


-- 4. Customer Dimension (SCD2 + PII Masked/Hashed + Guest/Unknown -1 member)
CREATE OR REPLACE TABLE IDENTIFIER(:catalog || '.gold.dim_customer')
USING DELTA
AS
WITH ordered AS (
  SELECT
    customer_id,
    first_name,
    email_hash,
    phone_masked,
    loyalty_tier,
    signup_date,
    __START_AT,
    __END_AT,
    ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY __START_AT) AS _rn
  FROM IDENTIFIER(:catalog || '.silver.customers')
),
prepared AS (
  SELECT
    customer_id,
    first_name,
    email_hash,
    phone_masked,
    loyalty_tier,
    signup_date,
    CASE WHEN _rn = 1 THEN TIMESTAMP '1900-01-01 00:00:00' ELSE __START_AT END AS effective_from,
    COALESCE(__END_AT, TIMESTAMP '9999-12-31 23:59:59')                        AS effective_to,
    (__END_AT IS NULL)                                                         AS is_current
  FROM ordered
)
SELECT
  xxhash64(customer_id, CAST(effective_from AS STRING)) AS customer_sk,
  customer_id,
  first_name,
  email_hash,
  phone_masked,
  loyalty_tier,
  signup_date,
  effective_from,
  effective_to,
  is_current
FROM prepared
UNION ALL
SELECT
  CAST(-1 AS BIGINT)                  AS customer_sk,
  'UNKNOWN'                           AS customer_id,
  'Guest'                             AS first_name,
  CAST(NULL AS STRING)                AS email_hash,
  CAST(NULL AS STRING)                AS phone_masked,
  'guest'                             AS loyalty_tier,
  CAST(NULL AS DATE)                  AS signup_date,
  TIMESTAMP '1900-01-01 00:00:00'     AS effective_from,
  TIMESTAMP '9999-12-31 23:59:59'     AS effective_to,
  TRUE                                AS is_current;


-- 5. Vehicle Dimension (SCD1 Versioned Entities + Unknown -1 for Guest/Late Unregistered)
CREATE OR REPLACE TABLE IDENTIFIER(:catalog || '.gold.dim_vehicle')
USING DELTA
AS
SELECT
  xxhash64(vehicle_id) AS vehicle_sk,
  vehicle_id,
  customer_id,
  vehicle_reg_hash,
  vehicle_reg_masked,
  make,
  model,
  battery_kwh,
  connector_type,
  valid_from,
  valid_to,
  is_current
FROM IDENTIFIER(:catalog || '.silver.vehicles')
UNION ALL
SELECT
  CAST(-1 AS BIGINT)                  AS vehicle_sk,
  'UNKNOWN'                           AS vehicle_id,
  'UNKNOWN'                           AS customer_id,
  CAST(NULL AS STRING)                AS vehicle_reg_hash,
  CAST(NULL AS STRING)                AS vehicle_reg_masked,
  'Unknown'                           AS make,
  'Unknown'                           AS model,
  CAST(NULL AS DOUBLE)                AS battery_kwh,
  'UNKNOWN'                           AS connector_type,
  TIMESTAMP '1900-01-01 00:00:00'     AS valid_from,
  TIMESTAMP '9999-12-31 23:59:59'     AS valid_to,
  TRUE                                AS is_current;


-- 6. Tariff Dimension
CREATE OR REPLACE TABLE IDENTIFIER(:catalog || '.gold.dim_tariff')
USING DELTA
AS
WITH ordered AS (
  SELECT
    tariff_id,
    state_code,
    rate_per_kwh_aud,
    effective_from,
    effective_to,
    ROW_NUMBER() OVER (PARTITION BY state_code ORDER BY effective_from) AS _rn
  FROM IDENTIFIER(:catalog || '.silver.tariffs')
)
SELECT
  xxhash64(tariff_id) AS tariff_sk,
  tariff_id,
  state_code,
  rate_per_kwh_aud,
  CASE WHEN _rn = 1 THEN TIMESTAMP '1900-01-01 00:00:00' ELSE effective_from END AS effective_from,
  effective_to
FROM ordered
UNION ALL
SELECT
  CAST(-1 AS BIGINT)                  AS tariff_sk,
  'UNKNOWN'                           AS tariff_id,
  'UNK'                               AS state_code,
  CAST(NULL AS DECIMAL(12,4))         AS rate_per_kwh_aud,
  TIMESTAMP '1900-01-01 00:00:00'     AS effective_from,
  TIMESTAMP '9999-12-31 23:59:59'     AS effective_to;