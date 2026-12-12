-- Ticket #7B: Gold Facts & Executive Daily Station KPI Mart

-- 1. Charging Sessions Fact (Grain: 1 row per clean charging session)
CREATE OR REPLACE TABLE IDENTIFIER(:catalog || '.gold.fact_charging_sessions')
USING DELTA
CLUSTER BY (session_date_key, station_sk)
AS
WITH partner_latest AS (
  SELECT
    partner_sk,
    partner_id,
    ROW_NUMBER() OVER (PARTITION BY partner_id ORDER BY effective_to DESC) AS _rn
  FROM IDENTIFIER(:catalog || '.gold.dim_partner')
  WHERE partner_id <> 'UNKNOWN'
)
SELECT
  s.session_id,
  CAST(date_format(s.session_date_utc, 'yyyyMMdd') AS INT) AS session_date_key,
  COALESCE(c.customer_sk, CAST(-1 AS BIGINT))              AS customer_sk,
  COALESCE(st.station_sk, CAST(-1 AS BIGINT))              AS station_sk,
  COALESCE(p_pit.partner_sk, p_last.partner_sk, CAST(-1 AS BIGINT)) AS partner_sk,
  COALESCE(v.vehicle_sk, CAST(-1 AS BIGINT))               AS vehicle_sk,
  COALESCE(t.tariff_sk, CAST(-1 AS BIGINT))                AS tariff_sk,
  s.connector_id,
  s.started_at,
  s.ended_at,
  s.duration_minutes,
  s.kwh_delivered,
  s.cost_aud,
  CAST(s.expected_cost_aud AS DECIMAL(12,2))               AS expected_cost_aud,
  CAST(s.cost_variance_aud AS DECIMAL(12,2))               AS cost_variance_aud,
  s.cost_usd,
  s.cost_inr,
  s.reported_currency,
  s.is_currency_mislabeled,
  (s.customer_id IS NULL)                                  AS is_guest_session,
  (s.vehicle_id IS NOT NULL AND v.vehicle_sk IS NULL)      AS is_inferred_vehicle,
  (p_pit.partner_sk IS NOT NULL)                           AS is_partner_active_at_session,
  s.temperature_2m_c,
  s.precipitation_mm,
  s.is_public_holiday,
  s.holiday_name,
  s.status,
  s.updated_at
FROM IDENTIFIER(:catalog || '.silver.sessions_enriched') s
LEFT JOIN IDENTIFIER(:catalog || '.gold.dim_station') st
  ON s.station_id = st.station_id
  AND s.started_at >= st.effective_from
  AND s.started_at <  st.effective_to
LEFT JOIN IDENTIFIER(:catalog || '.gold.dim_customer') c
  ON s.customer_id = c.customer_id
  AND s.started_at >= c.effective_from
  AND s.started_at <  c.effective_to
LEFT JOIN IDENTIFIER(:catalog || '.gold.dim_vehicle') v
  ON s.vehicle_id = v.vehicle_id
LEFT JOIN IDENTIFIER(:catalog || '.gold.dim_tariff') t
  ON s.tariff_id = t.tariff_id
LEFT JOIN IDENTIFIER(:catalog || '.gold.dim_partner') p_pit
  ON s.partner_id = p_pit.partner_id
  AND s.session_date_utc >= p_pit.effective_from
  AND s.session_date_utc <  p_pit.effective_to
LEFT JOIN partner_latest p_last
  ON s.partner_id = p_last.partner_id
  AND p_last._rn = 1;


-- 2. Payments Fact (Grain: 1 row per payment attempt)
CREATE OR REPLACE TABLE IDENTIFIER(:catalog || '.gold.fact_payments')
USING DELTA
CLUSTER BY (payment_date_key, station_sk)
AS
SELECT
  p.payment_id,
  p.session_id,
  CAST(date_format(CAST(p.updated_at AS DATE), 'yyyyMMdd') AS INT)         AS payment_date_key,
  CAST(date_format(CAST(p.session_started_at AS DATE), 'yyyyMMdd') AS INT) AS session_date_key,
  COALESCE(c.customer_sk, CAST(-1 AS BIGINT))                              AS customer_sk,
  COALESCE(st.station_sk, CAST(-1 AS BIGINT))                              AS station_sk,
  p.amount_aud,
  p.payment_method,
  p.status,
  (p.status = 'settled')                                                   AS is_settled,
  p.is_customer_backfilled,
  p.is_orphan_session_ref,
  p.updated_at
FROM IDENTIFIER(:catalog || '.silver.payments_enriched') p
LEFT JOIN IDENTIFIER(:catalog || '.gold.dim_customer') c
  ON p.customer_id = c.customer_id
  AND COALESCE(p.session_started_at, p.updated_at) >= c.effective_from
  AND COALESCE(p.session_started_at, p.updated_at) <  c.effective_to
LEFT JOIN IDENTIFIER(:catalog || '.gold.dim_station') st
  ON p.station_id = st.station_id
  AND COALESCE(p.session_started_at, p.updated_at) >= st.effective_from
  AND COALESCE(p.session_started_at, p.updated_at) <  st.effective_to;


-- 3. Executive Daily Station KPI Mart (Anti-fan-out pre-aggregation per date & station_id)
CREATE OR REPLACE TABLE IDENTIFIER(:catalog || '.gold.mart_daily_station_kpis')
USING DELTA
CLUSTER BY (kpi_date, state_code)
AS
WITH sess_agg AS (
  SELECT
    f.session_date_key,
    st.station_id,
    COUNT(*)                                                  AS total_sessions,
    SUM(CASE WHEN f.is_guest_session THEN 1 ELSE 0 END)       AS guest_sessions,
    ROUND(SUM(f.kwh_delivered), 2)                            AS total_kwh_delivered,
    SUM(f.cost_aud)                                           AS total_billed_aud,
    SUM(f.expected_cost_aud)                                  AS total_expected_aud,
    SUM(f.cost_variance_aud)                                  AS total_cost_variance_aud,
    SUM(f.cost_usd)                                           AS total_billed_usd,
    ROUND(AVG(f.duration_minutes), 2)                         AS avg_duration_minutes,
    ROUND(AVG(f.temperature_2m_c), 1)                         AS avg_temp_c,
    ROUND(SUM(COALESCE(f.precipitation_mm, 0.0)), 2)          AS total_precip_mm,
    MAX(f.is_public_holiday)                                  AS is_public_holiday
  FROM IDENTIFIER(:catalog || '.gold.fact_charging_sessions') f
  JOIN IDENTIFIER(:catalog || '.gold.dim_station') st
    ON f.station_sk = st.station_sk
  GROUP BY f.session_date_key, st.station_id
),
pay_agg AS (
  SELECT
    COALESCE(fp.session_date_key, fp.payment_date_key)        AS kpi_date_key,
    st.station_id,
    SUM(CASE WHEN fp.is_settled THEN fp.amount_aud ELSE 0 END) AS settled_payments_aud,
    SUM(CASE WHEN NOT fp.is_settled THEN 1 ELSE 0 END)         AS failed_payment_attempts
  FROM IDENTIFIER(:catalog || '.gold.fact_payments') fp
  JOIN IDENTIFIER(:catalog || '.gold.dim_station') st
    ON fp.station_sk = st.station_sk
  GROUP BY COALESCE(fp.session_date_key, fp.payment_date_key), st.station_id
),
station_current AS (
  SELECT DISTINCT station_id, name, state_code, city, partner_id, max_power_kw
  FROM IDENTIFIER(:catalog || '.gold.dim_station')
  WHERE is_current = TRUE AND station_id <> 'UNKNOWN'
)
SELECT
  d.full_date                                  AS kpi_date,
  sc.station_id,
  sc.name                                      AS station_name,
  sc.state_code,
  sc.city,
  sc.partner_id,
  sc.max_power_kw                              AS current_power_kw,
  sa.total_sessions,
  sa.guest_sessions,
  sa.total_kwh_delivered,
  sa.total_billed_aud,
  sa.total_expected_aud,
  sa.total_cost_variance_aud,
  sa.total_billed_usd,
  COALESCE(pa.settled_payments_aud, 0.00)      AS settled_payments_aud,
  COALESCE(pa.failed_payment_attempts, 0)      AS failed_payment_attempts,
  sa.avg_duration_minutes,
  sa.avg_temp_c,
  sa.total_precip_mm,
  sa.is_public_holiday
FROM sess_agg sa
JOIN IDENTIFIER(:catalog || '.gold.dim_date') d
  ON sa.session_date_key = d.date_key
JOIN station_current sc
  ON sa.station_id = sc.station_id
LEFT JOIN pay_agg pa
  ON sa.session_date_key = pa.kpi_date_key
  AND sa.station_id = pa.station_id;