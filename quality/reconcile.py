"""Ticket #8: Cross-layer Bronze -> Silver -> Gold reconciliation & control.run_audit logger."""
from __future__ import annotations

import argparse
from dataclasses import dataclass
from datetime import datetime, timezone
import time
from typing import Any


@dataclass(frozen=True)
class CheckResult:
    entity: str
    passed: bool
    rows_processed: int
    rows_rejected: int
    detail: str


def evaluate_checks(m: dict[str, Any]) -> list[CheckResult]:
    """Pure reconciliation rules — unit-tested locally without Spark."""
    results: list[CheckResult] = []

    # 1. Sessions 1:1 parity across Silver -> Enriched -> Gold Fact + 0 unmatched joins
    sess_parity = (
        m["silver_sessions"] > 0
        and m["silver_sessions"] == m["silver_sessions_enriched"] == m["gold_fact_sessions"]
        and m["enriched_null_station"] == 0
        and m["enriched_null_tariff"] == 0
        and round(float(m["max_cost_variance_aud"]), 4) <= 0.01
    )
    results.append(
        CheckResult(
            entity="sessions",
            passed=sess_parity,
            rows_processed=int(m["gold_fact_sessions"]),
            rows_rejected=int(m["quarantine_sessions_dq"]),
            detail=(
                f"silver={m['silver_sessions']}, enriched={m['silver_sessions_enriched']}, "
                f"gold={m['gold_fact_sessions']}, null_st={m['enriched_null_station']}, "
                f"null_trf={m['enriched_null_tariff']}, max_var={m['max_cost_variance_aud']}"
            ),
        )
    )

    # 2. Payments 1:1 parity across Silver -> Enriched -> Gold Fact
    pay_parity = (
        m["silver_payments"] > 0
        and m["silver_payments"] == m["silver_payments_enriched"] == m["gold_fact_payments"]
    )
    results.append(
        CheckResult(
            entity="payments",
            passed=pay_parity,
            rows_processed=int(m["gold_fact_payments"]),
            rows_rejected=int(m["quarantine_payments_dq"]),
            detail=(
                f"silver={m['silver_payments']}, enriched={m['silver_payments_enriched']}, "
                f"gold={m['gold_fact_payments']}, dq_rejected={m['quarantine_payments_dq']}"
            ),
        )
    )

    # 3. Revenue parity (anti-chasm-trap check between fact & daily KPI mart)
    rev_diff = abs(float(m["fact_billed_aud"]) - float(m["mart_billed_aud"]))
    results.append(
        CheckResult(
            entity="revenue_aud",
            passed=float(m["fact_billed_aud"]) > 0 and rev_diff <= 0.01,
            rows_processed=int(m["gold_mart_rows"]),
            rows_rejected=0,
            detail=(
                f"fact_aud={m['fact_billed_aud']}, mart_aud={m['mart_billed_aud']}, "
                f"diff={rev_diff:.4f}"
            ),
        )
    )

    # 4. Star Schema Referential Integrity & Late/Guest Fallback Members
    ri_ok = (
        m["fact_unknown_customer"] == m["fact_guest_sessions"]
        and m["fact_unknown_partner"] == 0
        and m["dup_active_customers"] == 0
        and m["dup_active_stations"] == 0
    )
    results.append(
        CheckResult(
            entity="star_schema_integrity",
            passed=ri_ok,
            rows_processed=int(m["gold_fact_sessions"]),
            rows_rejected=0,
            detail=(
                f"unknown_cust={m['fact_unknown_customer']}/guest={m['fact_guest_sessions']}, "
                f"unknown_prt={m['fact_unknown_partner']}, "
                f"dup_cust={m['dup_active_customers']}, dup_stn={m['dup_active_stations']}"
            ),
        )
    )

    # 5. FX continuity & Partner snapshot closure (PRT-04)
    pub_ok = m["fx_daily_nulls"] == 0 and m["prt04_closed_rows"] == 1
    results.append(
        CheckResult(
            entity="fx_and_partners",
            passed=pub_ok,
            rows_processed=int(m["fx_daily_rows"]),
            rows_rejected=0,
            detail=f"fx_days={m['fx_daily_rows']}, fx_nulls={m['fx_daily_nulls']}, prt04_closed={m['prt04_closed_rows']}",
        )
    )

    return results


def fetch_metrics(spark: Any, catalog: str) -> dict[str, Any]:
    """Query UC Silver, Quarantine, and Gold metrics via Spark SQL."""
    row = spark.sql(
        f"""
        SELECT
          (SELECT COUNT(*) FROM {catalog}.silver.sessions)                       AS silver_sessions,
          (SELECT COUNT(*) FROM {catalog}.silver.sessions_enriched)              AS silver_sessions_enriched,
          (SELECT COUNT(*) FROM {catalog}.gold.fact_charging_sessions)           AS gold_fact_sessions,
          (SELECT COUNT(*) FROM {catalog}.quarantine.sessions_dq)                AS quarantine_sessions_dq,
          (SELECT SUM(CASE WHEN station_power_kw_at_start IS NULL THEN 1 ELSE 0 END)
             FROM {catalog}.silver.sessions_enriched)                            AS enriched_null_station,
          (SELECT SUM(CASE WHEN tariff_id IS NULL THEN 1 ELSE 0 END)
             FROM {catalog}.silver.sessions_enriched)                            AS enriched_null_tariff,
          (SELECT COALESCE(MAX(ABS(cost_variance_aud)), 0.0)
             FROM {catalog}.silver.sessions_enriched)                            AS max_cost_variance_aud,

          (SELECT COUNT(*) FROM {catalog}.silver.payments)                       AS silver_payments,
          (SELECT COUNT(*) FROM {catalog}.silver.payments_enriched)              AS silver_payments_enriched,
          (SELECT COUNT(*) FROM {catalog}.gold.fact_payments)                    AS gold_fact_payments,
          (SELECT COUNT(*) FROM {catalog}.quarantine.payments_dq)                AS quarantine_payments_dq,

          (SELECT CAST(COALESCE(SUM(cost_aud), 0.0) AS DOUBLE)
             FROM {catalog}.gold.fact_charging_sessions)                         AS fact_billed_aud,
          (SELECT CAST(COALESCE(SUM(total_billed_aud), 0.0) AS DOUBLE)
             FROM {catalog}.gold.mart_daily_station_kpis)                        AS mart_billed_aud,
          (SELECT COUNT(*) FROM {catalog}.gold.mart_daily_station_kpis)          AS gold_mart_rows,

          (SELECT SUM(CASE WHEN customer_sk = -1 THEN 1 ELSE 0 END)
             FROM {catalog}.gold.fact_charging_sessions)                         AS fact_unknown_customer,
          (SELECT SUM(CASE WHEN is_guest_session THEN 1 ELSE 0 END)
             FROM {catalog}.gold.fact_charging_sessions)                         AS fact_guest_sessions,
          (SELECT SUM(CASE WHEN partner_sk = -1 THEN 1 ELSE 0 END)
             FROM {catalog}.gold.fact_charging_sessions)                         AS fact_unknown_partner,
          (SELECT COUNT(*) FROM (
             SELECT customer_id FROM {catalog}.gold.dim_customer
             WHERE is_current = TRUE AND customer_id <> 'UNKNOWN'
             GROUP BY customer_id HAVING COUNT(*) > 1
          ))                                                                     AS dup_active_customers,
          (SELECT COUNT(*) FROM (
             SELECT station_id FROM {catalog}.gold.dim_station
             WHERE is_current = TRUE AND station_id <> 'UNKNOWN'
             GROUP BY station_id HAVING COUNT(*) > 1
          ))                                                                     AS dup_active_stations,

          (SELECT COUNT(*) FROM {catalog}.silver.fx_daily)                       AS fx_daily_rows,
          (SELECT SUM(CASE WHEN aud_to_usd_rate IS NULL OR aud_to_inr_rate IS NULL THEN 1 ELSE 0 END)
             FROM {catalog}.silver.fx_daily)                                     AS fx_daily_nulls,
          (SELECT COUNT(*) FROM {catalog}.gold.dim_partner
             WHERE partner_id = 'PRT-04' AND is_current = FALSE)                 AS prt04_closed_rows
        """
    ).collect()[0]
    return row.asDict()


def write_audit_rows(
    spark: Any, catalog: str, run_id: str, results: list[CheckResult], duration_sec: float
) -> None:
    """Append reconciliation outcomes into <catalog>.control.run_audit."""
    from pyspark.sql.types import (
        DoubleType,
        LongType,
        StringType,
        StructField,
        StructType,
        TimestampType,
    )

    schema = StructType(
        [
            StructField("run_id", StringType(), False),
            StructField("layer", StringType(), False),
            StructField("entity", StringType(), False),
            StructField("load_type", StringType(), True),
            StructField("status", StringType(), False),
            StructField("rows_processed", LongType(), True),
            StructField("rows_rejected", LongType(), True),
            StructField("duration_sec", DoubleType(), True),
            StructField("error_message", StringType(), True),
            StructField("finished_at", TimestampType(), False),
        ]
    )
    now = datetime.now(timezone.utc)
    records = [
        (
            run_id,
            "reconcile",
            r.entity,
            "full_audit",
            "PASSED" if r.passed else "FAILED",
            r.rows_processed,
            r.rows_rejected,
            round(duration_sec, 3),
            None if r.passed else r.detail,
            now,
        )
        for r in results
    ]
    spark.createDataFrame(records, schema=schema).write.mode("append").saveAsTable(
        f"{catalog}.control.run_audit"
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="VoltGrid Medallion Reconciliation Gate")
    parser.add_argument("--catalog", default="voltgrid_dev")
    parser.add_argument("--run-id", default=f"manual-{int(time.time())}")
    args = parser.parse_args()

    from pyspark.sql import SparkSession

    t0 = time.monotonic()
    spark = SparkSession.builder.getOrCreate()
    metrics = fetch_metrics(spark, args.catalog)
    results = evaluate_checks(metrics)
    elapsed = time.monotonic() - t0
    write_audit_rows(spark, args.catalog, args.run_id, results, elapsed)

    for r in results:
        tag = "PASS" if r.passed else "FAIL"
        print(f"[{tag}] {r.entity}: {r.detail}")

    failures = [r for r in results if not r.passed]
    if failures:
        raise RuntimeError(
            "Reconciliation failed: " + "; ".join(f"{f.entity} ({f.detail})" for f in failures)
        )


if __name__ == "__main__":
    main()