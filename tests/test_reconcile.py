from quality.reconcile import evaluate_checks


def _healthy_metrics() -> dict:
    return {
        "silver_sessions": 3605,
        "silver_sessions_enriched": 3605,
        "gold_fact_sessions": 3605,
        "quarantine_sessions_dq": 44,
        "enriched_null_station": 0,
        "enriched_null_tariff": 0,
        "max_cost_variance_aud": 0.01,
        "silver_payments": 3701,
        "silver_payments_enriched": 3701,
        "gold_fact_payments": 3701,
        "quarantine_payments_dq": 18,
        "fact_billed_aud": 82731.32,
        "mart_billed_aud": 82731.32,
        "gold_mart_rows": 309,
        "fact_unknown_customer": 35,
        "fact_guest_sessions": 35,
        "fact_unknown_partner": 0,
        "dup_active_customers": 0,
        "dup_active_stations": 0,
        "fx_daily_rows": 32,
        "fx_daily_nulls": 0,
        "prt04_closed_rows": 1,
    }


def test_evaluate_checks_all_pass():
    results = evaluate_checks(_healthy_metrics())
    assert len(results) == 5
    assert all(r.passed for r in results)


def test_evaluate_checks_catches_revenue_drift():
    m = _healthy_metrics()
    m["mart_billed_aud"] = 82735.00
    by_entity = {r.entity: r for r in evaluate_checks(m)}
    assert by_entity["revenue_aud"].passed is False


def test_evaluate_checks_catches_late_customer_miss():
    m = _healthy_metrics()
    m["fact_unknown_customer"] = 36
    by_entity = {r.entity: r for r in evaluate_checks(m)}
    assert by_entity["star_schema_integrity"].passed is False
    
def test_evaluate_checks_handles_ieee754_one_cent():
    m = _healthy_metrics()
    m["max_cost_variance_aud"] = 0.010000000000001563
    by_entity = {r.entity: r for r in evaluate_checks(m)}
    assert by_entity["sessions"].passed is True