"""Ticket #10 (Phase 2): OCPP nested JSON + XML parsing, AUTO CDC dedup & Charger Reliability Mart."""
from pyspark import pipelines as dp
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

spark = SparkSession.getActiveSession()
CATALOG = spark.conf.get("voltgrid.catalog", "voltgrid_dev")

OCPP_PAYLOAD_SCHEMA = (
    "STRUCT<"
    "status: STRING, "
    "error_code: STRING, "
    "vendor_error_code: STRING, "
    "telemetry: ARRAY<STRUCT<measurand: STRING, value: DOUBLE, unit: STRING>>"
    ">"
)


def _parse_utc(col_name: str):
    c = F.nullif(F.trim(F.col(col_name)), F.lit(""))
    return F.coalesce(
        F.to_timestamp(c, "yyyy-MM-dd'T'HH:mm:ssXXX"),
        F.to_timestamp(c),
    )


# 1. OCPP Conformance + Telemetry Array Flattening + DQ Quarantine
@dp.temporary_view(name="_v_ocpp_flagged")
def _v_ocpp_flagged() -> DataFrame:
    df = (
        dp.read_stream(f"{CATALOG}.bronze.ocpp_events")
        .filter(F.col("_rescued_data").isNull())
        .withColumn("p", F.from_json(F.col("payload"), OCPP_PAYLOAD_SCHEMA))
        .select(
            F.nullif(F.trim("event_id"), F.lit("")).alias("event_id"),
            F.upper(F.trim("station_id")).alias("station_id"),
            F.upper(F.trim("connector_id")).alias("connector_id"),
            F.trim("ocpp_action").alias("ocpp_action"),
            _parse_utc("event_ts").alias("event_ts"),
            F.coalesce(F.nullif(F.trim("firmware_version"), F.lit("")), F.lit("unknown")).alias(
                "firmware_version"
            ),
            F.col("p.status").alias("charger_status"),
            F.col("p.error_code").alias("error_code"),
            F.col("p.vendor_error_code").alias("vendor_error_code"),
            F.expr(
                "try_element_at(transform(filter(p.telemetry, x -> x.measurand = 'Power.Active.Import'), x -> x.value), 1)"
            ).alias("active_power_kw"),
            F.expr(
                "try_element_at(transform(filter(p.telemetry, x -> x.measurand = 'Temperature'), x -> x.value), 1)"
            ).alias("charger_temp_c"),
            F.col("ingest_date"),
        )
    )
    reasons = [
        F.when(F.col("event_id").isNull(), F.lit("missing_event_id")),
        F.when(F.col("event_ts").isNull(), F.lit("invalid_or_corrupt_event_ts")),
        F.when(F.col("charger_status").isNull(), F.lit("corrupt_or_missing_payload")),
    ]
    return df.withColumn("_dq_reasons", F.array_compact(F.array(*reasons))).withColumn(
        "rejection_reason",
        F.when(F.size("_dq_reasons") > 0, F.concat_ws("; ", "_dq_reasons")),
    )


@dp.table(
    name=f"{CATALOG}.quarantine.ocpp_events_dq",
    comment="Malformed or incomplete OCPP JSON events routed from Silver conformance",
    table_properties={"quality": "quarantine"},
)
def quarantine_ocpp_events_dq() -> DataFrame:
    return (
        dp.read_stream("_v_ocpp_flagged")
        .filter(F.col("rejection_reason").isNotNull())
        .drop("_dq_reasons")
        .withColumn("_quarantined_at", F.current_timestamp())
    )


@dp.temporary_view(name="v_ocpp_events_conformed")
def v_ocpp_events_conformed() -> DataFrame:
    return (
        dp.read_stream("_v_ocpp_flagged")
        .filter(F.col("rejection_reason").isNull())
        .drop("_dq_reasons", "rejection_reason")
    )


dp.create_streaming_table(
    name=f"{CATALOG}.silver.ocpp_events",
    comment="Silver SCD1 deduplicated OCPP fault & telemetry events via AUTO CDC",
    table_properties={"quality": "silver"},
)
dp.create_auto_cdc_flow(
    target=f"{CATALOG}.silver.ocpp_events",
    source="v_ocpp_events_conformed",
    keys=["event_id"],
    sequence_by=F.col("event_ts"),
    stored_as_scd_type=1,
)


# 2. Station Audit XML Conformance + AUTO CDC SCD1
@dp.temporary_view(name="v_station_audit_logs_conformed")
def v_station_audit_logs_conformed() -> DataFrame:
    fw_xml = F.concat(F.lit("<firmware>"), F.col("firmware"), F.lit("</firmware>"))
    return (
        dp.read_stream(f"{CATALOG}.bronze.station_audit_logs")
        .filter(F.col("_rescued_data").isNull() & F.col("attr_event_id").isNotNull())
        .select(
            F.trim("attr_event_id").alias("audit_event_id"),
            F.upper(F.trim("attr_severity")).alias("severity"),
            F.upper(F.trim("station_id")).alias("station_id"),
            _parse_utc("audited_at").alias("audited_at"),
            F.upper(F.trim("inspector_id")).alias("inspector_id"),
            F.nullif(F.xpath_string(fw_xml, F.lit("/firmware/current")), F.lit("")).alias(
                "firmware_current"
            ),
            F.nullif(F.xpath_string(fw_xml, F.lit("/firmware/target")), F.lit("")).alias(
                "firmware_target"
            ),
            (F.lower(F.trim("checklist_passed")) == "true").alias("checklist_passed"),
            F.trim("notes").alias("notes"),
            F.col("ingest_date"),
        )
    )


dp.create_streaming_table(
    name=f"{CATALOG}.silver.station_audit_logs",
    comment="Silver SCD1 deduplicated Station XML audit events via AUTO CDC",
    table_properties={"quality": "silver"},
)
dp.create_auto_cdc_flow(
    target=f"{CATALOG}.silver.station_audit_logs",
    source="v_station_audit_logs_conformed",
    keys=["audit_event_id"],
    sequence_by=F.col("audited_at"),
    stored_as_scd_type=1,
)


# 3. Gold Charger Reliability & Fault Impact Mart (Nov 1-5 IoT + Audit + Session/Payment Correlation)
@dp.table(
    name=f"{CATALOG}.gold.mart_charger_reliability",
    comment="Station reliability mart correlating OCPP faults, XML audits, and session revenue",
    table_properties={"quality": "gold"},
)
def gold_mart_charger_reliability() -> DataFrame:
    stn = (
        dp.read(f"{CATALOG}.silver.stations")
        .filter(F.col("__END_AT").isNull())
        .select("station_id", "name", "state_code", "city", "max_power_kw", "num_connectors")
    )

    ocpp = (
        dp.read(f"{CATALOG}.silver.ocpp_events")
        .withColumn("is_fault", F.col("charger_status").isin("Faulted", "Unavailable"))
        .groupBy("station_id")
        .agg(
            F.count("*").alias("total_ocpp_events"),
            F.sum(F.when(F.col("is_fault"), 1).otherwise(0)).alias("fault_events"),
            F.sum(F.when(F.col("error_code") == "HighTemperature", 1).otherwise(0)).alias(
                "thermal_faults"
            ),
            F.sum(F.when(F.col("error_code") == "OverCurrentFailure", 1).otherwise(0)).alias(
                "overcurrent_faults"
            ),
            F.round(F.max("charger_temp_c"), 1).alias("peak_charger_temp_c"),
            F.round(
                F.avg(F.when(F.col("charger_status") == "Charging", F.col("active_power_kw"))), 1
            ).alias("avg_charging_power_kw"),
            F.max("firmware_version").alias("latest_ocpp_firmware"),
        )
    )

    audits = (
        dp.read(f"{CATALOG}.silver.station_audit_logs")
        .groupBy("station_id")
        .agg(
            F.count("*").alias("total_audits"),
            F.sum(F.when(F.col("severity") == "CRITICAL", 1).otherwise(0)).alias("critical_audits"),
            F.sum(F.when(~F.col("checklist_passed"), 1).otherwise(0)).alias("failed_checklists"),
            F.max("firmware_target").alias("target_audit_firmware"),
        )
    )

    sess = (
        dp.read(f"{CATALOG}.silver.sessions_enriched")
        .filter(F.col("ingest_date").between("2026-11-01", "2026-11-05"))
        .groupBy("station_id")
        .agg(
            F.count("*").alias("nov1_5_sessions"),
            F.sum(F.when(F.col("status") == "stopped_early", 1).otherwise(0)).alias(
                "stopped_early_sessions"
            ),
            F.sum("cost_aud").alias("nov1_5_billed_aud"),
        )
    )

    return (
        stn.join(ocpp, on="station_id", how="left")
        .join(audits, on="station_id", how="left")
        .join(sess, on="station_id", how="left")
        .withColumn(
            "fault_rate_pct",
            F.round(F.col("fault_events") * 100.0 / F.nullif(F.col("total_ocpp_events"), F.lit(0)), 2),
        )
    )