"""Ticket #9 (Phase 2): Auto Loader Bronze & Corrupt Quarantine for OCPP JSONL + Audit XML."""
from pyspark import pipelines as dp
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

spark = SparkSession.getActiveSession()
CATALOG = spark.conf.get("voltgrid.catalog", "voltgrid_dev")
PHASE2_ROOT = f"/Volumes/{CATALOG}/raw/landing/phase2"


def _add_audit_cols(df: DataFrame) -> DataFrame:
    return (
        df.withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn(
            "ingest_date",
            F.regexp_extract(F.col("_metadata.file_path"), r"ingest_date=([^/]+)", 1),
        )
    )


# 1. Real-Time Style OCPP Charger Telemetry & Fault Stream (Nested JSONL)
@dp.table(
    name=f"{CATALOG}.bronze.ocpp_events",
    comment="Bronze Auto Loader OCPP charger fault & telemetry stream (nested JSONL)",
    table_properties={"quality": "bronze"},
)
def bronze_ocpp_events() -> DataFrame:
    df = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.inferColumnTypes", "false")
        .option("cloudFiles.schemaEvolutionMode", "rescue")
        .option("pathGlobFilter", "*.jsonl")
        .load(f"{PHASE2_ROOT}/ocpp_events")
    )
    return _add_audit_cols(df)


@dp.table(
    name=f"{CATALOG}.quarantine.ocpp_events_corrupt",
    comment="Corrupt JSON or schema-drifted OCPP events captured via _rescued_data",
    table_properties={"quality": "quarantine"},
)
def quarantine_ocpp_events_corrupt() -> DataFrame:
    return dp.read_stream(f"{CATALOG}.bronze.ocpp_events").filter(F.col("_rescued_data").isNotNull())


# 2. Station Audit Logs (Native Databricks Auto Loader XML)
@dp.table(
    name=f"{CATALOG}.bronze.station_audit_logs",
    comment="Bronze Auto Loader Station Audit XML logs (native XML rowTag=AuditEvent)",
    table_properties={"quality": "bronze"},
)
def bronze_station_audit_logs() -> DataFrame:
    df = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "xml")
        .option("rowTag", "AuditEvent")
        .option("attributePrefix", "attr_")
        .option("cloudFiles.inferColumnTypes", "false")
        .option("cloudFiles.schemaEvolutionMode", "rescue")
        .option("pathGlobFilter", "*.xml")
        .load(f"{PHASE2_ROOT}/audit_logs")
    )
    return _add_audit_cols(df)


@dp.table(
    name=f"{CATALOG}.quarantine.station_audit_logs_corrupt",
    comment="Corrupt or schema-drifted XML audit events captured via _rescued_data",
    table_properties={"quality": "quarantine"},
)
def quarantine_station_audit_logs_corrupt() -> DataFrame:
    return dp.read_stream(f"{CATALOG}.bronze.station_audit_logs").filter(
        F.col("_rescued_data").isNotNull()
    )