"""Silver AUTO CDC (SCD1, SCD2, Snapshot) & Public Silver tables."""
from pyspark import pipelines as dp
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

spark = SparkSession.getActiveSession()
CATALOG = spark.conf.get("voltgrid.catalog", "voltgrid_dev")


# 1. AUTO CDC SCD1 targets (deduplication + latest-wins by updated_at)
for entity, source_view, pk in [
    ("sessions", "v_sessions_conformed", ["session_id"]),
    ("payments", "v_payments_conformed", ["payment_id"]),
    ("vehicles", "v_vehicles_conformed", ["vehicle_id"]),
    ("tariffs", "v_tariffs_conformed", ["tariff_id"]),
]:
    target = f"{CATALOG}.silver.{entity}"
    dp.create_streaming_table(
        name=target,
        comment=f"Silver SCD1 deduplicated {entity} via AUTO CDC",
        table_properties={"quality": "silver"},
    )
    dp.create_auto_cdc_flow(
        target=target,
        source=source_view,
        keys=pk,
        sequence_by=F.col("updated_at"),
        stored_as_scd_type=1,
    )


# 2. AUTO CDC SCD2 targets (full history with __START_AT / __END_AT)
for entity, source_view, pk, ignore_cols in [
    ("customers", "v_customers_conformed", ["customer_id"], None),
    ("stations", "v_stations_conformed", ["station_id"], None),
]:
    target = f"{CATALOG}.silver.{entity}"
    dp.create_streaming_table(
        name=target,
        comment=f"Silver SCD2 historical {entity} via AUTO CDC",
        table_properties={"quality": "silver"},
    )
    dp.create_auto_cdc_flow(
        target=target,
        source=source_view,
        keys=pk,
        sequence_by=F.col("updated_at"),
        stored_as_scd_type=2,
    )


# 3. AUTO CDC FROM SNAPSHOT (partners daily snapshot -> tracks PRT-04 removal on 2026-11-03)
PARTNERS_TARGET = f"{CATALOG}.silver.partners"
dp.create_streaming_table(
    name=PARTNERS_TARGET,
    comment="Silver SCD2 partners via AUTO CDC FROM SNAPSHOT (tracks snapshot deletes)",
    table_properties={"quality": "silver"},
)


def _next_partners_snapshot(latest_version: str | None):
    bronze_df = (
        spark.read.format("csv")
        .options(
            header="true",
            mode="PERMISSIVE",
            inferSchema="false",
            pathGlobFilter="*.csv",
            rescuedDataColumn="_rescued_data",
            recursiveFileLookup="true",
        )
        .load(f"/Volumes/{CATALOG}/raw/landing/voltgrid/partners")
        .withColumn(
            "ingest_date",
            F.regexp_extract(F.col("_metadata.file_path"), r"ingest_date=([^/]+)", 1),
        )
        .filter(F.col("_rescued_data").isNull() & F.col("partner_id").isNotNull())
    )
    dates = [
        r["ingest_date"]
        for r in bronze_df.select("ingest_date").distinct().orderBy("ingest_date").collect()
        if r["ingest_date"] and (latest_version is None or r["ingest_date"] > latest_version)
    ]
    if not dates:
        return None

    next_ver = dates[0]
    pct_cleaned = F.regexp_replace(F.trim(F.col("revenue_share_pct")), r"[^0-9.-]", "")
    snap_df = (
        bronze_df.filter(F.col("ingest_date") == next_ver)
        .select(
            F.upper(F.trim("partner_id")).alias("partner_id"),
            F.trim("partner_name").alias("partner_name"),
            F.upper(F.trim("country")).alias("country"),
            F.nullif(pct_cleaned, F.lit("")).cast("decimal(12,2)").alias("revenue_share_pct"),
            F.lower(F.trim("status")).alias("status"),
        )
        .dropDuplicates(["partner_id"])
    )
    return (snap_df, next_ver)


dp.create_auto_cdc_from_snapshot_flow(
    target=PARTNERS_TARGET,
    source=_next_partners_snapshot,
    keys=["partner_id"],
    stored_as_scd_type=2,
)


# 4. Public Silver Tables (FX, Holidays, Flattened Hourly Weather)
@dp.table(name=f"{CATALOG}.silver.fx", table_properties={"quality": "silver"})
def silver_fx() -> DataFrame:
    return (
        dp.read(f"{CATALOG}.bronze.fx")
        .filter(F.col("_rescued_data").isNull())
        .select(
            F.to_date("rate_date").alias("rate_date"),
            F.upper(F.trim("base_currency")).alias("base_currency"),
            F.upper(F.trim("currency")).alias("currency"),
            F.col("rate").cast("decimal(12,6)").alias("rate"),
        )
        .dropDuplicates(["rate_date", "base_currency", "currency"])
    )


@dp.table(name=f"{CATALOG}.silver.holidays", table_properties={"quality": "silver"})
def silver_holidays() -> DataFrame:
    return (
        dp.read(f"{CATALOG}.bronze.holidays")
        .filter(F.col("_rescued_data").isNull())
        .withColumn("states_arr", F.from_json(F.col("states"), "ARRAY<STRING>"))
        .select(
            F.to_date("holiday_date").alias("holiday_date"),
            F.trim("local_name").alias("local_name"),
            (F.lower(F.col("is_national").cast("string")) == "true").alias("is_national"),
            F.explode_outer("states_arr").alias("state_iso"),
        )
        .withColumn(
            "state_code",
            F.when(F.col("is_national") & F.col("state_iso").isNull(), F.lit("NATIONAL"))
            .otherwise(F.regexp_replace(F.upper(F.trim("state_iso")), r"AU-", "")),
        )
        .drop("state_iso")
        .dropDuplicates(["holiday_date", "local_name", "state_code"])
    )

HOURLY_WEATHER_SCHEMA = (
    "STRUCT<time: ARRAY<STRING>, temperature_2m: ARRAY<DOUBLE>, precipitation: ARRAY<DOUBLE>>"
)

@dp.table(name=f"{CATALOG}.silver.weather_hourly", table_properties={"quality": "silver"})
def silver_weather_hourly() -> DataFrame:
    return (
        dp.read(f"{CATALOG}.bronze.weather")
        .filter(F.col("_rescued_data").isNull())
        .withColumn("h", F.from_json(F.col("hourly"), HOURLY_WEATHER_SCHEMA))
        .select(
            F.upper(F.trim("station_id")).alias("station_id"),
            F.explode(
                F.arrays_zip(
                    F.col("h.time").alias("ts_str"),
                    F.col("h.temperature_2m").alias("temp_c"),
                    F.col("h.precipitation").alias("precip_mm"),
                )
            ).alias("w"),
        )
        .select(
            "station_id",
            F.to_timestamp(F.col("w.ts_str"), "yyyy-MM-dd'T'HH:mm").alias("weather_hour_utc"),
            F.col("w.temp_c").alias("temperature_2m_c"),
            F.col("w.precip_mm").alias("precipitation_mm"),
        )
        .dropDuplicates(["station_id", "weather_hour_utc"])
    )