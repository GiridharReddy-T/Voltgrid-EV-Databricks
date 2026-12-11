"""Silver conformance — casting, UTC normalization, PII masking & DQ quarantine."""
from pyspark import pipelines as dp
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

spark = SparkSession.getActiveSession()
CATALOG = spark.conf.get("voltgrid.catalog", "voltgrid_dev")
PII_SALT = spark.conf.get("voltgrid.pii_salt", "dev-voltgrid-salt")


def safe_decimal(col_name: str, scale: int = 2) -> Column:
    cleaned = F.regexp_replace(F.trim(F.col(col_name)), r"[^0-9.-]", "")
    return F.nullif(cleaned, F.lit("")).cast(f"decimal(12,{scale})")


def safe_double_unit(col_name: str) -> Column:
    num = F.regexp_extract(F.trim(F.col(col_name)), r"(-?\d+(?:\.\d+)?)", 1)
    return F.nullif(num, F.lit("")).cast("double")


def parse_ts_utc(col_name: str) -> Column:
    c = F.nullif(F.trim(F.col(col_name)), F.lit(""))
    return F.coalesce(
        F.to_timestamp(c, "yyyy-MM-dd'T'HH:mm:ssXXX"),
        F.to_timestamp(c, "yyyy-MM-dd HH:mm:ss"),
        F.to_timestamp(c, "dd/MM/yyyy HH:mm"),
        F.to_timestamp(c),
    )


def _register_dq_split(
    entity: str,
    transform_fn,
    rules: list[tuple[Column, str]],
) -> None:
    """Register top-level SDP views & quarantine table for an entity."""
    bronze_table = f"{CATALOG}.bronze.{entity}"
    flagged_view = f"_v_{entity}_flagged"
    quarantine_table = f"{CATALOG}.quarantine.{entity}_dq"
    clean_view = f"v_{entity}_conformed"

    def _flagged() -> DataFrame:
        df = transform_fn(dp.read_stream(bronze_table).filter(F.col("_rescued_data").isNull()))
        reasons = [F.when(cond, F.lit(msg)) for cond, msg in rules]
        return df.withColumn("_dq_reasons", F.array_compact(F.array(*reasons))).withColumn(
            "rejection_reason",
            F.when(F.size("_dq_reasons") > 0, F.concat_ws("; ", "_dq_reasons")),
        )

    _flagged.__name__ = flagged_view
    dp.temporary_view(name=flagged_view)(_flagged)

    def _quarantine() -> DataFrame:
        return (
            dp.read_stream(flagged_view)
            .filter(F.col("rejection_reason").isNotNull())
            .drop("_dq_reasons")
            .withColumn("_quarantined_at", F.current_timestamp())
        )

    _quarantine.__name__ = f"quarantine_{entity}_dq"
    dp.table(
        name=quarantine_table,
        comment=f"DQ-rejected {entity} records routed from Silver conformance",
        table_properties={"quality": "quarantine"},
    )(_quarantine)

    def _clean() -> DataFrame:
        return (
            dp.read_stream(flagged_view)
            .filter(F.col("rejection_reason").isNull())
            .drop("_dq_reasons", "rejection_reason")
        )

    _clean.__name__ = clean_view
    dp.temporary_view(name=clean_view)(_clean)


# 1. Sessions Conformance
def _transform_sessions(src: DataFrame) -> DataFrame:
    return src.select(
        F.nullif(F.trim("session_id"), F.lit("")).alias("session_id"),
        F.nullif(F.trim("customer_id"), F.lit("")).alias("customer_id"),
        F.nullif(F.trim("vehicle_id"), F.lit("")).alias("vehicle_id"),
        F.upper(F.nullif(F.trim("station_id"), F.lit(""))).alias("station_id"),
        F.regexp_replace(
            F.upper(F.trim("connector_id")),
            r"^([A-Z]+-[A-Z]+-\d{2})(\d{2})$",
            "$1-C$2",
        ).alias("connector_id"),
        parse_ts_utc("started_at").alias("started_at"),
        parse_ts_utc("ended_at").alias("ended_at"),
        safe_double_unit("kwh_delivered").alias("kwh_delivered"),
        safe_decimal("cost_aud").alias("cost_aud"),
        F.upper(F.coalesce(F.nullif(F.trim("currency"), F.lit("")), F.lit("AUD"))).alias("currency"),
        F.when(F.lower(F.trim("status")) == "done", F.lit("completed"))
        .when(F.lower(F.trim("status")) == "err", F.lit("error"))
        .otherwise(F.lower(F.trim("status")))
        .alias("status"),
        parse_ts_utc("updated_at").alias("updated_at"),
        F.col("ingest_date"),
    )


_register_dq_split(
    "sessions",
    _transform_sessions,
    [
        (F.col("session_id").isNull(), "missing_session_id"),
        (F.col("started_at").isNull(), "invalid_started_at"),
        (F.col("status") == "error", "failed_session_err"),
        (F.col("kwh_delivered").isNull() | (F.col("kwh_delivered") <= 0), "invalid_kwh_delivered"),
        (F.col("updated_at").isNull(), "invalid_updated_at"),
    ],
)


# 2. Payments Conformance
def _transform_payments(src: DataFrame) -> DataFrame:
    return src.select(
        F.nullif(F.trim("payment_id"), F.lit("")).alias("payment_id"),
        F.nullif(F.trim("session_id"), F.lit("")).alias("session_id"),
        F.nullif(F.trim("customer_id"), F.lit("")).alias("customer_id"),
        safe_decimal("amount_aud").alias("amount_aud"),
        F.lower(F.regexp_replace(F.trim("payment_method"), r"\s+", "_")).alias("payment_method"),
        F.lower(F.trim("status")).alias("status"),
        parse_ts_utc("updated_at").alias("updated_at"),
        F.col("ingest_date"),
    )


_register_dq_split(
    "payments",
    _transform_payments,
    [
        (F.col("payment_id").isNull(), "missing_payment_id"),
        (F.col("session_id").isNull(), "missing_session_id"),
        (F.col("amount_aud").isNull() | (F.col("amount_aud") < 0), "invalid_amount_aud"),
        (F.col("updated_at").isNull(), "invalid_updated_at"),
    ],
)


# 3. Customers Conformance + PII Masking
def _transform_customers(src: DataFrame) -> DataFrame:
    email_clean = F.lower(F.nullif(F.trim("email"), F.lit("")))
    phone_digits = F.regexp_replace(F.coalesce(F.col("phone"), F.lit("")), r"[^0-9]", "")
    return src.select(
        F.nullif(F.trim("customer_id"), F.lit("")).alias("customer_id"),
        F.initcap(F.trim("first_name")).alias("first_name"),
        F.when(
            email_clean.isNotNull(),
            F.sha2(F.concat(F.lit(PII_SALT), email_clean), 256),
        ).alias("email_hash"),
        F.when(
            F.length(phone_digits) >= 4,
            F.concat(F.lit("******"), F.substring(phone_digits, -4, 4)),
        ).alias("phone_masked"),
        F.coalesce(F.nullif(F.lower(F.trim("loyalty_tier")), F.lit("")), F.lit("standard")).alias("loyalty_tier"),
        F.to_date(F.nullif(F.trim("signup_date"), F.lit(""))).alias("signup_date"),
        parse_ts_utc("updated_at").alias("updated_at"),
    )


_register_dq_split(
    "customers",
    _transform_customers,
    [
        (F.col("customer_id").isNull(), "missing_customer_id"),
        (F.col("updated_at").isNull(), "invalid_updated_at"),
    ],
)


# 4. Stations Conformance
@dp.temporary_view(name="v_stations_conformed")
def v_stations_conformed() -> DataFrame:
    return (
        dp.read_stream(f"{CATALOG}.bronze.stations")
        .filter(F.col("_rescued_data").isNull() & F.col("station_id").isNotNull())
        .select(
            F.upper(F.trim("station_id")).alias("station_id"),
            F.upper(F.trim("partner_id")).alias("partner_id"),
            F.trim("name").alias("name"),
            F.upper(F.trim("state_code")).alias("state_code"),
            F.trim("city").alias("city"),
            F.col("latitude").cast("double").alias("latitude"),
            F.col("longitude").cast("double").alias("longitude"),
            safe_double_unit("max_power_kw").alias("max_power_kw"),
            F.col("num_connectors").cast("int").alias("num_connectors"),
            F.lower(F.trim("status")).alias("status"),
            parse_ts_utc("updated_at").alias("updated_at"),
        )
    )


# 5. Vehicles Conformance + License Plate PII Masking
@dp.temporary_view(name="v_vehicles_conformed")
def v_vehicles_conformed() -> DataFrame:
    reg_clean = F.upper(F.nullif(F.trim("vehicle_reg_num"), F.lit("")))
    make_upper = F.upper(F.trim("make"))
    return (
        dp.read_stream(f"{CATALOG}.bronze.vehicles")
        .filter(F.col("_rescued_data").isNull() & F.col("vehicle_id").isNotNull())
        .select(
            F.trim("vehicle_id").alias("vehicle_id"),
            F.trim("customer_id").alias("customer_id"),
            F.when(
                reg_clean.isNotNull(),
                F.sha2(F.concat(F.lit(PII_SALT), reg_clean), 256),
            ).alias("vehicle_reg_hash"),
            F.when(
                F.length(reg_clean) >= 2,
                F.concat(F.lit("****"), F.substring(reg_clean, -2, 2)),
            ).alias("vehicle_reg_masked"),
            F.when(make_upper.isin("BMW", "MG", "BYD"), make_upper)
            .otherwise(F.initcap(F.trim("make")))
            .alias("make"),
            F.trim("model").alias("model"),
            safe_double_unit("battery_kwh").alias("battery_kwh"),
            F.upper(F.trim("connector_type")).alias("connector_type"),
            parse_ts_utc("valid_from").alias("valid_from"),
            parse_ts_utc("valid_to").alias("valid_to"),
            (F.lower(F.trim("is_current")) == "true").alias("is_current"),
            parse_ts_utc("updated_at").alias("updated_at"),
        )
    )


# 6. Tariffs Conformance
@dp.temporary_view(name="v_tariffs_conformed")
def v_tariffs_conformed() -> DataFrame:
    return (
        dp.read_stream(f"{CATALOG}.bronze.tariffs")
        .filter(F.col("_rescued_data").isNull() & F.col("tariff_id").isNotNull())
        .select(
            F.trim("tariff_id").alias("tariff_id"),
            F.upper(F.trim("state_code")).alias("state_code"),
            safe_decimal("rate_per_kwh_aud", scale=4).alias("rate_per_kwh_aud"),
            parse_ts_utc("effective_from").alias("effective_from"),
            parse_ts_utc("effective_to").alias("effective_to"),
            parse_ts_utc("updated_at").alias("updated_at"),
        )
    )


# 7. Partners Conformance (read batch per snapshot ingest_date in 03_silver_auto_cdc.py)
@dp.temporary_view(name="v_partners_conformed")
def v_partners_conformed() -> DataFrame:
    return (
        dp.read(f"{CATALOG}.bronze.partners")
        .filter(F.col("_rescued_data").isNull() & F.col("partner_id").isNotNull())
        .select(
            F.upper(F.trim("partner_id")).alias("partner_id"),
            F.trim("partner_name").alias("partner_name"),
            F.upper(F.trim("country")).alias("country"),
            safe_decimal("revenue_share_pct", scale=2).alias("revenue_share_pct"),
            F.lower(F.trim("status")).alias("status"),
            parse_ts_utc("updated_at").alias("updated_at"),
            F.col("ingest_date"),
        )
    )