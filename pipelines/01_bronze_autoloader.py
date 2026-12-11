"""Lakeflow SDP Bronze Auto Loader + Corrupt Quarantine."""
from pyspark import pipelines as dp
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from pipelines.bronze_config import BRONZE_SOURCES, BronzeSourceSpec

spark = SparkSession.getActiveSession()
CATALOG = spark.conf.get("voltgrid.catalog", "voltgrid_dev")


def _autoloader_options(spec: BronzeSourceSpec) -> dict[str, str]:
    opts = {
        "cloudFiles.format": spec.file_format,
        "cloudFiles.inferColumnTypes": "false",
        "cloudFiles.rescuedDataColumn": "_rescued_data",
        "cloudFiles.schemaEvolutionMode": "addNewColumns",
        "pathGlobFilter": spec.glob_filter,
    }
    if spec.file_format == "csv":
        opts.update({"header": "true", "mode": "PERMISSIVE"})
    else:
        opts.update({"multiLine": "false"})
    return opts


def _register_bronze_table(spec: BronzeSourceSpec) -> None:
    bronze_table = f"{CATALOG}.bronze.{spec.entity}"

    @dp.table(
        name=bronze_table,
        comment=f"Raw-as-string Bronze stream for {spec.source_group}/{spec.entity}",
        table_properties={"quality": "bronze"},
    )
    @dp.expect("no_rescued_data", "_rescued_data IS NULL")
    def _bronze_stream() -> DataFrame:
        return (
            spark.readStream.format("cloudFiles")
            .options(**_autoloader_options(spec))
            .load(spec.landing_path(CATALOG))
            .withColumn("_ingest_file", F.col("_metadata.file_path"))
            .withColumn("_ingest_ts", F.current_timestamp())
            .withColumn(
                "ingest_date",
                F.regexp_extract(F.col("_metadata.file_path"), r"ingest_date=([^/]+)", 1),
            )
        )

    if spec.quarantine_corrupt:
        @dp.table(
            name=f"{CATALOG}.quarantine.{spec.entity}_corrupt",
            comment=f"Isolated corrupt/rescued records from bronze.{spec.entity}",
            table_properties={"quality": "quarantine"},
        )
        def _corrupt_stream() -> DataFrame:
            return (
                dp.read_stream(bronze_table)
                .filter(F.col("_rescued_data").isNotNull())
                .withColumn("_quarantined_at", F.current_timestamp())
            )


for _spec in BRONZE_SOURCES:
    _register_bronze_table(_spec)