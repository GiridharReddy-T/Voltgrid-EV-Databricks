import os
from dotenv import load_dotenv

load_dotenv()

CATALOG = os.getenv("VOLTGRID_CATALOG", "voltgrid_dev")
CONTROL_SCHEMA = f"{CATALOG}.control"
RAW_SCHEMA = f"{CATALOG}.raw"
BRONZE_SCHEMA = f"{CATALOG}.bronze"
SILVER_SCHEMA = f"{CATALOG}.silver"
QUARANTINE_SCHEMA = f"{CATALOG}.quarantine"
GOLD_SCHEMA = f"{CATALOG}.gold"

RAW_VOLUME_ROOT = os.getenv("VOLTGRID_RAW_VOLUME", f"/Volumes/{CATALOG}/raw/landing")
CHECKPOINT_VOLUME_ROOT = os.getenv("VOLTGRID_CHECKPOINT_VOLUME", f"/Volumes/{CATALOG}/control/checkpoints")
WAREHOUSE_ID = os.getenv("VOLTGRID_WAREHOUSE_ID", "96cc82bafddfcfe4")

# Ingestion defaults
MAX_RETRIES = int(os.getenv("MAX_RETRIES", "5"))
PAGE_SIZE = int(os.getenv("PAGE_SIZE", "100"))
LOOKBACK_MIN = int(os.getenv("LOOKBACK_MIN", "30"))
REQUEST_TIMEOUT_SEC = int(os.getenv("REQUEST_TIMEOUT_SEC", "30"))

# Security (override via Databricks Secrets in prod)
PII_SALT = os.getenv("PII_SALT", "dev-only-salt")