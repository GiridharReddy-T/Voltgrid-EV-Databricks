from dataclasses import dataclass

@dataclass(frozen=True)
class BronzeSourceSpec:
    entity: str
    source_group: str  # "voltgrid" or "public"
    file_format: str   # "csv" or "json"
    glob_filter: str   # "*.csv" or "*.jsonl"
    quarantine_corrupt: bool = False

    def landing_path(self, catalog: str) -> str:
        return f"/Volumes/{catalog}/raw/landing/{self.source_group}/{self.entity}"


BRONZE_SOURCES: tuple[BronzeSourceSpec, ...] = (
    # VoltGrid Core (CSV batch/CDC drops + JSONL payments)
    BronzeSourceSpec("sessions",  "voltgrid", "csv",  "*.csv",   quarantine_corrupt=True),
    BronzeSourceSpec("payments",  "voltgrid", "json", "*.jsonl", quarantine_corrupt=True),
    BronzeSourceSpec("partners",  "voltgrid", "csv",  "*.csv"),
    BronzeSourceSpec("stations",  "voltgrid", "csv",  "*.csv"),
    BronzeSourceSpec("customers", "voltgrid", "csv",  "*.csv",    quarantine_corrupt=True),
    BronzeSourceSpec("vehicles",  "voltgrid", "csv",  "*.csv"),
    BronzeSourceSpec("tariffs",   "voltgrid", "csv",  "*.csv"),
    
    # Public Enrichment APIs (JSONL)
    BronzeSourceSpec("fx",        "public",   "json", "*.jsonl"),
    BronzeSourceSpec("holidays",  "public",   "json", "*.jsonl"),
    BronzeSourceSpec("weather",   "public",   "json", "*.jsonl"),
)