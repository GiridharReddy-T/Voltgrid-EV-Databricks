"""Live public API collectors: Open-Meteo weather, Frankfurter FX, Nager.Date holidays."""
import argparse
import csv
import json
import time
from pathlib import Path
from typing import Any

import requests

from config.logger import get_logger
from config.settings import RAW_VOLUME_ROOT
from ingestion.http_client import request_with_retry

logger = get_logger("public_apis")

OPEN_METEO_URL = "https://archive-api.open-meteo.com/v1/archive"
FRANKFURTER_URL = "https://api.frankfurter.dev/v1/{start}..{end}"
NAGER_HOLIDAYS_URL = "https://date.nager.at/api/v3/PublicHolidays/{year}/AU"


def _atomic_write_jsonl(path: Path, records: list[dict[str, Any]]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.parent / f".{path.name}.tmp"
    with tmp.open("w", encoding="utf-8") as f:
        for rec in records:
            f.write(json.dumps(rec) + "\n")
    tmp.replace(path)
    return path


def load_unique_stations(stations_dir: Path) -> list[dict[str, Any]]:
    """Discover unique station coordinates from landed stations CSV partitions."""
    stations: dict[str, dict[str, Any]] = {}
    for csv_path in sorted(stations_dir.rglob("*.csv")):
        if csv_path.name.startswith("."):
            continue
        with csv_path.open("r", encoding="utf-8") as f:
            for row in csv.DictReader(f):
                stations[row["station_id"]] = {
                    "station_id": row["station_id"],
                    "latitude": float(row["latitude"]),
                    "longitude": float(row["longitude"]),
                }
    return list(stations.values())


def fetch_fx(session: requests.Session, start: str, end: str) -> list[dict[str, Any]]:
    url = FRANKFURTER_URL.format(start=start, end=end)
    body = request_with_retry(
        session, "GET", url, params={"base": "AUD", "symbols": "INR,USD"}
    ).json()
    return [
        {"rate_date": rate_date, "base_currency": "AUD", "currency": ccy, "rate": rate}
        for rate_date, rates in sorted(body.get("rates", {}).items())
        for ccy, rate in sorted(rates.items())
    ]


def fetch_holidays(session: requests.Session, year: int) -> list[dict[str, Any]]:
    url = NAGER_HOLIDAYS_URL.format(year=year)
    rows = request_with_retry(session, "GET", url).json()
    return [
        {
            "holiday_date": h["date"],
            "local_name": h["localName"],
            "is_national": h["global"],
            "states": h.get("counties") or [],
        }
        for h in rows
    ]


def fetch_weather(
    session: requests.Session, station: dict[str, Any], start: str, end: str
) -> dict[str, Any]:
    params = {
        "latitude": station["latitude"],
        "longitude": station["longitude"],
        "start_date": start,
        "end_date": end,
        "timezone": "UTC",
        "hourly": "temperature_2m,precipitation",
    }
    body = request_with_retry(session, "GET", OPEN_METEO_URL, params=params).json()
    return {"station_id": station["station_id"], **body}


def run_public_ingestion(
    ingest_date: str,
    start_date: str,
    end_date: str,
    year: int,
    stations_dir: Path,
    output_root: Path,
) -> dict[str, int]:
    stations = load_unique_stations(stations_dir)
    if not stations:
        raise RuntimeError(f"No station CSVs found under {stations_dir}")

    counts: dict[str, int] = {}
    with requests.Session() as session:
        fx_rows = fetch_fx(session, start_date, end_date)
        _atomic_write_jsonl(
            output_root / "fx" / f"ingest_date={ingest_date}" / "pub_p00001.jsonl",
            fx_rows,
        )
        counts["fx"] = len(fx_rows)

        holiday_rows = fetch_holidays(session, year)
        _atomic_write_jsonl(
            output_root / "holidays" / f"ingest_date={ingest_date}" / "pub_p00001.jsonl",
            holiday_rows,
        )
        counts["holidays"] = len(holiday_rows)

        weather_rows = []
        for idx, st in enumerate(stations):
            weather_rows.append(fetch_weather(session, st, start_date, end_date))
            if idx < len(stations) - 1:
                time.sleep(0.2)
        _atomic_write_jsonl(
            output_root / "weather" / f"ingest_date={ingest_date}" / "pub_p00001.jsonl",
            weather_rows,
        )
        counts["weather"] = len(weather_rows)

    logger.info(f"public_ingestion completed counts={counts}")
    return counts


def main() -> None:
    parser = argparse.ArgumentParser(description="Collect live public enrichment APIs")
    parser.add_argument("--ingest-date", default="2026-11-05")
    parser.add_argument("--start-date", default="2026-11-01")
    parser.add_argument("--end-date", default="2026-11-05")
    parser.add_argument("--year", type=int, default=2026)
    parser.add_argument("--stations-dir", type=Path, default=Path(RAW_VOLUME_ROOT) / "voltgrid" / "stations")
    parser.add_argument("--output-root", type=Path, default=Path(RAW_VOLUME_ROOT) / "public")
    args = parser.parse_args()

    counts = run_public_ingestion(
        args.ingest_date, args.start_date, args.end_date, args.year,
        args.stations_dir, args.output_root,
    )
    print(json.dumps(counts, indent=2))


if __name__ == "__main__":
    main()
