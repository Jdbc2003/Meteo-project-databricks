#!/usr/bin/env python3
"""
Local ingestion script for Open-Meteo hourly weather forecasts.

Queries the public Open-Meteo Forecast API for 6 Latin American cities,
generates NDJSON files (`weather_*.json` and `locations_master.json`),
and uploads them to the Unity Catalog Landing Volume using the Databricks CLI.
"""

from __future__ import annotations

import argparse
import json
import ssl
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import urlopen

OPEN_METEO_URL = "https://api.open-meteo.com/v1/forecast"
VOLUME_PATH = "dbfs:/Volumes/meteo_project/landing/open_meteo"
HOURLY_VARIABLES = [
    "temperature_2m",
    "relative_humidity_2m",
    "precipitation",
    "wind_speed_10m",
]

CITIES: list[dict[str, Any]] = [
    {
        "city_id": "SJO",
        "city_name": "San José",
        "country": "Costa Rica",
        "country_code": "CR",
        "latitude": 9.9281,
        "longitude": -84.0907,
        "timezone": "America/Costa_Rica",
        "region": "Central America",
    },
    {
        "city_id": "PTY",
        "city_name": "Ciudad de Panamá",
        "country": "Panamá",
        "country_code": "PA",
        "latitude": 8.9824,
        "longitude": -79.5199,
        "timezone": "America/Panama",
        "region": "Central America",
    },
    {
        "city_id": "BOG",
        "city_name": "Bogotá",
        "country": "Colombia",
        "country_code": "CO",
        "latitude": 4.7110,
        "longitude": -74.0721,
        "timezone": "America/Bogota",
        "region": "South America",
    },
    {
        "city_id": "MEX",
        "city_name": "Ciudad de México",
        "country": "México",
        "country_code": "MX",
        "latitude": 19.4326,
        "longitude": -99.1332,
        "timezone": "America/Mexico_City",
        "region": "North America",
    },
    {
        "city_id": "LIM",
        "city_name": "Lima",
        "country": "Perú",
        "country_code": "PE",
        "latitude": -12.0464,
        "longitude": -77.0428,
        "timezone": "America/Lima",
        "region": "South America",
    },
    {
        "city_id": "SCL",
        "city_name": "Santiago",
        "country": "Chile",
        "country_code": "CL",
        "latitude": -33.4489,
        "longitude": -70.6693,
        "timezone": "America/Santiago",
        "region": "South America",
    },
]


def fetch_city_forecast(
    city: dict[str, Any], forecast_days: int = 2, insecure: bool = False
) -> dict[str, Any]:
    """Fetch hourly forecast data from Open-Meteo for a single city."""
    params = urlencode(
        {
            "latitude": city["latitude"],
            "longitude": city["longitude"],
            "hourly": ",".join(HOURLY_VARIABLES),
            "timezone": "UTC",
            "forecast_days": forecast_days,
        }
    )
    url = f"{OPEN_METEO_URL}?{params}"
    context = ssl._create_unverified_context() if insecure else None
    try:
        with urlopen(url, timeout=30, context=context) as response:
            payload = json.loads(response.read().decode("utf-8"))
    except URLError as exc:
        if not insecure and isinstance(exc.reason, ssl.SSLCertVerificationError):
            print(
                f"Warning: SSL verification failed ({exc.reason}); retrying without cert verification...",
                file=sys.stderr,
            )
            with urlopen(url, timeout=30, context=ssl._create_unverified_context()) as response:
                payload = json.loads(response.read().decode("utf-8"))
        else:
            raise RuntimeError(
                f"Failed to fetch Open-Meteo data for {city['city_name']}: {exc}"
            ) from exc
    except HTTPError as exc:
        raise RuntimeError(
            f"Failed to fetch Open-Meteo data for {city['city_name']}: {exc}"
        ) from exc

    return {
        "city_id": city["city_id"],
        "city_name": city["city_name"],
        "country": city["country"],
        "extracted_at": datetime.now(timezone.utc).isoformat(),
        "latitude": payload.get("latitude", city["latitude"]),
        "longitude": payload.get("longitude", city["longitude"]),
        "elevation": payload.get("elevation"),
        "timezone": payload.get("timezone", "UTC"),
        "hourly_units": payload.get("hourly_units", {}),
        "hourly": payload.get("hourly", {}),
    }


def write_ndjson(records: list[dict[str, Any]], output_path: Path) -> Path:
    """Write a list of dictionaries as newline-delimited JSON."""
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with output_path.open("w", encoding="utf-8") as f:
        for record in records:
            f.write(json.dumps(record, ensure_ascii=False) + "\n")
    return output_path


def build_locations_master(output_dir: Path) -> Path:
    """Generate locations_master.json containing reference metadata for all 6 cities."""
    now_iso = datetime.now(timezone.utc).isoformat()
    records = [{**city, "updated_at": now_iso} for city in CITIES]
    return write_ndjson(records, output_dir / "locations_master.json")


def build_bad_row_file(output_dir: Path, run_ts: str) -> Path:
    """Generate a synthetic malformed weather file to test Silver/Gold data quality expectations."""
    now_dt = datetime.now(timezone.utc)
    bad_ts = now_dt.strftime("%Y-%m-%dT%H:00")
    bad_records = [
        {
            "city_id": None,
            "city_name": "Unknown City",
            "country": "Unknown",
            "extracted_at": now_dt.isoformat(),
            "latitude": 0.0,
            "longitude": 0.0,
            "elevation": 0.0,
            "timezone": "UTC",
            "hourly_units": {
                "time": "iso8601",
                "temperature_2m": "°C",
                "relative_humidity_2m": "%",
                "precipitation": "mm",
                "wind_speed_10m": "km/h",
            },
            "hourly": {
                "time": [bad_ts],
                "temperature_2m": [25.0],
                "relative_humidity_2m": [60],
                "precipitation": [0.0],
                "wind_speed_10m": [10.0],
            },
        },
        {
            "city_id": "SJO",
            "city_name": "San José",
            "country": "Costa Rica",
            "extracted_at": now_dt.isoformat(),
            "latitude": 9.9281,
            "longitude": -84.0907,
            "elevation": 1172.0,
            "timezone": "UTC",
            "hourly_units": {
                "time": "iso8601",
                "temperature_2m": "°C",
                "relative_humidity_2m": "%",
                "precipitation": "mm",
                "wind_speed_10m": "km/h",
            },
            "hourly": {
                "time": [bad_ts],
                "temperature_2m": [999.9],
                "relative_humidity_2m": [150],
                "precipitation": [-5.0],
                "wind_speed_10m": [12.0],
            },
        },
    ]
    return write_ndjson(bad_records, output_dir / f"weather_bad_row_{run_ts}.json")


def upload_to_volume(local_file: Path, profile: str) -> None:
    """Upload a local file to the Unity Catalog Landing Volume via Databricks CLI."""
    target_uri = f"{VOLUME_PATH}/{local_file.name}"
    cmd = [
        "databricks",
        "fs",
        "cp",
        str(local_file),
        target_uri,
        "--profile",
        profile,
        "--overwrite",
    ]
    print(f"Uploading {local_file.name} -> {target_uri} (profile={profile})")
    subprocess.run(cmd, check=True)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Extract Open-Meteo weather forecasts and upload to Databricks UC Volume."
    )
    parser.add_argument(
        "--batch",
        type=int,
        choices=[1, 2],
        default=None,
        help="Batch number: 1 (first 3 cities), 2 (next 3 cities). Omit to fetch all 6 cities.",
    )
    parser.add_argument(
        "--inject-bad-row",
        action="store_true",
        help="Generate and upload a file with invalid rows (null city_id, temperature_2m=999.9).",
    )
    parser.add_argument(
        "--profile",
        default="dev",
        help="Databricks CLI profile to use for upload (default: dev).",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=Path("data/landing"),
        help="Local staging directory for generated JSON files (default: data/landing).",
    )
    parser.add_argument(
        "--skip-upload",
        action="store_true",
        help="Generate local JSON files without uploading to Databricks Volume.",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    run_ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")

    if args.batch == 1:
        selected_cities = CITIES[:3]
        batch_label = "batch_1"
    elif args.batch == 2:
        selected_cities = CITIES[3:]
        batch_label = "batch_2"
    else:
        selected_cities = CITIES
        batch_label = "batch_all"

    files_to_upload: list[Path] = []

    locations_file = build_locations_master(args.output_dir)
    files_to_upload.append(locations_file)
    print(f"Generated {locations_file} ({len(CITIES)} cities)")

    weather_records: list[dict[str, Any]] = []
    for city in selected_cities:
        print(f"Fetching Open-Meteo forecast for {city['city_name']} ({city['city_id']})...")
        weather_records.append(fetch_city_forecast(city))

    weather_file = write_ndjson(
        weather_records, args.output_dir / f"weather_{batch_label}_{run_ts}.json"
    )
    files_to_upload.append(weather_file)
    print(f"Generated {weather_file} ({len(weather_records)} city payloads)")

    if args.inject_bad_row:
        bad_file = build_bad_row_file(args.output_dir, run_ts)
        files_to_upload.append(bad_file)
        print(f"Injected invalid test records in {bad_file}")

    if not args.skip_upload:
        for file_path in files_to_upload:
            upload_to_volume(file_path, args.profile)
        print("All files uploaded successfully to UC Volume.")
    else:
        print("Upload skipped (--skip-upload enabled).")

    return 0


if __name__ == "__main__":
    sys.exit(main())
