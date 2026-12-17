"""Paths, source URLs and the rules that decide what counts as a usable trip."""

from __future__ import annotations

from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
DATA_DIR = ROOT / "data" / "raw"
DB_PATH = ROOT / "data" / "warehouse.duckdb"
RESULTS_DIR = ROOT / "results"

TRIP_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{month}.parquet"
ZONE_URL = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"
DEFAULT_MONTHS = ("2024-01", "2024-02", "2024-03")

# The business key a late-arriving correction is matched on. A full row hash
# would make a corrected trip look like a new trip, which is the bug this
# pipeline is built to avoid.
BUSINESS_KEY = (
    "VendorID",
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "PULocationID",
    "DOLocationID",
)

# Rows outside these bounds are quarantined rather than silently dropped.
MAX_TRIP_DISTANCE = 200.0
MIN_FARE = -10.0
MAX_FARE = 1000.0
MAX_LOCATION_ID = 265
PLAUSIBLE_WINDOW = ("2023-12-01", "2024-06-01")
