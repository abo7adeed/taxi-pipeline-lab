"""Data-quality checks, each one a SQL question with a pass or fail answer."""

from __future__ import annotations

from dataclasses import dataclass

import duckdb

MAX_QUARANTINE_RATE = 0.02


@dataclass(frozen=True)
class Check:
    name: str
    sql: str
    expectation: str = "0"
    description: str = ""


CHECKS: tuple[Check, ...] = (
    Check(
        "duplicate_trip_keys",
        "SELECT count(*) - count(DISTINCT trip_key) FROM raw_trips",
        description="the business key is unique after the load",
    ),
    Check(
        "null_pickup_timestamp",
        "SELECT count(*) FROM raw_trips WHERE tpep_pickup_datetime IS NULL",
        description="every trip has a pickup time",
    ),
    Check(
        "dropoff_before_pickup",
        "SELECT count(*) FROM raw_trips WHERE tpep_dropoff_datetime <= tpep_pickup_datetime",
        description="every trip ends after it starts",
    ),
    Check(
        "negative_distance",
        "SELECT count(*) FROM raw_trips WHERE trip_distance < 0",
        description="no negative distances",
    ),
    Check(
        "fare_outside_bounds",
        "SELECT count(*) FROM raw_trips WHERE fare_amount < -10 OR fare_amount > 1000",
        description="fares stay inside the quarantine bounds",
    ),
    Check(
        "orphan_pickup_zone",
        """
        SELECT count(*) FROM raw_trips r
        LEFT JOIN dim_zone z ON z.LocationID = r.PULocationID
        WHERE z.LocationID IS NULL
        """,
        description="every pickup zone exists in the zone dimension",
    ),
    Check(
        "duplicate_dates_in_daily_mart",
        "SELECT count(*) - count(DISTINCT trip_date) FROM fct_daily",
        description="one row per day in the daily mart",
    ),
    Check(
        "negative_revenue_in_daily_mart",
        "SELECT count(*) FROM fct_daily WHERE revenue < 0",
        description="daily revenue is not negative",
    ),
)


def run_checks(connection: duckdb.DuckDBPyConnection) -> list[dict[str, object]]:
    results = []
    for check in CHECKS:
        value = connection.execute(check.sql).fetchone()[0]
        results.append(
            {
                "name": check.name,
                "value": int(value),
                "expected": check.expectation,
                "passed": str(value) == check.expectation,
                "description": check.description,
            }
        )
    return results


def quarantine_rate(connection: duckdb.DuckDBPyConnection) -> dict[str, object]:
    loaded = connection.execute("SELECT count(*) FROM raw_trips").fetchone()[0]
    quarantined = connection.execute("SELECT count(*) FROM quarantine").fetchone()[0]
    total = loaded + quarantined
    rate = round(quarantined / total, 6) if total else 0.0
    return {
        "loaded": int(loaded),
        "quarantined": int(quarantined),
        "rate": rate,
        "threshold": MAX_QUARANTINE_RATE,
        "passed": rate <= MAX_QUARANTINE_RATE,
    }
