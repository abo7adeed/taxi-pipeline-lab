"""SQL marts built from the cleaned trips."""

from __future__ import annotations

import duckdb

DAILY_SQL = """
CREATE OR REPLACE TABLE fct_daily AS
SELECT
    tpep_pickup_datetime::DATE AS trip_date,
    count(*) AS trips,
    round(sum(total_amount), 2) AS revenue,
    round(avg(trip_distance), 3) AS avg_distance_miles,
    round(avg(date_diff('second', tpep_pickup_datetime, tpep_dropoff_datetime)) / 60.0, 2) AS avg_duration_minutes,
    sum(CASE WHEN PULocationID = 132 OR DOLocationID = 132 THEN 1 ELSE 0 END) AS airport_trips
FROM raw_trips
GROUP BY 1
ORDER BY 1
"""

ZONE_DAY_SQL = """
CREATE OR REPLACE TABLE fct_zone_day AS
SELECT
    r.tpep_pickup_datetime::DATE AS trip_date,
    r.PULocationID AS pickup_zone,
    coalesce(z.Borough, 'Unknown') AS borough,
    count(*) AS trips,
    round(sum(r.total_amount), 2) AS revenue
FROM raw_trips r
LEFT JOIN dim_zone z ON z.LocationID = r.PULocationID
GROUP BY 1, 2, 3
"""


def build_marts(connection: duckdb.DuckDBPyConnection) -> dict[str, int]:
    connection.execute(DAILY_SQL)
    connection.execute(ZONE_DAY_SQL)
    return {
        "fct_daily": connection.execute("SELECT count(*) FROM fct_daily").fetchone()[0],
        "fct_zone_day": connection.execute("SELECT count(*) FROM fct_zone_day").fetchone()[0],
    }


def mart_checksum(connection: duckdb.DuckDBPyConnection) -> str:
    """One fingerprint for the marts, so a rerun can be shown to change nothing."""
    parts = []
    for table, key in (("fct_daily", "trip_date"), ("fct_zone_day", "trip_date, pickup_zone")):
        rows, trips, revenue = connection.execute(
            f"SELECT count(*), coalesce(sum(trips), 0), coalesce(round(sum(revenue), 2), 0) FROM {table}"
        ).fetchone()
        parts.append(f"{table}:{rows}:{trips}:{revenue}")
    return "|".join(parts)
