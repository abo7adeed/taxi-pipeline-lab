"""DuckDB warehouse: schema, idempotent loads and change-aware upserts."""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path

import duckdb

from .config import (
    BUSINESS_KEY,
    MAX_FARE,
    MAX_LOCATION_ID,
    MAX_TRIP_DISTANCE,
    MIN_FARE,
    PLAUSIBLE_WINDOW,
)

KEY_EXPR = " || '|' || ".join(f"coalesce(cast({column} as varchar), '')" for column in BUSINESS_KEY)
ROW_COLUMNS = (
    "VendorID, tpep_pickup_datetime, tpep_dropoff_datetime, passenger_count, trip_distance, "
    "RatecodeID, store_and_fwd_flag, PULocationID, DOLocationID, payment_type, fare_amount, "
    "extra, mta_tax, tip_amount, tolls_amount, improvement_surcharge, total_amount, "
    "congestion_surcharge, Airport_fee"
)
COLUMN_LIST = [column.strip() for column in ROW_COLUMNS.split(",")]
QUARANTINE_RULES = {
    "missing_timestamp": "tpep_pickup_datetime is null or tpep_dropoff_datetime is null",
    "dropoff_not_after_pickup": "tpep_dropoff_datetime <= tpep_pickup_datetime",
    "distance_out_of_range": f"trip_distance is null or trip_distance < 0 or trip_distance > {MAX_TRIP_DISTANCE}",
    "fare_out_of_range": f"fare_amount is null or fare_amount < {MIN_FARE} or fare_amount > {MAX_FARE}",
    "location_out_of_range": (
        f"PULocationID is null or DOLocationID is null or PULocationID < 1 or DOLocationID < 1 "
        f"or PULocationID > {MAX_LOCATION_ID} or DOLocationID > {MAX_LOCATION_ID}"
    ),
    "timestamp_outside_window": (
        f"tpep_pickup_datetime < timestamp '{PLAUSIBLE_WINDOW[0]}' "
        f"or tpep_pickup_datetime >= timestamp '{PLAUSIBLE_WINDOW[1]}'"
    ),
}


@dataclass
class LoadStats:
    month: str
    source_rows: int = 0
    inserted: int = 0
    updated: int = 0
    unchanged: int = 0
    quarantined: int = 0
    duplicates: int = 0
    quarantine_reasons: dict[str, int] = field(default_factory=dict)

    def as_dict(self) -> dict[str, object]:
        return {
            "month": self.month,
            "source_rows": self.source_rows,
            "inserted": self.inserted,
            "updated": self.updated,
            "unchanged": self.unchanged,
            "quarantined": self.quarantined,
            "duplicate_rows": self.duplicates,
            "quarantine_reasons": self.quarantine_reasons,
        }


def connect(path: Path | str = ":memory:", memory_limit: str = "600MB") -> duckdb.DuckDBPyConnection:
    """One connection, sized for a small machine: the machine this was built on
    has 1 GB of RAM, so DuckDB spills to disk rather than being killed."""
    connection = duckdb.connect(str(path))
    connection.execute("PRAGMA threads=1")
    connection.execute("PRAGMA disable_progress_bar")
    connection.execute(f"PRAGMA memory_limit='{memory_limit}'")
    connection.execute("PRAGMA preserve_insertion_order=false")
    if str(path) != ":memory:":
        temp_dir = Path(str(path)).parent / "duckdb_tmp"
        temp_dir.mkdir(parents=True, exist_ok=True)
        connection.execute(f"PRAGMA temp_directory='{temp_dir}'")
    return connection


def init_schema(connection: duckdb.DuckDBPyConnection) -> None:
    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS raw_trips (
            trip_key UBIGINT PRIMARY KEY,
            row_hash UBIGINT NOT NULL,
            source_month VARCHAR NOT NULL,
            loaded_at TIMESTAMP NOT NULL,
            VendorID INTEGER, tpep_pickup_datetime TIMESTAMP, tpep_dropoff_datetime TIMESTAMP,
            passenger_count BIGINT, trip_distance DOUBLE, RatecodeID BIGINT,
            store_and_fwd_flag VARCHAR, PULocationID INTEGER, DOLocationID INTEGER,
            payment_type BIGINT, fare_amount DOUBLE, extra DOUBLE, mta_tax DOUBLE,
            tip_amount DOUBLE, tolls_amount DOUBLE, improvement_surcharge DOUBLE,
            total_amount DOUBLE, congestion_surcharge DOUBLE, Airport_fee DOUBLE
        )
        """
    )
    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS quarantine (
            trip_key UBIGINT, source_month VARCHAR, reason VARCHAR, loaded_at TIMESTAMP,
            row_hash UBIGINT
        )
        """
    )
    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS load_log (
            month VARCHAR, loaded_at TIMESTAMP, inserted BIGINT, updated BIGINT,
            unchanged BIGINT, quarantined BIGINT
        )
        """
    )
    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS dim_zone (
            LocationID INTEGER PRIMARY KEY, Borough VARCHAR, Zone VARCHAR, service_zone VARCHAR
        )
        """
    )


def load_zones(connection: duckdb.DuckDBPyConnection, csv_path: Path) -> int:
    connection.execute(
        f"""
        CREATE OR REPLACE TABLE dim_zone AS
        SELECT LocationID::INTEGER AS LocationID, Borough, Zone, service_zone
        FROM read_csv_auto('{csv_path}', header=true)
        """
    )
    return connection.execute("SELECT count(*) FROM dim_zone").fetchone()[0]


def load_month(
    connection: duckdb.DuckDBPyConnection, month: str, parquet_path: Path, revision: bool = False
) -> LoadStats:
    """Load one month. Safe to run twice: the second run inserts nothing.

    A revision is the same call with revision=True: rows whose business key
    already exists are updated in place when their content changed, which is
    what a corrected re-delivery of a month looks like.
    """
    stats = LoadStats(month=month)
    connection.execute(
        "CREATE OR REPLACE TEMP TABLE incoming AS SELECT * FROM read_parquet(?)", [str(parquet_path)]
    )
    stats.source_rows = connection.execute("SELECT count(*) FROM incoming").fetchone()[0]
    connection.execute(
        f"""
        CREATE OR REPLACE TEMP TABLE keyed AS
        SELECT hash({KEY_EXPR}) AS trip_key,
               hash(concat_ws('|', {ROW_COLUMNS})) AS row_hash,
               {ROW_COLUMNS}
        FROM incoming
        """
    )
    # The business key is not unique in the source: the same vendor, second,
    # origin and destination can appear twice. Collapse those to one row and
    # report the count rather than failing the load.
    connection.execute(
        """
        CREATE OR REPLACE TEMP TABLE deduped AS
        SELECT * FROM keyed QUALIFY row_number() OVER (PARTITION BY trip_key ORDER BY row_hash) = 1
        """
    )
    stats.duplicates = int(
        stats.source_rows - connection.execute("SELECT count(*) FROM deduped").fetchone()[0]
    )
    conditions = " OR ".join(f"({rule})" for rule in QUARANTINE_RULES.values())
    connection.execute(f"CREATE OR REPLACE TEMP TABLE bad AS SELECT * FROM deduped WHERE {conditions}")
    connection.execute(f"CREATE OR REPLACE TEMP TABLE good AS SELECT * FROM deduped WHERE NOT ({conditions})")

    for reason, rule in QUARANTINE_RULES.items():
        count = connection.execute(f"SELECT count(*) FROM deduped WHERE {rule}").fetchone()[0]
        if count:
            stats.quarantine_reasons[reason] = int(count)
    stats.quarantined = connection.execute("SELECT count(*) FROM bad").fetchone()[0]

    before = connection.execute("SELECT count(*) FROM raw_trips").fetchone()[0]
    if revision:
        connection.execute(
            """
            CREATE OR REPLACE TEMP TABLE changed AS
            SELECT g.* FROM good g JOIN raw_trips r USING (trip_key) WHERE r.row_hash <> g.row_hash
            """
        )
        stats.updated = connection.execute("SELECT count(*) FROM changed").fetchone()[0]
        assignments = ", ".join(f"{column} = changed.{column}" for column in COLUMN_LIST)
        connection.execute(
            f"""
            UPDATE raw_trips SET row_hash = changed.row_hash, {assignments}
            FROM changed WHERE raw_trips.trip_key = changed.trip_key
            """
        )

    connection.execute(
        """
        INSERT INTO raw_trips
        SELECT g.trip_key, g.row_hash, ? AS source_month, now() AS loaded_at, g.* EXCLUDE (trip_key, row_hash)
        FROM good g
        WHERE g.trip_key NOT IN (SELECT trip_key FROM raw_trips)
        """,
        [month],
    )
    after = connection.execute("SELECT count(*) FROM raw_trips").fetchone()[0]
    # Rows updated in place were already counted before the insert, so the row
    # count difference is exactly the number of new business keys.
    stats.inserted = int(after - before)
    stats.unchanged = int(
        stats.source_rows - stats.duplicates - stats.inserted - stats.updated - stats.quarantined
    )

    # Quarantine is idempotent too: a rerun must not append the same rejects again.
    connection.execute(
        """
        INSERT INTO quarantine
        SELECT b.trip_key, ?, 'rule_violation', now(), b.row_hash FROM bad b
        WHERE b.trip_key NOT IN (SELECT trip_key FROM quarantine)
        """,
        [month],
    )
    connection.execute(
        "INSERT INTO load_log VALUES (?, now(), ?, ?, ?, ?)",
        [month, stats.inserted, stats.updated, stats.unchanged, stats.quarantined],
    )
    return stats


def table_checksum(connection: duckdb.DuckDBPyConnection, table: str, order_by: str = "trip_key") -> str:
    """Content fingerprint for one table: row count plus the sum of row hashes.

    Aggregating numbers keeps this cheap on millions of rows; string_agg over
    the whole table needs more memory than this machine has.
    """
    rows, total = connection.execute(
        f"SELECT count(*), coalesce(sum(row_hash), 0)::varchar FROM {table}"
    ).fetchone()
    return f"{rows}:{total}"
