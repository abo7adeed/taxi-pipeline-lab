import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

import duckdb

COLUMNS = (
    "VendorID INTEGER, tpep_pickup_datetime TIMESTAMP, tpep_dropoff_datetime TIMESTAMP, "
    "passenger_count BIGINT, trip_distance DOUBLE, RatecodeID BIGINT, store_and_fwd_flag VARCHAR, "
    "PULocationID INTEGER, DOLocationID INTEGER, payment_type BIGINT, fare_amount DOUBLE, extra DOUBLE, "
    "mta_tax DOUBLE, tip_amount DOUBLE, tolls_amount DOUBLE, improvement_surcharge DOUBLE, "
    "total_amount DOUBLE, congestion_surcharge DOUBLE, Airport_fee DOUBLE"
)
GOOD_ROWS = """
    (1, '2024-01-01 08:00:00', '2024-01-01 08:20:00', 1, 2.5, 1, 'N', 100, 200, 1, 12.0, 0.5, 0.5, 2.0, 0, 1.0, 16.0, 2.5, 0),
    (1, '2024-01-01 09:00:00', '2024-01-01 09:30:00', 2, 5.0, 1, 'N', 101, 201, 2, 20.0, 0.5, 0.5, 4.0, 0, 1.0, 26.0, 2.5, 0),
    (2, '2024-01-02 10:00:00', '2024-01-02 10:10:00', 1, 1.0, 1, 'N', 102, 202, 1, 8.0, 0, 0.5, 1.0, 0, 1.0, 10.5, 2.5, 0)
"""


def make_parquet(tmp_path, rows=GOOD_ROWS, name="fixture.parquet"):
    path = tmp_path / name
    connection = duckdb.connect(":memory:")
    connection.execute(f"CREATE TABLE trips ({COLUMNS})")
    connection.execute(f"INSERT INTO trips VALUES {rows}")
    connection.execute(f"COPY trips TO '{path}' (FORMAT PARQUET)")
    connection.close()
    return path


