import duckdb

from pipeline_lab.quality import quarantine_rate, run_checks
from pipeline_lab.transforms import build_marts, mart_checksum
from pipeline_lab.warehouse import connect, init_schema, load_month

from conftest import GOOD_ROWS, make_parquet


def setup(tmp_path):
    connection = connect(":memory:")
    init_schema(connection)
    connection.execute(
        """
        INSERT INTO dim_zone VALUES (100, 'Queens', 'Zone A', 'Boro'), (101, 'Queens', 'Zone B', 'Boro'),
            (102, 'Manhattan', 'Zone C', 'Yellow'), (200, 'Queens', 'Zone D', 'Boro'),
            (201, 'Queens', 'Zone E', 'Boro'), (202, 'Manhattan', 'Zone F', 'Yellow')
        """
    )
    load_month(connection, "2024-01", make_parquet(tmp_path))
    return connection


def test_all_checks_pass_on_clean_data(tmp_path):
    connection = setup(tmp_path)
    build_marts(connection)
    results = run_checks(connection)
    assert all(check["passed"] for check in results)


def test_primary_key_rejects_a_duplicate_trip(tmp_path):
    import duckdb
    import pytest

    connection = setup(tmp_path)
    with pytest.raises(duckdb.ConstraintException):
        connection.execute(
            "INSERT INTO raw_trips (trip_key, row_hash, source_month, loaded_at) "
            "SELECT trip_key, row_hash, '2024-01', now() FROM raw_trips LIMIT 1"
        )


def test_check_fails_on_negative_distance(tmp_path):
    connection = setup(tmp_path)
    build_marts(connection)
    connection.execute("UPDATE raw_trips SET trip_distance = -1 WHERE trip_key = (SELECT min(trip_key) FROM raw_trips)")
    results = {check["name"]: check for check in run_checks(connection)}
    assert not results["negative_distance"]["passed"]


def test_orphan_zone_check(tmp_path):
    connection = setup(tmp_path)
    build_marts(connection)
    connection.execute("DELETE FROM dim_zone WHERE LocationID = 100")
    results = {check["name"]: check for check in run_checks(connection)}
    assert not results["orphan_pickup_zone"]["passed"]


def test_daily_mart_has_one_row_per_day(tmp_path):
    connection = setup(tmp_path)
    build_marts(connection)
    rows = connection.execute("SELECT count(*), count(DISTINCT trip_date) FROM fct_daily").fetchone()
    assert rows[0] == rows[1] == 2


def test_daily_mart_revenue_matches_source(tmp_path):
    connection = setup(tmp_path)
    build_marts(connection)
    mart = connection.execute("SELECT round(sum(revenue), 2) FROM fct_daily").fetchone()[0]
    source = connection.execute("SELECT round(sum(total_amount), 2) FROM raw_trips").fetchone()[0]
    assert mart == source


def test_zone_mart_uses_borough_names(tmp_path):
    connection = setup(tmp_path)
    build_marts(connection)
    boroughs = {row[0] for row in connection.execute("SELECT DISTINCT borough FROM fct_zone_day").fetchall()}
    assert "Queens" in boroughs


def test_mart_checksum_is_stable_across_rebuild(tmp_path):
    connection = setup(tmp_path)
    build_marts(connection)
    before = mart_checksum(connection)
    build_marts(connection)
    assert mart_checksum(connection) == before


def test_quarantine_rate_threshold(tmp_path):
    connection = setup(tmp_path)
    rate = quarantine_rate(connection)
    assert rate["passed"] and rate["quarantined"] == 0
