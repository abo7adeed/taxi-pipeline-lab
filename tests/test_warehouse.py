import duckdb
import pytest

from pipeline_lab.warehouse import connect, init_schema, load_month, table_checksum

from conftest import COLUMNS, GOOD_ROWS, make_parquet


def fresh():
    connection = connect(":memory:")
    init_schema(connection)
    return connection


def test_first_load_inserts_every_good_row(tmp_path):
    stats = load_month(fresh(), "2024-01", make_parquet(tmp_path))
    assert stats.source_rows == 3 and stats.inserted == 3 and stats.quarantined == 0


def test_rerun_inserts_nothing_and_keeps_checksum(tmp_path):
    connection = fresh()
    path = make_parquet(tmp_path)
    load_month(connection, "2024-01", path)
    before = table_checksum(connection, "raw_trips")
    stats = load_month(connection, "2024-01", path)
    assert stats.inserted == 0 and stats.updated == 0 and stats.unchanged == 3
    assert table_checksum(connection, "raw_trips") == before


def test_duplicate_business_keys_collapse(tmp_path):
    rows = GOOD_ROWS + ",\n    (1, '2024-01-01 08:00:00', '2024-01-01 08:20:00', 1, 2.5, 1, 'N', 100, 200, 1, 12.0, 0.5, 0.5, 2.0, 0, 1.0, 16.0, 2.5, 0)"
    stats = load_month(fresh(), "2024-01", make_parquet(tmp_path, rows))
    assert stats.duplicates == 1 and stats.inserted == 3


def test_fare_out_of_range_is_quarantined(tmp_path):
    rows = "(1, '2024-01-01 08:00:00', '2024-01-01 08:20:00', 1, 2.5, 1, 'N', 100, 200, 1, 5000.0, 0.5, 0.5, 2.0, 0, 1.0, 16.0, 2.5, 0)"
    stats = load_month(fresh(), "2024-01", make_parquet(tmp_path, rows))
    assert stats.quarantined == 1 and "fare_out_of_range" in stats.quarantine_reasons


def test_dropoff_before_pickup_is_quarantined(tmp_path):
    rows = "(1, '2024-01-01 08:20:00', '2024-01-01 08:00:00', 1, 2.5, 1, 'N', 100, 200, 1, 12.0, 0.5, 0.5, 2.0, 0, 1.0, 16.0, 2.5, 0)"
    stats = load_month(fresh(), "2024-01", make_parquet(tmp_path, rows))
    assert stats.quarantined == 1


def test_location_out_of_range_is_quarantined(tmp_path):
    rows = "(1, '2024-01-01 08:00:00', '2024-01-01 08:20:00', 1, 2.5, 1, 'N', 999, 200, 1, 12.0, 0.5, 0.5, 2.0, 0, 1.0, 16.0, 2.5, 0)"
    stats = load_month(fresh(), "2024-01", make_parquet(tmp_path, rows))
    assert stats.quarantined == 1


def test_revision_updates_changed_rows_in_place(tmp_path):
    connection = fresh()
    load_month(connection, "2024-01", make_parquet(tmp_path, name="base.parquet"))
    revised_rows = GOOD_ROWS.replace("16.0", "17.5", 1)
    revised = make_parquet(tmp_path, revised_rows, name="rev.parquet")
    stats = load_month(connection, "2024-01", revised, revision=True)
    assert stats.updated == 1 and stats.inserted == 0
    rows = connection.execute("SELECT count(*) FROM raw_trips").fetchone()[0]
    assert rows == 3


def test_revision_with_no_changes_updates_nothing(tmp_path):
    connection = fresh()
    path = make_parquet(tmp_path)
    load_month(connection, "2024-01", path)
    stats = load_month(connection, "2024-01", path, revision=True)
    assert stats.updated == 0


def test_checksum_changes_when_a_row_changes(tmp_path):
    connection = fresh()
    load_month(connection, "2024-01", make_parquet(tmp_path, name="base.parquet"))
    before = table_checksum(connection, "raw_trips")
    load_month(connection, "2024-01", make_parquet(tmp_path, GOOD_ROWS.replace("16.0", "18.0", 1), name="rev.parquet"), revision=True)
    assert table_checksum(connection, "raw_trips") != before


def test_load_log_records_each_run(tmp_path):
    connection = fresh()
    path = make_parquet(tmp_path)
    load_month(connection, "2024-01", path)
    load_month(connection, "2024-01", path)
    assert connection.execute("SELECT count(*) FROM load_log").fetchone()[0] == 2


def test_quarantine_table_records_rejected_rows(tmp_path):
    rows = "(1, '2024-01-01 08:00:00', '2024-01-01 08:20:00', 1, 2.5, 1, 'N', 100, 200, 1, 5000.0, 0.5, 0.5, 2.0, 0, 1.0, 16.0, 2.5, 0)"
    connection = fresh()
    load_month(connection, "2024-01", make_parquet(tmp_path, rows))
    assert connection.execute("SELECT count(*) FROM quarantine").fetchone()[0] == 1
