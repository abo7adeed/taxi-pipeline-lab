from pipeline_lab.extract import manifest
from pipeline_lab.pipeline import make_revision


def test_manifest_lists_downloaded_files(tmp_path):
    (tmp_path / "yellow_tripdata_2024-01.parquet").write_bytes(b"abc")
    result = manifest(("2024-01",), tmp_path)
    assert "yellow_tripdata_2024-01.parquet" in result
    assert result["yellow_tripdata_2024-01.parquet"]["bytes"] == 3


def test_manifest_skips_missing_files(tmp_path):
    assert manifest(("2024-09",), tmp_path) == {}


def test_make_revision_writes_a_parquet(tmp_path):
    import duckdb

    from conftest import COLUMNS, GOOD_ROWS

    source = tmp_path / "source.parquet"
    connection = duckdb.connect(":memory:")
    connection.execute(f"CREATE TABLE trips ({COLUMNS})")
    connection.execute(f"INSERT INTO trips VALUES {GOOD_ROWS}")
    connection.execute(f"COPY trips TO '{source}' (FORMAT PARQUET)")
    connection.close()

    destination = make_revision(source, tmp_path / "rev.parquet", rows=1)
    check = duckdb.connect(":memory:")
    original, revised = check.execute(
        f"SELECT (SELECT sum(total_amount) FROM read_parquet('{source}')), "
        f"(SELECT sum(total_amount) FROM read_parquet('{destination}'))"
    ).fetchone()
    assert revised > original
