"""The run: load, prove the rerun changes nothing, prove a revision lands, build marts, check quality."""

from __future__ import annotations

import json
import time
from pathlib import Path

import duckdb

from .config import DATA_DIR, DEFAULT_MONTHS, RESULTS_DIR
from .extract import fetch_month, fetch_zones, write_manifest
from .quality import quarantine_rate, run_checks
from .transforms import build_marts, mart_checksum
from .warehouse import connect, init_schema, load_month, load_zones, table_checksum


def make_revision(source: Path, destination: Path, rows: int = 500) -> Path:
    """Write a corrected copy of a month, the way a late-arriving fix arrives.

    The correction changes money fields on a fixed number of trips. The business
    key is untouched, so a pipeline that keys on the row content would insert
    duplicates here, and this one updates in place instead.
    """
    destination.parent.mkdir(parents=True, exist_ok=True)
    connection = duckdb.connect(":memory:")
    connection.execute("PRAGMA threads=1")
    connection.execute("PRAGMA disable_progress_bar")
    connection.execute("PRAGMA memory_limit='600MB'")
    temp_dir = destination.parent.parent / ".tmp"
    temp_dir.mkdir(parents=True, exist_ok=True)
    connection.execute(f"PRAGMA temp_directory='{temp_dir}'")
    connection.execute(
        f"""
        COPY (
            SELECT * REPLACE (
                CASE WHEN row_number() OVER (ORDER BY tpep_pickup_datetime, PULocationID) <= {rows}
                     THEN round(total_amount + 1.5, 2) ELSE total_amount END AS total_amount
            )
            FROM read_parquet('{source}')
        ) TO '{destination}' (FORMAT PARQUET)
        """
    )
    connection.close()
    return destination


def run(
    months: tuple[str, ...] = DEFAULT_MONTHS,
    db_path: Path | None = None,
    results_dir: Path = RESULTS_DIR,
    data_dir: Path = DATA_DIR,
    revision_rows: int = 500,
) -> dict[str, object]:
    started = time.time()
    db_path = db_path or (data_dir.parent / "warehouse.duckdb")
    if db_path.exists():
        db_path.unlink()

    paths = {month: fetch_month(month, data_dir) for month in months}
    zones_csv = fetch_zones(data_dir)
    write_manifest(months, results_dir / "manifest.json", data_dir)

    connection = connect(db_path)
    init_schema(connection)
    zone_rows = load_zones(connection, zones_csv)

    first_pass = [load_month(connection, month, paths[month]).as_dict() for month in months]
    checksum_after_first = table_checksum(connection, "raw_trips")

    rerun = [load_month(connection, month, paths[month]).as_dict() for month in months]
    checksum_after_rerun = table_checksum(connection, "raw_trips")

    revision_month = months[-1]
    revision_path = make_revision(paths[revision_month], data_dir / "revisions" / f"{revision_month}_rev1.parquet", revision_rows)
    revision = load_month(connection, revision_month, revision_path, revision=True).as_dict()
    checksum_after_revision = table_checksum(connection, "raw_trips")

    mart_rows = build_marts(connection)
    marts_before = mart_checksum(connection)
    build_marts(connection)
    marts_after = mart_checksum(connection)

    checks = run_checks(connection)
    quality_rate = quarantine_rate(connection)

    report: dict[str, object] = {
        "months": list(months),
        "zone_rows": zone_rows,
        "first_pass": first_pass,
        "rerun": rerun,
        "revision": revision,
        "idempotency": {
            "inserted_on_rerun": sum(entry["inserted"] for entry in rerun),
            "updated_on_rerun": sum(entry["updated"] for entry in rerun),
            "checksum_after_first_pass": checksum_after_first,
            "checksum_after_rerun": checksum_after_rerun,
            "checksum_unchanged": checksum_after_first == checksum_after_rerun,
        },
        "revision_check": {
            "month": revision_month,
            "rows_updated": revision["updated"],
            "checksum_changed": checksum_after_revision != checksum_after_rerun,
            "duplicate_keys_after_revision": connection.execute(
                "SELECT count(*) - count(DISTINCT trip_key) FROM raw_trips"
            ).fetchone()[0],
        },
        "marts": {
            "rows": mart_rows,
            "checksum_before": marts_before,
            "checksum_after": marts_after,
            "rebuild_changed_nothing": marts_before == marts_after,
        },
        "quality": {
            "checks": checks,
            "passed": sum(1 for check in checks if check["passed"]),
            "total": len(checks),
            "quarantine": quality_rate,
        },
        "totals": {
            "source_rows": sum(entry["source_rows"] for entry in first_pass),
            "loaded_rows": int(connection.execute("SELECT count(*) FROM raw_trips").fetchone()[0]),
            "duplicate_rows": sum(entry["duplicate_rows"] for entry in first_pass),
            "quarantined_rows": sum(entry["quarantined"] for entry in first_pass),
        },
        "runtime_seconds": round(time.time() - started, 1),
    }
    connection.close()

    results_dir.mkdir(parents=True, exist_ok=True)
    (results_dir / "run_report.json").write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return report


def load_report(path: Path = RESULTS_DIR / "run_report.json") -> dict[str, object]:
    return json.loads(Path(path).read_text(encoding="utf-8"))
