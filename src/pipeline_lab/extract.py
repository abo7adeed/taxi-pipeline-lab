"""Download the monthly files and record what was downloaded."""

from __future__ import annotations

import hashlib
import json
import urllib.request
from pathlib import Path

from .config import DATA_DIR, TRIP_URL, ZONE_URL


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def download(url: str, destination: Path) -> Path:
    """Download once and cache. A cached file is never re-fetched silently."""
    destination.parent.mkdir(parents=True, exist_ok=True)
    if destination.exists() and destination.stat().st_size > 0:
        return destination
    with urllib.request.urlopen(url, timeout=180) as response:
        payload = response.read()
    if not payload:
        raise RuntimeError(f"empty response from {url}")
    destination.write_bytes(payload)
    return destination


def fetch_month(month: str, data_dir: Path = DATA_DIR) -> Path:
    return download(TRIP_URL.format(month=month), data_dir / f"yellow_tripdata_{month}.parquet")


def fetch_zones(data_dir: Path = DATA_DIR) -> Path:
    return download(ZONE_URL, data_dir / "taxi_zone_lookup.csv")


def manifest(months: tuple[str, ...], data_dir: Path = DATA_DIR) -> dict[str, object]:
    """Sizes and checksums of the files this run used, so a rerun is comparable."""
    files = {}
    for month in months:
        path = data_dir / f"yellow_tripdata_{month}.parquet"
        if path.exists():
            files[path.name] = {"bytes": path.stat().st_size, "sha256": _sha256(path)}
    zones = data_dir / "taxi_zone_lookup.csv"
    if zones.exists():
        files[zones.name] = {"bytes": zones.stat().st_size, "sha256": _sha256(zones)}
    return files


def write_manifest(months: tuple[str, ...], path: Path, data_dir: Path = DATA_DIR) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(manifest(months, data_dir), indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return path
