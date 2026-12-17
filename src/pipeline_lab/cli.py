"""Command line entry point."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from .config import DEFAULT_MONTHS, RESULTS_DIR
from .pipeline import run


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="pipeline-lab", description="Incremental ELT over NYC TLC trip data")
    parser.add_argument("--months", nargs="+", default=list(DEFAULT_MONTHS), help="months to load, oldest first")
    parser.add_argument("--out", type=Path, default=RESULTS_DIR)
    parser.add_argument("--revision-rows", type=int, default=500)
    args = parser.parse_args(argv)
    report = run(tuple(args.months), results_dir=args.out, revision_rows=args.revision_rows)
    print(json.dumps({key: report[key] for key in ("totals", "idempotency", "revision_check", "marts", "runtime_seconds")}, indent=2))
    print(f"quality checks passed: {report['quality']['passed']}/{report['quality']['total']}")
    print(f"quarantine rate: {report['quality']['quarantine']['rate']:.4%}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
