#!/usr/bin/env bash
# Full run: download, load, rerun, revision, marts, quality checks.
set -euo pipefail
cd "$(dirname "$0")/.."
python -m pipeline_lab.cli
python -m pytest -q
