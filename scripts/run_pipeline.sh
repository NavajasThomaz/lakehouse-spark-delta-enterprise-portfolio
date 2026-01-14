#!/usr/bin/env bash
set -euo pipefail

source .venv/bin/activate

export PYTHONPATH="$(pwd)/src${PYTHONPATH:+:${PYTHONPATH}}"

python scripts/generate_sample_data.py --date "${1:-2026-01-01}"

python -m lakehouse.jobs.bronze_ingest --date "${1:-2026-01-01}"
python -m lakehouse.jobs.silver_transform --date "${1:-2026-01-01}"
python -m lakehouse.jobs.gold_publish --date "${1:-2026-01-01}"