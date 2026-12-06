#!/usr/bin/env bash
# One-command local verification.
# Runs unit tests plus the full end-to-end demo (normal batching, same-batch
# bypass, crash recovery, pause/resume and rollback) inside the 80-second
# budget.
set -euo pipefail

cd "$(dirname "$0")"

echo "=================================================================="
echo " 1/2  unit tests (coordinator state machine + service local logic)"
echo "=================================================================="
python3 -m unittest discover -s tests -v

echo
echo "=================================================================="
echo " 2/2  end-to-end demo on real processes with independent SQLite dbs"
echo "=================================================================="
python3 scripts/run_demo.py
