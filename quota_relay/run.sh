#!/usr/bin/env bash
# One-command local verification.
# Runs unit tests, the full end-to-end demo (normal batching, crash
# recovery, pause/resume and rollback) and the fault-injection cut points
# (mid-write exit, undelivered/lost release and claim confirmations, restart
# recovery) inside the 80-second budget.
set -euo pipefail

cd "$(dirname "$0")"

echo "=================================================================="
echo " 1/3  unit tests (coordinator state machine + service local logic)"
echo "=================================================================="
python3 -m unittest discover -s tests -v

echo
echo "=================================================================="
echo " 2/3  end-to-end demo on real processes with independent SQLite dbs"
echo "=================================================================="
python3 scripts/run_demo.py

echo
echo "=================================================================="
echo " 3/3  fault-injection cut points (mid-write exit / lost acks / restart)"
echo "=================================================================="
python3 -I scripts/run_faults.py
