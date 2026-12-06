#!/usr/bin/env bash
# One-command local verification.
# Runs unit tests plus the full end-to-end demo (normal batching, crash
# recovery, pause/resume, rollback and mid-flight target change with
# in-flight handover + coordinator/executor restarts) inside the 80s budget
# (measured ~28-30s).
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
