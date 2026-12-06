#!/usr/bin/env bash
# One-command local verification.
# Runs unit tests, the offline break-point check (lost request / lost receipt /
# crash mid-write) and the full end-to-end demo (normal batching, crash
# recovery, pause/resume and rollback) inside the 80-second budget.
set -euo pipefail

cd "$(dirname "$0")"

echo "=================================================================="
echo " 1/3  unit tests (coordinator state machine + service local logic)"
echo "=================================================================="
python3 -m unittest discover -s tests -v

echo
echo "=================================================================="
echo " 2/3  offline break-point check (lost request / lost receipt /"
echo "      crash mid-write), no sockets, < 1s"
echo "=================================================================="
python3 scripts/recovery_check.py

echo
echo "=================================================================="
echo " 3/3  end-to-end demo on real processes with independent SQLite dbs"
echo "=================================================================="
python3 scripts/run_demo.py
