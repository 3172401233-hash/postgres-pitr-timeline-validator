#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"

echo "== compile =="
python3 -m compileall -q postgres_pitr_timeline_validator tests

echo "== unit and invariant tests =="
python3 -m unittest discover -s tests -p 'test_*.py' -v

echo "== canonical demo =="
python3 -m postgres_pitr_timeline_validator demo

echo "== acceptance report =="
python3 run_acceptance.py --output artifacts/acceptance-report.json

echo "All checks completed successfully."
