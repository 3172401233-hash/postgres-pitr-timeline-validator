#!/usr/bin/env python3
"""Convenience wrapper for the acceptance report entry point."""

from __future__ import annotations

import argparse

from postgres_pitr_timeline_validator.acceptance import run_acceptance


def main() -> int:
    parser = argparse.ArgumentParser(description="Run PostgreSQL PITR timeline acceptance checks")
    parser.add_argument("--output", default="artifacts/acceptance-report.json")
    parser.add_argument("--chaos-cases", type=int, default=24)
    args = parser.parse_args()
    report = run_acceptance(args.output, chaos_cases=args.chaos_cases)
    print(f"acceptance ok={report['ok']}")
    print(f"failed checks: {report['summary']['failed_checks']}")
    return 0 if report["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
