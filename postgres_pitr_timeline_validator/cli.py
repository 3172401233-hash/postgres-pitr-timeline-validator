"""Command line interface for demo, benchmark, and acceptance reports."""

from __future__ import annotations

import argparse
import json
import sys
from typing import Sequence

from .acceptance import run_acceptance
from .performance import benchmark_archive_slo
from .scenario import run_canonical_incident


def _print_demo(report: object) -> None:
    data = report.to_dict()  # type: ignore[attr-defined]
    print("PostgreSQL PITR timeline validator")
    print("=" * 72)
    print(f"recovery request: {data['request_id']}")
    print(f"snapshot:         {data['snapshot_id']}")
    print(f"status:           {data['status']} (ok={data['ok']})")
    print(f"final timeline:   {data['final_timeline_id']}")
    print(
        f"recovery time:    model={data['elapsed_seconds']:.3f}s "
        f"wall={data.get('wall_seconds', 0.0):.3f}s (limit 10.000s)"
    )
    print("\nRouting:")
    for route in data["routes"]:
        print(f"  {route['segment_name']} -> {route['decision']}")
    print("\nReplayed transactions:", ", ".join(str(xid) for xid in data["committed_transactions"].keys()))
    print("Applied pages:")
    for page_id, page in data["applied_pages"].items():
        print(f"  {page_id}: lsn={page['version_lsn']} tli={page['timeline_id']} branch={page['branch_id']}")
    print("\nReplicas:")
    for replica in data["replicas"]:
        print(
            f"  {replica['replica_id']}: tli={replica['timeline_id']} lsn={replica['applied_lsn']} "
            f"segments={replica['applied_segments']} errors={replica['errors']}"
        )
    print("\nAttacks:")
    for attack in data["attack_results"]:
        print(f"  {attack['kind']}: accepted={attack['accepted']} {attack.get('error', '')}")
    if data["slo"]:
        slo = data["slo"]
        print("\nSLO:")
        print(
            f"  archive throughput ratio={slo['throughput_ratio']:.4f} "
            f"(floor {slo['throughput_floor']:.2f})"
        )
        print(
            f"  archive P99 ratio={slo['p99_ratio']:.4f} "
            f"(limit {1 + slo['p99_limit_ratio']:.2f})"
        )
    print("\nChecks:")
    for item in data["checks"]:
        print(f"  [{'PASS' if item['ok'] else 'FAIL'}] {item['name']}: {item['detail']}")
    print("\nConclusion:", "ALL INVARIANTS PASS" if data["ok"] else "VALIDATION FAILED")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="postgres-pitr-timeline-validator", description=__doc__)
    subparsers = parser.add_subparsers(dest="command")

    demo = subparsers.add_parser("demo", help="Run the canonical PITR timeline incident")
    demo.add_argument("--json", action="store_true", help="Print the full JSON report")

    acceptance = subparsers.add_parser("acceptance", help="Run all scenarios and write a JSON report")
    acceptance.add_argument("--output", default="artifacts/acceptance-report.json", help="JSON output path")
    acceptance.add_argument("--chaos-cases", type=int, default=24)

    benchmark = subparsers.add_parser("benchmark", help="Print deterministic archive SLO metrics")
    benchmark.add_argument("--iterations", type=int, default=20_000)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.command == "benchmark":
        print(json.dumps(benchmark_archive_slo(args.iterations).to_dict(), ensure_ascii=False, indent=2))
        return 0

    if args.command == "acceptance":
        report = run_acceptance(args.output, chaos_cases=args.chaos_cases)
        summary = report["summary"]
        print(f"acceptance ok={report['ok']} checks={summary['check_count']} failed={summary['failed_checks']}")
        print(f"canonical snapshot={summary['canonical_snapshot_id']}")
        print(f"recovery seconds={summary['recovery_seconds']:.3f}")
        print(f"throughput ratio={summary['slo']['throughput_ratio']:.4f}")
        print(f"p99 ratio={summary['slo']['p99_ratio']:.4f}")
        print(f"chaos passed={summary['chaos_passed']}/{summary['chaos_cases']}")
        print(f"report written to {args.output}")
        return 0 if report["ok"] else 1

    report = run_canonical_incident()
    if getattr(args, "json", False):
        print(json.dumps(report.to_dict(), ensure_ascii=False, indent=2))
    else:
        _print_demo(report)
    return 0 if report.ok else 1


if __name__ == "__main__":
    sys.exit(main())
