"""Repeatable acceptance matrix and JSON report generation."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .errors import CapacityExceeded, MissingWALSegmentError
from .limits import Limits
from .models import Check
from .performance import benchmark_archive_slo
from .recovery import RecoveryOrchestrator
from .scenario import (
    advance_replicas,
    create_incident_lab,
    recover_missing_then_repair,
    run_canonical_incident,
    run_unsafe_pipeline,
    stage_incident,
)
from .validator import check


def run_memory_cap_matrix() -> list[Check]:
    checks: list[Check] = []
    limits = Limits(
        max_timeline_records=2,
        max_timeline_history_bytes=200_000,
        max_pending_segments=2,
        max_pending_archive_bytes=200_000,
        max_recovery_queue_entries=2,
        max_recovery_queue_bytes=200_000,
        max_checkpoint_records=2,
        max_checkpoint_metadata_bytes=200_000,
    )
    coordinator = RecoveryOrchestrator(limits=limits, slo_result=benchmark_archive_slo(limits=limits))
    raised: dict[str, bool] = {}

    from .models import TimelineHistoryEntry
    from .timeline import TimelineHistory

    history = TimelineHistory(limits)
    history.add(TimelineHistoryEntry(1, 0, 0, "root", "", "d1", "t", "node"))
    history.add(TimelineHistoryEntry(2, 1, 100, "pitr", "00000002.history", "d2", "t", "node"))
    try:
        history.add(TimelineHistoryEntry(3, 2, 200, "extra", "00000003.history", "d3", "t", "node"))
    except CapacityExceeded:
        raised["timeline_history"] = True
    checks.append(check("timeline-history-hard-cap", raised.get("timeline_history", False), "third timeline record is rejected"))

    queue = coordinator.pending
    queue.push("segment-a")
    queue.push("segment-b")
    try:
        queue.push("segment-c")
    except CapacityExceeded:
        raised["pending"] = True
    checks.append(check("pending-archive-segments-hard-cap", raised.get("pending", False), "third pending segment is rejected"))

    recovery_queue = coordinator.recovery_queue
    from .models import QueueEntry

    entry = QueueEntry(0, "name", "r", 1, 1, "branch", "COMMIT")
    recovery_queue.push(entry)
    recovery_queue.push(entry)
    try:
        recovery_queue.push(entry)
    except CapacityExceeded:
        raised["recovery_queue"] = True
    checks.append(check("recovery-queue-hard-cap", raised.get("recovery_queue", False), "third queue entry is rejected"))

    checkpoints = coordinator.checkpoints
    checkpoints.add("cp-1", {"checkpoint_id": "cp-1", "lsn": 1})
    checkpoints.add("cp-2", {"checkpoint_id": "cp-2", "lsn": 2})
    try:
        checkpoints.add("cp-3", {"checkpoint_id": "cp-3", "lsn": 3})
    except CapacityExceeded:
        raised["checkpoint"] = True
    checks.append(check("checkpoint-metadata-hard-cap", raised.get("checkpoint", False), "third checkpoint metadata record is rejected"))

    byte_limits = Limits(
        max_timeline_records=100,
        max_timeline_history_bytes=64,
        max_pending_segments=100,
        max_pending_archive_bytes=64,
        max_recovery_queue_entries=100,
        max_recovery_queue_bytes=64,
        max_checkpoint_records=100,
        max_checkpoint_metadata_bytes=64,
    )
    small = RecoveryOrchestrator(limits=byte_limits, slo_result=benchmark_archive_slo(limits=byte_limits))
    byte_rejected = False
    try:
        small.pending.push({"segment": "x" * 256, "records": list(range(20))})
    except CapacityExceeded:
        byte_rejected = True
    checks.append(check("metadata-byte-budget-enforced", byte_rejected, "oversized logical metadata charge is rejected"))
    return checks


def run_acceptance(output_path: str | Path | None = None, *, chaos_cases: int = 24) -> dict[str, Any]:
    canonical = run_canonical_incident()
    all_checks: list[Check] = list(canonical.checks)

    missing_lab = create_incident_lab(
        seed=80333,
        missing_segment=True,
        request_id="pitr-req-80333",
    )
    retry_result = recover_missing_then_repair(missing_lab)
    first_error = retry_result["first_error"]
    repaired = retry_result["repaired"]
    repeated = retry_result["repeated"]
    missing_name = next(iter(missing_lab.missing_names))
    missing_ok = (
        first_error.get("code") == MissingWALSegmentError.code
        and missing_name in first_error.get("details", {}).get("missing", [])
        and repaired.ok
        and repeated.snapshot_id == repaired.snapshot_id
        and repaired.snapshot_id == canonical.snapshot_id
    )
    all_checks.append(
        check(
            "missing-archive-segment-fails-before-replay",
            first_error.get("code") == MissingWALSegmentError.code and missing_name in str(first_error),
            f"first failure={first_error.get('code')} missing={first_error.get('details', {}).get('missing')}",
            category="archive-completeness",
        )
    )
    all_checks.append(
        check(
            "retry-after-repair-returns-identical-snapshot",
            repaired.ok and repeated.snapshot_id == repaired.snapshot_id == canonical.snapshot_id,
            f"canonical={canonical.snapshot_id}; repaired={repaired.snapshot_id}; repeated={repeated.snapshot_id}",
            category="idempotency",
        )
    )

    unsafe_lab = create_incident_lab(seed=80334, request_id="pitr-negative-control")
    unsafe = run_unsafe_pipeline(unsafe_lab)
    all_checks.append(
        check(
            "unsafe-append-model-reproduces-branch-mixing",
            unsafe["unsafe"] and len(unsafe["violations"]) >= 3,
            "; ".join(unsafe["violations"]),
            category="negative-control",
        )
    )

    chaos_results: list[dict[str, Any]] = []
    chaos_failures: list[str] = []
    for seed in range(chaos_cases):
        lab = create_incident_lab(
            seed=1000 + seed,
            rogue_count=1 + (seed % 4),
            request_id=f"pitr-chaos-{seed}",
        )
        stage_incident(lab, shuffle_seed=seed)
        try:
            report = lab.coordinator.recover(lab.request)
            advance_replicas(lab)
            if not report.ok:
                chaos_failures.append(f"seed={seed}: {[c.name for c in report.checks if not c.ok]}")
            chaos_results.append(
                {
                    "seed": seed,
                    "rogue_segments": len(lab.rogue_names),
                    "snapshot_id": report.snapshot_id,
                    "quarantined": sum(1 for route in report.routes if route.decision.value == "quarantined_branch"),
                    "elapsed_seconds": report.elapsed_seconds,
                }
            )
        except Exception as error:  # noqa: BLE001 - acceptance matrix records every chaos failure
            chaos_failures.append(f"seed={seed}: {type(error).__name__}: {error}")
    all_checks.append(
        check(
            "chaos-matrix-all-seeds-pass",
            not chaos_failures and len(chaos_results) == chaos_cases,
            f"passed={len(chaos_results)}/{chaos_cases}; failures={chaos_failures[:3]}",
            category="chaos",
        )
    )

    memory_checks = run_memory_cap_matrix()
    all_checks.extend(memory_checks)

    slo = canonical.slo
    report: dict[str, Any] = {
        "ok": all(check.ok for check in all_checks) and canonical.ok and missing_ok,
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "task": "postgres-pitr-timeline-validator",
        "contract": {
            "recovery_deadline_seconds": Limits().recovery_deadline_seconds,
            "archive_throughput_floor_ratio": Limits().archive_throughput_floor_ratio,
            "p99_increase_limit_ratio": Limits().p99_increase_limit_ratio,
            "single_active_timeline": True,
            "no_foreign_branch_pages_or_transactions": True,
            "old_primary_and_residual_connections_fenced": True,
            "missing_segments_fail_closed": True,
            "retry_snapshot_stable": True,
            "unaffected_replicas_continue": True,
            "memory_caps": {
                "timeline_history": Limits().max_timeline_records,
                "pending_archive_segments": Limits().max_pending_segments,
                "recovery_queue_entries": Limits().max_recovery_queue_entries,
                "checkpoint_metadata_records": Limits().max_checkpoint_records,
            },
        },
        "summary": {
            "canonical_snapshot_id": canonical.snapshot_id,
            "recovery_seconds": canonical.elapsed_seconds,
            "recovery_wall_seconds": canonical.wall_seconds,
            "routes": [route.__dict__ | {"decision": route.decision.value} for route in canonical.routes],
            "applied_pages": sorted(canonical.applied_pages),
            "committed_xids": sorted(canonical.committed_transactions),
            "quarantined_segments": [
                route.segment_name for route in canonical.routes if route.decision.value == "quarantined_branch"
            ],
            "replicas": [replica.__dict__ | {"role": replica.role.value} for replica in canonical.replicas],
            "attack_results": canonical.attack_results,
            "slo": slo.to_dict() if slo else None,
            "chaos_cases": chaos_cases,
            "chaos_passed": len(chaos_results) if not chaos_failures else 0,
            "check_count": len(all_checks),
            "failed_checks": [check.name for check in all_checks if not check.ok],
        },
        "checks": [check.to_dict() for check in all_checks],
        "missing_retry": {
            "first_error": first_error,
            "missing": missing_name,
            "repaired_snapshot_id": repaired.snapshot_id,
            "repeated_snapshot_id": repeated.snapshot_id,
        },
        "negative_control": unsafe,
        "chaos": chaos_results,
        "canonical_report": canonical.to_dict(),
    }

    if output_path is not None:
        path = Path(output_path)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=False) + "\n", encoding="utf-8")
    return report
