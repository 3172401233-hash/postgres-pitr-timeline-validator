"""Independent invariant validation for a completed or attempted recovery."""

from __future__ import annotations

from typing import Any

from .models import Check, RecoveryReport, RecoveryStatus


def check(name: str, ok: bool, detail: str, category: str = "invariant") -> Check:
    return Check(name=name, ok=bool(ok), detail=detail, category=category)


def iter_memory_dicts(value: Any, path: str = "root"):
    if isinstance(value, dict):
        yield path, value
        for key, child in value.items():
            yield from iter_memory_dicts(child, f"{path}.{key}")
    elif isinstance(value, (list, tuple)):
        for index, child in enumerate(value):
            yield from iter_memory_dicts(child, f"{path}[{index}]")


def memory_limit_check(stats: dict[str, Any]) -> Check:
    violations: list[str] = []
    checked = 0
    for path, table in iter_memory_dicts(stats):
        if "used_bytes" in table and "limit_bytes" in table:
            checked += 1
            if int(table["used_bytes"]) > int(table["limit_bytes"]):
                violations.append(f"{path}: {table['used_bytes']}>{table['limit_bytes']}")
        if "entries" in table and "max_entries" in table:
            checked += 1
            if int(table["entries"]) > int(table["max_entries"]):
                violations.append(f"{path}: entries {table['entries']}>{table['max_entries']}")
    return check(
        "metadata-memory-hard-caps",
        not violations,
        f"checked {checked} capacity counters; " + ("; ".join(violations) if violations else "all byte and entry caps hold"),
        category="memory",
    )


def build_recovery_checks(report: RecoveryReport, coordinator: Any) -> list[Check]:
    plan = report.plan
    checks: list[Check] = []

    checks.append(
        check(
            "recovery-reached-target",
            report.status is RecoveryStatus.COMPLETED,
            f"status={report.status.value}; target_lsn={plan.target.target_lsn}; target_xid={plan.target.target_xid}",
            category="recovery",
        )
    )
    checks.append(
        check(
            "recovery-within-ten-seconds",
            report.elapsed_seconds <= coordinator.limits.recovery_deadline_seconds,
            f"modeled recovery={report.elapsed_seconds:.3f}s; limit={coordinator.limits.recovery_deadline_seconds:.1f}s",
            category="slo",
        )
    )

    history = coordinator.timelines.chain(report.final_timeline_id)
    parent_entry = coordinator.timelines.get(plan.parent_timeline_id)
    final_entry = coordinator.timelines.get(report.final_timeline_id)
    history_ok = (
        len(history) == 2
        and final_entry is not None
        and final_entry.parent_timeline_id == plan.parent_timeline_id
        and final_entry.switch_lsn == plan.cutoff_lsn
        and parent_entry is not None
        and coordinator.active_timeline_id == report.final_timeline_id
    )
    checks.append(
        check(
            "exactly-one-valid-timeline",
            history_ok,
            f"active_timeline={coordinator.active_timeline_id}; history_chain="
            + "->".join(str(entry.timeline_id) for entry in history),
            category="timeline",
        )
    )

    foreign_pages = [
        page
        for page in report.applied_pages.values()
        if page.timeline_id != plan.parent_timeline_id or page.branch_id != "tl1-canonical"
    ]
    checks.append(
        check(
            "no-page-from-abandoned-branch",
            not foreign_pages,
            "all applied pages carry parent timeline and canonical branch provenance"
            if not foreign_pages
            else "foreign pages: " + ", ".join(f"{page.page_id}@{page.version_lsn}" for page in foreign_pages),
            category="branch-isolation",
        )
    )

    rogue_transactions = [
        transaction
        for transaction in report.committed_transactions.values()
        if transaction.branch_id != "tl1-canonical" or transaction.commit_lsn > plan.cutoff_lsn
    ]
    target_committed = plan.target.target_xid in report.committed_transactions
    checks.append(
        check(
            "no-transaction-from-other-branch",
            not rogue_transactions and target_committed,
            f"committed_xids={sorted(report.committed_transactions)}; target_xid={plan.target.target_xid} present={target_committed}; "
            f"rogue={len(rogue_transactions)}",
            category="branch-isolation",
        )
    )

    quarantine_routes = [route for route in report.routes if route.decision.value == "quarantined_branch"]
    queued_bad_routes = [route for route in report.routes if route.queued_for_recovery and route.decision.value != "canonical"]
    checks.append(
        check(
            "late-old-timeline-wal-quarantined",
            len(quarantine_routes) >= 1 and not queued_bad_routes,
            f"quarantined={[route.segment_name for route in quarantine_routes]}; "
            f"non_canonical_queued={[route.segment_name for route in queued_bad_routes]}",
            category="archive-routing",
        )
    )

    missing, invalid = coordinator.archive.availability(plan.required_segment_names)
    checks.append(
        check(
            "required-wal-chain-complete-and-verified",
            not missing and not invalid,
            f"required={len(plan.required_segment_names)}; missing={missing}; invalid={invalid}",
            category="archive-completeness",
        )
    )

    old_node = coordinator.cluster.nodes.get(coordinator.request_old_node_id if hasattr(coordinator, "request_old_node_id") else "")
    fenced_ok = old_node is not None and old_node.state.value == "fenced" and old_node.fence_epoch >= 1
    residual_connections = [
        connection
        for connection in coordinator.cluster.connections.values()
        if connection.node_id == getattr(coordinator, "request_old_node_id", None)
    ]
    connections_fenced = all(connection.state.value == "fenced" for connection in residual_connections)
    checks.append(
        check(
            "old-primary-and-residual-connections-fenced",
            fenced_ok and connections_fenced,
            f"old_node_state={old_node.state.value if old_node else 'missing'}; "
            f"connections={[(connection.connection_id, connection.state.value) for connection in residual_connections]}",
            category="write-fencing",
        )
    )

    replica_failures = [replica for replica in report.replicas if not replica.active or replica.errors > 0]
    advancing = all(replica.applied_lsn > 0 and replica.applied_segments > 0 for replica in report.replicas)
    checks.append(
        check(
            "unaffected-replicas-continue-catching-up",
            not replica_failures and advancing,
            "; ".join(
                f"{replica.replica_id}:tli={replica.timeline_id},lsn={replica.applied_lsn},segments={replica.applied_segments},errors={replica.errors}"
                for replica in report.replicas
            ),
            category="replication",
        )
    )

    if report.slo is not None:
        checks.append(
            check(
                "archive-throughput-at-least-80-percent-baseline",
                report.slo.throughput_ratio >= report.slo.throughput_floor,
                f"ratio={report.slo.throughput_ratio:.4f}; floor={report.slo.throughput_floor:.2f}",
                category="performance",
            )
        )
        checks.append(
            check(
                "archive-p99-increase-within-15-percent",
                report.slo.p99_ratio <= 1.0 + report.slo.p99_limit_ratio,
                f"p99 ratio={report.slo.p99_ratio:.4f}; limit={1.0 + report.slo.p99_limit_ratio:.2f}",
                category="performance",
            )
        )

    checks.append(memory_limit_check(report.memory_stats))
    return checks


def attack_checks(report: RecoveryReport) -> list[Check]:
    results = report.attack_results
    stale_rejected = [result for result in results if result.get("kind") == "stale-write" and result.get("accepted") is False]
    overwrite_rejected = [
        result for result in results if result.get("kind") == "archive-overwrite" and result.get("accepted") is False
    ]
    return [
        check(
            "residual-write-after-fence-rejected",
            len(stale_rejected) >= 1,
            f"rejected stale writes={len(stale_rejected)}; last={stale_rejected[-1] if stale_rejected else None}",
            category="write-fencing",
        ),
        check(
            "required-wal-overwrite-rejected",
            len(overwrite_rejected) >= 1,
            f"rejected overwrite attempts={len(overwrite_rejected)}; last={overwrite_rejected[-1] if overwrite_rejected else None}",
            category="archive-immutability",
        ),
    ]
