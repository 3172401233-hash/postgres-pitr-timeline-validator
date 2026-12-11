"""Deterministic incident factory and end-to-end canonical scenario."""

from __future__ import annotations

import random
from dataclasses import dataclass, field
from typing import Any

from .errors import ArchiveOverwriteError, MissingWALSegmentError
from .limits import Limits
from .models import (
    AppliedTransaction,  # noqa: F401  (kept for scenario type readability)
    BaseSnapshot,
    CheckpointMetadata,
    Connection,
    Node,
    NodeRole,
    PageVersion,
    ReplicaStatus,
    Target,
    RecoveryRequest,
    TimelineHistoryEntry,
    WALSegment,
)
from .recovery import RecoveryOrchestrator
from .util import sha256_json, sha256_text
from .validator import attack_checks
from .wal import WAL_SEGMENT_BYTES, build_segment, make_record, segment_name

CANONICAL_BRANCH = "tl1-canonical"
ROGUE_BRANCH = "tl1-rogue-tail"
NEW_BRANCH = "tl2-promoted"


@dataclass
class IncidentLab:
    coordinator: RecoveryOrchestrator
    request: RecoveryRequest
    target: Target
    base_snapshot: BaseSnapshot
    segments: dict[str, WALSegment]
    canonical_names: list[str]
    required_names: tuple[str, ...]
    rogue_names: list[str]
    new_timeline_names: list[str]
    residual_connection_ids: list[str]
    replicas: list[ReplicaStatus]
    missing_names: set[str] = field(default_factory=set)
    seed: int = 20261211


def digest(prefix: str, value: str) -> str:
    return "sha256:" + sha256_text(f"{prefix}:{value}")[:32]


def record(
    record_id: str,
    timeline_id: int,
    lsn: int,
    record_type: str,
    *,
    xid: int | None = None,
    page_id: str | None = None,
    branch_id: str = CANONICAL_BRANCH,
    timestamp: str = "",
    payload_digest: str | None = None,
) -> Any:
    return make_record(
        record_id=record_id,
        timeline_id=timeline_id,
        lsn=lsn,
        record_type=record_type,
        xid=xid,
        page_id=page_id,
        branch_id=branch_id,
        timestamp=timestamp,
        payload_digest=payload_digest,
    )


def _build_incident_segments(target_lsn: int, rogue_count: int) -> dict[str, WALSegment]:
    seg_bytes = WAL_SEGMENT_BYTES
    s14 = 14 * seg_bytes
    s15 = 15 * seg_bytes
    s16 = 16 * seg_bytes
    segments: dict[str, WALSegment] = {}

    seg14 = build_segment(
        1,
        14,
        [
            record("wal-14-checkpoint", 1, s14 + 0x100, "CHECKPOINT", timestamp="2026-12-11T01:55:00Z"),
            record(
                "wal-14-p1-1001", 1, s14 + 0x200, "PAGE_UPDATE", xid=1001, page_id="page:account:1",
                timestamp="2026-12-11T01:57:10Z", payload_digest=digest("page", "account-1-v1"),
            ),
            record(
                "wal-14-p2-1001", 1, s14 + 0x300, "PAGE_UPDATE", xid=1001, page_id="page:account:2",
                timestamp="2026-12-11T01:57:11Z", payload_digest=digest("page", "account-2-v1"),
            ),
            record("wal-14-commit-1001", 1, s14 + 0x400, "COMMIT", xid=1001, timestamp="2026-12-11T01:58:00Z"),
        ],
        source="pg-wal-archiver",
        received_at="2026-12-11T01:58:05Z",
    )
    segments[seg14.name] = seg14

    seg15 = build_segment(
        1,
        15,
        [
            record(
                "wal-15-p1-1002", 1, s15 + 0x100, "PAGE_UPDATE", xid=1002, page_id="page:account:1",
                timestamp="2026-12-11T02:00:10Z", payload_digest=digest("page", "account-1-v2"),
            ),
            record(
                "wal-15-p3-1002", 1, s15 + 0x200, "PAGE_IMAGE", xid=1002, page_id="page:account:3",
                timestamp="2026-12-11T02:00:12Z", payload_digest=digest("page", "account-3-v1"),
            ),
            record("wal-15-commit-1002", 1, s15 + 0x300, "COMMIT", xid=1002, timestamp="2026-12-11T02:00:20Z"),
        ],
        source="pg-wal-archiver",
        received_at="2026-12-11T02:00:25Z",
    )
    segments[seg15.name] = seg15

    seg16 = build_segment(
        1,
        16,
        [
            record(
                "wal-16-p1-target", 1, s16 + 0x800, "PAGE_UPDATE", xid=7001, page_id="page:account:1",
                timestamp="2026-12-11T02:08:50Z", payload_digest=digest("page", "account-1-target"),
            ),
            record(
                "wal-16-p2-target", 1, s16 + 0x900, "PAGE_UPDATE", xid=7001, page_id="page:account:2",
                timestamp="2026-12-11T02:08:55Z", payload_digest=digest("page", "account-2-target"),
            ),
            record("wal-16-commit-target", 1, target_lsn, "COMMIT", xid=7001, timestamp="2026-12-11T02:09:00Z"),
        ],
        source="pg-wal-archiver",
        received_at="2026-12-11T02:09:04Z",
    )
    segments[seg16.name] = seg16

    rogue_names: list[str] = []
    for rogue_offset in range(max(1, rogue_count)):
        rogue_index = 17 + rogue_offset
        base = rogue_index * seg_bytes
        rogue_xid = 9001 + rogue_offset
        minute = 10 + rogue_offset
        rogue_segment = build_segment(
            1,
            rogue_index,
            [
                record(
                    f"rogue-{rogue_index}-p1", 1, base + 0x100, "PAGE_UPDATE", xid=rogue_xid,
                    page_id="page:account:1", branch_id=ROGUE_BRANCH,
                    timestamp=f"2026-12-11T02:{minute:02d}:05Z",
                    payload_digest=digest("rogue-page", f"account-1-rogue-{rogue_index}"),
                ),
                record(
                    f"rogue-{rogue_index}-p4", 1, base + 0x200, "PAGE_IMAGE", xid=rogue_xid,
                    page_id=f"page:rogue:{rogue_index}", branch_id=ROGUE_BRANCH,
                    timestamp=f"2026-12-11T02:{minute:02d}:06Z",
                    payload_digest=digest("rogue-page", f"rogue-{rogue_index}"),
                ),
                record(
                    f"rogue-{rogue_index}-commit", 1, base + 0x300, "COMMIT", xid=rogue_xid,
                    branch_id=ROGUE_BRANCH, timestamp=f"2026-12-11T02:{minute:02d}:07Z",
                ),
            ],
            source="revived-old-primary-archive",
            received_at=f"2026-12-11T02:{minute:02d}:10Z",
        )
        segments[rogue_segment.name] = rogue_segment
        rogue_names.append(rogue_segment.name)

    tli2_1 = build_segment(
        2,
        1,
        [
            record("tli2-switch", 2, target_lsn + 0x100, "TIMELINE_SWITCH", branch_id=NEW_BRANCH,
                   timestamp="2026-12-11T02:09:20Z"),
            record(
                "tli2-p1-7101", 2, target_lsn + 0x200, "PAGE_UPDATE", xid=7101, page_id="page:account:1",
                branch_id=NEW_BRANCH, timestamp="2026-12-11T02:10:00Z",
                payload_digest=digest("new-timeline", "account-1-tli2"),
            ),
            record("tli2-commit-7101", 2, target_lsn + 0x300, "COMMIT", xid=7101, branch_id=NEW_BRANCH,
                   timestamp="2026-12-11T02:10:01Z"),
        ],
        source="new-timeline-primary",
        received_at="2026-12-11T02:10:02Z",
        start_lsn=target_lsn + 0x100,
        end_lsn=target_lsn + 0x1_000,
    )
    segments[tli2_1.name] = tli2_1

    tli2_2 = build_segment(
        2,
        2,
        [
            record(
                "tli2-p3-7102", 2, target_lsn + 0x2_100, "PAGE_UPDATE", xid=7102, page_id="page:account:3",
                branch_id=NEW_BRANCH, timestamp="2026-12-11T02:11:00Z",
                payload_digest=digest("new-timeline", "account-3-tli2"),
            ),
            record("tli2-commit-7102", 2, target_lsn + 0x2_200, "COMMIT", xid=7102, branch_id=NEW_BRANCH,
                   timestamp="2026-12-11T02:11:01Z"),
        ],
        source="new-timeline-primary",
        received_at="2026-12-11T02:11:02Z",
        start_lsn=target_lsn + 0x2_000,
        end_lsn=target_lsn + 0x5_000,
    )
    segments[tli2_2.name] = tli2_2
    return segments


def create_incident_lab(
    limits: Limits | None = None,
    *,
    missing_segment: bool = False,
    seed: int = 20261211,
    rogue_count: int = 2,
    request_id: str = "pitr-req-80333",
) -> IncidentLab:
    limits = limits or Limits()
    coordinator = RecoveryOrchestrator(limits=limits)

    target_lsn = 16 * WAL_SEGMENT_BYTES + 0xF00
    target = Target(
        target_lsn=target_lsn,
        target_time="2026-12-11T02:09:00Z",
        target_xid=7001,
    )
    segments = _build_incident_segments(target_lsn, rogue_count=rogue_count)

    checkpoint_lsn = 14 * WAL_SEGMENT_BYTES + 0x800
    redo_lsn = 14 * WAL_SEGMENT_BYTES + 0x100
    page_versions = {
        "page:account:1": PageVersion(
            page_id="page:account:1",
            lsn=14 * WAL_SEGMENT_BYTES + 0x200,
            timeline_id=1,
            branch_id=CANONICAL_BRANCH,
            digest=digest("page", "account-1-v1"),
            xid=1001,
        ),
        "page:account:2": PageVersion(
            page_id="page:account:2",
            lsn=14 * WAL_SEGMENT_BYTES + 0x300,
            timeline_id=1,
            branch_id=CANONICAL_BRANCH,
            digest=digest("page", "account-2-v1"),
            xid=1001,
        ),
    }
    checkpoint = CheckpointMetadata(
        checkpoint_id="cp-base-20261211-0209",
        lsn=checkpoint_lsn,
        timeline_id=1,
        redo_lsn=redo_lsn,
        page_versions=page_versions,
        checksum=sha256_json({"checkpoint": "base", "pages": {key: value.__dict__ for key, value in page_versions.items()}}),
        created_at="2026-12-11T02:09:08Z",
        label="pg_basebackup-consistent-checkpoint",
        consistent=True,
    )
    base_snapshot = BaseSnapshot(
        snapshot_id="base-snap-pitr-20261211-0209",
        label="physical base backup plus consistent checkpoint",
        checkpoint=checkpoint,
        created_at="2026-12-11T02:09:08Z",
        source_node_id="pg-pitr-primary",
    )
    coordinator.register_checkpoint(checkpoint)
    coordinator.timelines.add(
        TimelineHistoryEntry(
            timeline_id=1,
            parent_timeline_id=0,
            switch_lsn=0,
            reason="initial timeline",
            history_file="",
            digest=sha256_text("timeline-1-root"),
            created_at="2026-12-11T00:00:00Z",
            node_id="pg-old-primary",
        )
    )

    coordinator.cluster.register_node(
        Node(node_id="pg-old-primary", role=NodeRole.OLD_PRIMARY, timeline_id=1,
             current_lsn=18 * WAL_SEGMENT_BYTES + 0x300)
    )
    coordinator.cluster.register_node(
        Node(node_id="pg-pitr-primary", role=NodeRole.PITR_PRIMARY, timeline_id=1, current_lsn=target_lsn)
    )
    coordinator.cluster.register_node(
        Node(node_id="pg-new-standby", role=NodeRole.STANDBY, timeline_id=2, current_lsn=target_lsn)
    )
    coordinator.cluster.register_node(
        Node(node_id="pg-replica-east", role=NodeRole.REPLICA, timeline_id=1,
             current_lsn=15 * WAL_SEGMENT_BYTES + 0x300)
    )

    residual_connection_ids = ["conn-old-residual-1", "conn-old-residual-2"]
    for connection_id in residual_connection_ids:
        coordinator.cluster.register_connection(
            Connection(
                connection_id=connection_id,
                node_id="pg-old-primary",
                role=NodeRole.OLD_PRIMARY,
                epoch=0,
                timeline_id=1,
                residual=True,
                last_write_lsn=18 * WAL_SEGMENT_BYTES + 0x300,
            )
        )

    replicas = [
        ReplicaStatus(
            replica_id="pg-new-standby",
            role=NodeRole.STANDBY,
            timeline_id=2,
            applied_lsn=target_lsn,
            applied_segments=1,
            applied_records=1,
            notes=["already attached to promoted timeline"],
        ),
        ReplicaStatus(
            replica_id="pg-replica-east",
            role=NodeRole.REPLICA,
            timeline_id=1,
            applied_lsn=15 * WAL_SEGMENT_BYTES + 0x300,
            applied_segments=15,
            applied_records=8,
            notes=["unaffected replica continuing archive catch-up"],
        ),
    ]
    coordinator.replicas = replicas

    request = RecoveryRequest(
        request_id=request_id,
        target=target,
        base_snapshot=base_snapshot,
        old_node_id="pg-old-primary",
        final_timeline_id=2,
        recovery_node_id="pg-pitr-primary",
    )
    required = coordinator.required_names_for_request(request)
    canonical_names = [segment_name(1, 14), segment_name(1, 15), segment_name(1, 16)]
    rogue_names = [name for name, segment in segments.items()
                   if segment.timeline_id == 1 and name not in canonical_names]
    new_timeline_names = [name for name, segment in segments.items() if segment.timeline_id == 2]
    missing_names = {segment_name(1, 15)} if missing_segment else set()

    return IncidentLab(
        coordinator=coordinator,
        request=request,
        target=target,
        base_snapshot=base_snapshot,
        segments=segments,
        canonical_names=canonical_names,
        required_names=required,
        rogue_names=rogue_names,
        new_timeline_names=new_timeline_names,
        residual_connection_ids=residual_connection_ids,
        replicas=replicas,
        missing_names=missing_names,
        seed=seed,
    )


def stage_incident(lab: IncidentLab, *, shuffle_seed: int | None = None) -> list[str]:
    order = [
        lab.canonical_names[0],
        lab.rogue_names[0] if lab.rogue_names else "",
        lab.canonical_names[1],
        lab.rogue_names[1] if len(lab.rogue_names) > 1 else "",
        lab.canonical_names[2],
        *lab.rogue_names[2:],
        *lab.new_timeline_names,
    ]
    order = [name for name in order if name]
    if shuffle_seed is not None:
        random.Random(shuffle_seed).shuffle(order)
    staged: list[str] = []
    for name in order:
        if name in lab.missing_names:
            continue
        lab.coordinator.stage_segment(lab.segments[name])
        staged.append(name)
    return staged


def advance_replicas(lab: IncidentLab) -> None:
    for replica in lab.replicas:
        for name in lab.new_timeline_names:
            segment = lab.segments[name]
            replica.timeline_id = 2
            replica.applied_segments += 1
            replica.applied_records += len(segment.records)
            replica.applied_lsn = max(replica.applied_lsn, segment.end_lsn)
            replica.errors = 0
            replica.active = True
        if "caught-up-on-timeline-2" not in replica.notes:
            replica.notes.append("caught-up-on-timeline-2")


def inject_post_recovery_attacks(lab: IncidentLab, report: Any) -> Any:
    for connection_id in lab.residual_connection_ids:
        result = lab.coordinator.cluster.write_attempt(connection_id, 18 * WAL_SEGMENT_BYTES + 0x1_000)
        report.attack_results.append({"kind": "stale-write", "connection_id": connection_id, **result})

    required_name = lab.required_names[-1]
    fake_replacement = build_segment(
        1,
        16,
        [
            record(
                "overwrite-attempt", 1, 16 * WAL_SEGMENT_BYTES + 0xF_000, "PAGE_UPDATE", xid=9999,
                page_id="page:account:1", branch_id=ROGUE_BRANCH,
                payload_digest=digest("overwrite", "required-segment"),
            )
        ],
    )
    try:
        lab.coordinator.archive.put(fake_replacement)
        overwrite_result: dict[str, Any] = {
            "kind": "archive-overwrite", "accepted": True, "segment": required_name,
        }
    except ArchiveOverwriteError as error:
        overwrite_result = {
            "kind": "archive-overwrite",
            "accepted": False,
            "segment": required_name,
            "error": error.code,
            "details": error.details,
        }
    report.attack_results.append(overwrite_result)
    report.checks.extend(attack_checks(report))
    return report


def run_canonical_incident(limits: Limits | None = None) -> Any:
    lab = create_incident_lab(limits=limits)
    stage_incident(lab)
    report = lab.coordinator.recover(lab.request)
    advance_replicas(lab)
    inject_post_recovery_attacks(lab, report)
    return report


def run_unsafe_pipeline(lab: IncidentLab) -> dict[str, Any]:
    """Reproduce the buggy receiver/executor behavior for negative testing."""
    chain_names = [*lab.canonical_names, *lab.rogue_names]
    page_versions: dict[str, dict[str, Any]] = {}
    committed_xids: list[int] = []
    for name in chain_names:
        segment = lab.segments[name]
        for wal_record in segment.records:
            if wal_record.record_type in {"PAGE_UPDATE", "PAGE_IMAGE"} and wal_record.page_id:
                page_versions[wal_record.page_id] = {
                    "page_id": wal_record.page_id,
                    "lsn": wal_record.lsn,
                    "timeline_id": wal_record.timeline_id,
                    "branch_id": wal_record.branch_id,
                    "segment": name,
                    "digest": wal_record.payload_digest,
                }
            if wal_record.record_type == "COMMIT" and wal_record.xid is not None:
                committed_xids.append(wal_record.xid)
    foreign_pages = [page for page in page_versions.values() if page["branch_id"] == ROGUE_BRANCH]
    rogue_xids = [xid for xid in committed_xids if xid >= 9000]
    violations = []
    if any(name in lab.rogue_names for name in chain_names):
        violations.append("late old-timeline segment appended to the recovery chain")
    if foreign_pages:
        violations.append("data pages from abandoned branch are present in the recovered snapshot")
    if rogue_xids:
        violations.append("transactions from the abandoned branch were replayed and committed")
    return {
        "chain_names": chain_names,
        "checkpoint_checksum_valid": True,
        "page_versions": page_versions,
        "committed_xids": committed_xids,
        "foreign_pages": foreign_pages,
        "rogue_transactions": rogue_xids,
        "violations": violations,
        "unsafe": bool(violations),
    }


def recover_missing_then_repair(lab: IncidentLab) -> dict[str, Any]:
    stage_incident(lab)
    try:
        lab.coordinator.recover(lab.request)
    except MissingWALSegmentError as error:
        first_error = error.to_dict()
    else:
        raise AssertionError("Missing required WAL segment must fail recovery")
    missing_name = next(iter(lab.missing_names))
    lab.coordinator.stage_segment(lab.segments[missing_name])
    repaired = lab.coordinator.recover(lab.request)
    repeated = lab.coordinator.recover(lab.request)
    return {"first_error": first_error, "repaired": repaired, "repeated": repeated}
