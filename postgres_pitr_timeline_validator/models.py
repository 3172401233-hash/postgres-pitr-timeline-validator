"""Domain objects for the PITR timeline reference model."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class NodeRole(str, Enum):
    OLD_PRIMARY = "old_primary"
    PITR_PRIMARY = "pitr_primary"
    STANDBY = "standby"
    REPLICA = "replica"
    ARCHIVER = "archiver"


class NodeState(str, Enum):
    RUNNING = "running"
    FENCED = "fenced"
    STOPPED = "stopped"


class ConnectionState(str, Enum):
    ACTIVE = "active"
    FENCED = "fenced"
    CLOSED = "closed"


class RouteDecision(str, Enum):
    CANONICAL = "canonical"
    NEW_TIMELINE = "new_timeline"
    QUARANTINED_BRANCH = "quarantined_branch"
    DUPLICATE = "duplicate"
    REJECTED = "rejected"


class RecoveryStatus(str, Enum):
    CREATED = "created"
    FENCING = "fencing"
    PLANNING = "planning"
    PREFLIGHT_FAILED = "preflight_failed"
    REPLAYING = "replaying"
    VERIFYING = "verifying"
    PROMOTING = "promoting"
    COMPLETED = "completed"
    FAILED = "failed"


@dataclass(frozen=True)
class Target:
    target_lsn: int
    target_time: str
    target_xid: int | None = 7001
    name: str = "consistent-point-before-rogue-tail"


@dataclass(frozen=True)
class WALRecord:
    record_id: str
    timeline_id: int
    lsn: int
    record_type: str
    xid: int | None = None
    page_id: str | None = None
    payload_digest: str = ""
    branch_id: str = ""
    timestamp: str = ""
    length: int = 256


@dataclass(frozen=True)
class WALSegment:
    name: str
    timeline_id: int
    segment_no: int
    start_lsn: int
    end_lsn: int
    records: tuple[WALRecord, ...]
    sha256: str
    size: int
    source: str = "wal-archiver"
    received_at: str = ""
    sealed: bool = True


@dataclass(frozen=True)
class PageVersion:
    page_id: str
    lsn: int
    timeline_id: int
    branch_id: str
    digest: str
    xid: int | None = None


@dataclass(frozen=True)
class CheckpointMetadata:
    checkpoint_id: str
    lsn: int
    timeline_id: int
    redo_lsn: int
    page_versions: dict[str, PageVersion]
    checksum: str
    created_at: str
    label: str = "online-checkpoint"
    consistent: bool = True


@dataclass(frozen=True)
class BaseSnapshot:
    snapshot_id: str
    label: str
    checkpoint: CheckpointMetadata
    created_at: str
    source_node_id: str


@dataclass(frozen=True)
class TimelineHistoryEntry:
    timeline_id: int
    parent_timeline_id: int
    switch_lsn: int
    reason: str
    history_file: str
    digest: str
    created_at: str
    node_id: str


@dataclass
class Node:
    node_id: str
    role: NodeRole
    timeline_id: int
    state: NodeState = NodeState.RUNNING
    fence_epoch: int = 0
    current_lsn: int = 0


@dataclass
class Connection:
    connection_id: str
    node_id: str
    role: NodeRole
    epoch: int
    timeline_id: int
    state: ConnectionState = ConnectionState.ACTIVE
    residual: bool = False
    last_write_lsn: int | None = None


@dataclass(frozen=True)
class QueueEntry:
    sequence: int
    segment_name: str
    record_id: str
    lsn: int
    timeline_id: int
    branch_id: str
    record_type: str
    page_id: str | None = None


@dataclass(frozen=True)
class RecoveryPlan:
    request_id: str
    base_snapshot_id: str
    target: Target
    parent_timeline_id: int
    final_timeline_id: int
    cutoff_lsn: int
    segment_bytes: int
    required_segment_names: tuple[str, ...]
    queue: tuple[QueueEntry, ...]
    fingerprint: str
    snapshot_id: str
    created_at: str


@dataclass(frozen=True)
class RouteResult:
    segment_name: str
    decision: RouteDecision
    reason: str
    queued_for_recovery: bool = False


@dataclass(frozen=True)
class AppliedPage:
    page_id: str
    digest: str
    version_lsn: int
    timeline_id: int
    branch_id: str
    record_id: str
    segment_name: str


@dataclass(frozen=True)
class AppliedTransaction:
    xid: int
    commit_lsn: int
    timeline_id: int
    branch_id: str
    timestamp: str
    page_ids: tuple[str, ...]


@dataclass
class ReplicaStatus:
    replica_id: str
    role: NodeRole
    timeline_id: int
    applied_lsn: int
    applied_segments: int = 0
    applied_records: int = 0
    errors: int = 0
    active: bool = True
    notes: list[str] = field(default_factory=list)


@dataclass(frozen=True)
class Check:
    name: str
    ok: bool
    detail: str
    category: str = "invariant"

    def to_dict(self) -> dict[str, Any]:
        return {"name": self.name, "ok": self.ok, "detail": self.detail, "category": self.category}


@dataclass(frozen=True)
class ArchiveSLO:
    samples: int
    baseline_throughput_ops_s: float
    protected_throughput_ops_s: float
    throughput_ratio: float
    baseline_p99_ns: float
    protected_p99_ns: float
    p99_ratio: float
    throughput_floor: float
    p99_limit_ratio: float
    ok: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "samples": self.samples,
            "baseline_throughput_ops_s": round(self.baseline_throughput_ops_s, 3),
            "protected_throughput_ops_s": round(self.protected_throughput_ops_s, 3),
            "throughput_ratio": round(self.throughput_ratio, 6),
            "baseline_p99_ns": round(self.baseline_p99_ns, 3),
            "protected_p99_ns": round(self.protected_p99_ns, 3),
            "p99_ratio": round(self.p99_ratio, 6),
            "throughput_floor": self.throughput_floor,
            "p99_limit_ratio": self.p99_limit_ratio,
            "ok": self.ok,
        }


@dataclass
class RecoveryRequest:
    request_id: str
    target: Target
    base_snapshot: BaseSnapshot
    old_node_id: str
    final_timeline_id: int = 2
    recovery_node_id: str = "pg-pitr-primary"
    created_at: str = "2026-12-11T02:09:09Z"


@dataclass
class RecoveryReport:
    request_id: str
    snapshot_id: str
    fingerprint: str
    status: RecoveryStatus
    final_timeline_id: int
    elapsed_seconds: float
    wall_seconds: float
    plan: RecoveryPlan
    routes: list[RouteResult]
    applied_records: list[WALRecord]
    applied_pages: dict[str, AppliedPage]
    committed_transactions: dict[int, AppliedTransaction]
    replicas: list[ReplicaStatus]
    checks: list[Check]
    slo: ArchiveSLO | None
    memory_stats: dict[str, Any]
    attack_results: list[dict[str, Any]] = field(default_factory=list)
    events: list[dict[str, Any]] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return self.status is RecoveryStatus.COMPLETED and all(check.ok for check in self.checks)

    def to_dict(self) -> dict[str, Any]:
        return {
            "request_id": self.request_id,
            "snapshot_id": self.snapshot_id,
            "fingerprint": self.fingerprint,
            "status": self.status.value,
            "ok": self.ok,
            "final_timeline_id": self.final_timeline_id,
            "elapsed_seconds": round(self.elapsed_seconds, 6),
            "wall_seconds": round(self.wall_seconds, 6),
            "routes": [route.__dict__ | {"decision": route.decision.value} for route in self.routes],
            "applied_record_count": len(self.applied_records),
            "applied_pages": {key: value.__dict__ for key, value in self.applied_pages.items()},
            "committed_transactions": {str(key): value.__dict__ for key, value in self.committed_transactions.items()},
            "replicas": [replica.__dict__ | {"role": replica.role.value} for replica in self.replicas],
            "checks": [check.to_dict() for check in self.checks],
            "slo": self.slo.to_dict() if self.slo else None,
            "memory_stats": self.memory_stats,
            "attack_results": self.attack_results,
            "events": self.events[-100:],
            "plan": {
                "request_id": self.plan.request_id,
                "base_snapshot_id": self.plan.base_snapshot_id,
                "target_lsn": self.plan.target.target_lsn,
                "target_time": self.plan.target.target_time,
                "parent_timeline_id": self.plan.parent_timeline_id,
                "final_timeline_id": self.plan.final_timeline_id,
                "required_segment_names": list(self.plan.required_segment_names),
                "queue_size": len(self.plan.queue),
                "fingerprint": self.plan.fingerprint,
                "snapshot_id": self.plan.snapshot_id,
            },
        }
