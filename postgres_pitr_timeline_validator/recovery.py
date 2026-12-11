"""Strict PITR recovery orchestration and idempotent snapshot construction."""

from __future__ import annotations

import threading
import time
from dataclasses import replace
from typing import Any

from .cluster import ClusterRegistry
from .errors import ForeignBranchError, RecoveryPreconditionError
from .limits import Limits, BoundedMetadataTable, BoundedQueue, BoundedRing
from .models import (
    AppliedPage,
    AppliedTransaction,
    CheckpointMetadata,
    QueueEntry,
    RecoveryPlan,
    RecoveryReport,
    RecoveryRequest,
    RecoveryStatus,
    PageVersion,
    ReplicaStatus,
    RouteDecision,
    RouteResult,
    TimelineHistoryEntry,
    WALRecord,
    WALSegment,
)
from .performance import benchmark_archive_slo, modeled_recovery_seconds
from .timeline import TimelineHistory
from .util import sha256_json
from .validator import build_recovery_checks
from .wal import (
    WAL_SEGMENT_BYTES,
    WALArchive,
    build_segment,  # noqa: F401  (re-exported for scenario convenience)
    history_file_name,
    verify_segment,
)


class RouteScope:
    def __init__(
        self,
        request_id: str,
        parent_timeline_id: int,
        final_timeline_id: int,
        cutoff_lsn: int,
        required_segment_names: tuple[str, ...],
    ) -> None:
        self.request_id = request_id
        self.parent_timeline_id = parent_timeline_id
        self.final_timeline_id = final_timeline_id
        self.cutoff_lsn = cutoff_lsn
        self.required_segment_names = required_segment_names


class RecoveryOrchestrator:
    def __init__(self, limits: Limits | None = None, slo_result: Any = None) -> None:
        self.limits = limits or Limits()
        self.limits.validate()
        self.slo_result = slo_result

        self.archive = WALArchive(self.limits)
        self.timelines = TimelineHistory(self.limits)
        self.cluster = ClusterRegistry()
        self.checkpoints = BoundedMetadataTable[CheckpointMetadata](
            "checkpoint-metadata",
            self.limits.max_checkpoint_records,
            self.limits.max_checkpoint_metadata_bytes,
        )
        self.pending = BoundedQueue[WALSegment](
            "pending-archive-segments",
            self.limits.max_pending_segments,
            self.limits.max_pending_archive_bytes,
        )
        self.recovery_queue = BoundedQueue[QueueEntry](
            "recovery-queue",
            self.limits.max_recovery_queue_entries,
            self.limits.max_recovery_queue_bytes,
        )
        self.events = BoundedRing[dict[str, Any]]("recovery-events", self.limits.max_event_records)

        self.completed: dict[str, RecoveryReport] = {}
        self.active_timeline_id: int | None = None
        self.request_old_node_id: str | None = None
        self.replicas: list[ReplicaStatus] = []
        self.route_history: list[RouteResult] = []
        self._event_seq = 0
        self._lock = threading.RLock()

    def event(self, kind: str, **details: Any) -> None:
        self._event_seq += 1
        self.events.append({"seq": self._event_seq, "kind": kind, **details})

    def register_checkpoint(self, checkpoint: CheckpointMetadata, *, key: str | None = None) -> None:
        self.checkpoints.add(key or f"checkpoint:{checkpoint.checkpoint_id}", checkpoint)

    def stage_segment(self, segment: WALSegment) -> int:
        return self.pending.push(segment)

    def route_segment(self, segment: WALSegment, scope: RouteScope) -> RouteResult:
        verify_segment(segment)
        existing = self.archive.get(segment.name)
        if existing is not None:
            if existing.sha256 == segment.sha256:
                return RouteResult(
                    segment_name=segment.name,
                    decision=RouteDecision.DUPLICATE,
                    reason="identical sealed segment already archived",
                )
            # WALArchive.put raises the typed immutability error.
            self.archive.put(segment)

        if segment.name in scope.required_segment_names:
            self.archive.put(segment)
            return RouteResult(
                segment_name=segment.name,
                decision=RouteDecision.CANONICAL,
                reason="required segment on the single parent recovery chain",
            )

        if segment.timeline_id == scope.parent_timeline_id and segment.start_lsn > scope.cutoff_lsn:
            reason = "late parent-timeline tail starts after the PITR cutoff; belongs to the abandoned branch"
            self.archive.quarantine(segment, reason)
            return RouteResult(
                segment_name=segment.name,
                decision=RouteDecision.QUARANTINED_BRANCH,
                reason=reason,
            )

        if segment.timeline_id == scope.final_timeline_id:
            self.archive.put(segment)
            return RouteResult(
                segment_name=segment.name,
                decision=RouteDecision.NEW_TIMELINE,
                reason="legitimate promoted timeline segment; not part of the pre-promotion replay queue",
            )

        if segment.timeline_id == scope.parent_timeline_id:
            self.archive.put(segment)
            return RouteResult(
                segment_name=segment.name,
                decision=RouteDecision.CANONICAL,
                reason="parent timeline segment outside the requested replay range",
            )

        reason = f"unknown timeline {segment.timeline_id} outside the selected ancestry"
        self.archive.quarantine(segment, reason)
        return RouteResult(
            segment_name=segment.name,
            decision=RouteDecision.QUARANTINED_BRANCH,
            reason=reason,
        )

    def drain_pending(self, scope: RouteScope) -> list[RouteResult]:
        results: list[RouteResult] = []
        while len(self.pending):
            segment = self.pending.pop_left()
            results.append(self.route_segment(segment, scope))
        return results

    def required_names_for_request(self, request: RecoveryRequest) -> tuple[str, ...]:
        checkpoint = request.base_snapshot.checkpoint
        return self.archive.required_segment_names(
            checkpoint.timeline_id,
            checkpoint.redo_lsn,
            request.target.target_lsn,
            WAL_SEGMENT_BYTES,
        )

    def build_plan(self, request: RecoveryRequest, required_names: tuple[str, ...]) -> RecoveryPlan:
        checkpoint = request.base_snapshot.checkpoint
        parent_timeline_id = checkpoint.timeline_id
        queue_entries: list[QueueEntry] = []
        sequence = 0
        record_identities: list[dict[str, Any]] = []

        for segment_name in required_names:
            segment = self.archive.get(segment_name)
            if segment is None:
                continue
            records = [
                record
                for record in segment.records
                if record.timeline_id == parent_timeline_id and record.lsn <= request.target.target_lsn
            ]
            for record in sorted(records, key=lambda item: (item.lsn, item.record_id)):
                queue_entries.append(
                    QueueEntry(
                        sequence=sequence,
                        segment_name=segment_name,
                        record_id=record.record_id,
                        lsn=record.lsn,
                        timeline_id=record.timeline_id,
                        branch_id=record.branch_id,
                        record_type=record.record_type,
                        page_id=record.page_id,
                    )
                )
                sequence += 1
                record_identities.append(
                    {
                        "record_id": record.record_id,
                        "lsn": record.lsn,
                        "digest": record.payload_digest,
                        "branch": record.branch_id,
                    }
                )

        fingerprint_payload = {
            "request_id": request.request_id,
            "base_snapshot_id": request.base_snapshot.snapshot_id,
            "base_checkpoint": checkpoint.checksum,
            "target": request.target.__dict__,
            "parent_timeline_id": parent_timeline_id,
            "final_timeline_id": request.final_timeline_id,
            "segment_bytes": WAL_SEGMENT_BYTES,
            "required_segment_names": list(required_names),
            "records": record_identities,
        }
        fingerprint = sha256_json(fingerprint_payload)
        snapshot_id = f"snap_{fingerprint[:16]}"
        return RecoveryPlan(
            request_id=request.request_id,
            base_snapshot_id=request.base_snapshot.snapshot_id,
            target=request.target,
            parent_timeline_id=parent_timeline_id,
            final_timeline_id=request.final_timeline_id,
            cutoff_lsn=request.target.target_lsn,
            segment_bytes=WAL_SEGMENT_BYTES,
            required_segment_names=required_names,
            queue=tuple(queue_entries),
            fingerprint=fingerprint,
            snapshot_id=snapshot_id,
            created_at=request.created_at,
        )

    def preflight(self, plan: RecoveryPlan, request: RecoveryRequest) -> None:
        old_node = self.cluster.nodes.get(request.old_node_id)
        if old_node is None or old_node.state.value != "fenced":
            raise RecoveryPreconditionError(
                "Old primary must be fenced before WAL preflight",
                details={"old_node_id": request.old_node_id, "state": old_node.state.value if old_node else "missing"},
            )
        missing, invalid = self.archive.availability(plan.required_segment_names)
        if missing or invalid:
            from .errors import MissingWALSegmentError

            raise MissingWALSegmentError(missing, invalid=invalid)
        for name in plan.required_segment_names:
            self.archive.pin(name, owner=request.request_id)
        self.event(
            "preflight-passed",
            required=len(plan.required_segment_names),
            queue_entries=len(plan.queue),
            pins=len(plan.required_segment_names),
        )

    def load_queue(self, plan: RecoveryPlan) -> None:
        for entry in plan.queue:
            self.recovery_queue.push(entry)

    def execute_plan(self, plan: RecoveryPlan, request: RecoveryRequest, routes: list[RouteResult]) -> RecoveryReport:
        wall_started = time.perf_counter()
        self.event("replay-start", queue_size=len(plan.queue))
        applied_records: list[WALRecord] = []
        applied_pages: dict[str, AppliedPage] = {}
        transactions: dict[int, AppliedTransaction] = {}
        transaction_pages: dict[int, set[str]] = {}
        records_by_id: dict[str, WALRecord] = {}

        for name in plan.required_segment_names:
            segment = self.archive.get(name)
            if segment is not None:
                for record in segment.records:
                    records_by_id[record.record_id] = record

        while len(self.recovery_queue):
            entry = self.recovery_queue.pop_left()
            segment = self.archive.get(entry.segment_name)
            if segment is None:
                from .errors import MissingWALSegmentError

                raise MissingWALSegmentError([entry.segment_name])
            verify_segment(segment)
            if entry.timeline_id != plan.parent_timeline_id or entry.lsn > plan.cutoff_lsn:
                raise ForeignBranchError(
                    f"Queue entry {entry.record_id} is outside the selected recovery chain",
                    details={"entry": entry.__dict__, "cutoff": plan.cutoff_lsn},
                )
            if entry.branch_id != "tl1-canonical":
                raise ForeignBranchError(
                    f"Queue entry {entry.record_id} carries abandoned branch {entry.branch_id!r}",
                    details={"record_id": entry.record_id, "branch_id": entry.branch_id},
                )
            record = records_by_id[entry.record_id]
            applied_records.append(record)
            if record.xid is not None and record.page_id:
                transaction_pages.setdefault(record.xid, set()).add(record.page_id)
            if record.record_type in {"PAGE_IMAGE", "PAGE_UPDATE"} and record.page_id:
                previous = applied_pages.get(record.page_id)
                if previous is not None and previous.version_lsn > record.lsn:
                    raise RecoveryPreconditionError(
                        f"Page {record.page_id} version went backwards during ordered replay"
                    )
                applied_pages[record.page_id] = AppliedPage(
                    page_id=record.page_id,
                    digest=record.payload_digest,
                    version_lsn=record.lsn,
                    timeline_id=record.timeline_id,
                    branch_id=record.branch_id,
                    record_id=record.record_id,
                    segment_name=entry.segment_name,
                )
            if record.record_type == "COMMIT" and record.xid is not None:
                page_ids = tuple(sorted(transaction_pages.get(record.xid, set())))
                transactions[record.xid] = AppliedTransaction(
                    xid=record.xid,
                    commit_lsn=record.lsn,
                    timeline_id=record.timeline_id,
                    branch_id=record.branch_id,
                    timestamp=record.timestamp,
                    page_ids=page_ids,
                )
                transaction_pages.pop(record.xid, None)

        target_xid = plan.target.target_xid
        if target_xid is not None and target_xid not in transactions:
            raise RecoveryPreconditionError(
                f"Target transaction xid={target_xid} was not replayed and committed"
            )

        page_versions = {
            page.page_id: PageVersion(
                page_id=page.page_id,
                lsn=page.version_lsn,
                timeline_id=page.timeline_id,
                branch_id=page.branch_id,
                digest=page.digest,
                xid=next((xid for xid, txn in transactions.items() if page.page_id in txn.page_ids), None),
            )
            for page in applied_pages.values()
        }
        end_checkpoint = CheckpointMetadata(
            checkpoint_id=f"end-{request.request_id}",
            lsn=plan.cutoff_lsn,
            timeline_id=plan.parent_timeline_id,
            redo_lsn=request.base_snapshot.checkpoint.redo_lsn,
            page_versions=page_versions,
            checksum=sha256_json({"checkpoint": "end", "pages": {k: v.__dict__ for k, v in page_versions.items()}}),
            created_at=request.created_at,
            label="recovery-target-checkpoint",
            consistent=True,
        )
        self.register_checkpoint(end_checkpoint, key=f"checkpoint:end:{request.request_id}")

        self.event("target-reached", target_lsn=plan.cutoff_lsn, pages=len(applied_pages), transactions=len(transactions))

        history_entry = TimelineHistoryEntry(
            timeline_id=plan.final_timeline_id,
            parent_timeline_id=plan.parent_timeline_id,
            switch_lsn=plan.cutoff_lsn,
            reason=f"PITR target {plan.target.target_time}: {plan.target.name}",
            history_file=history_file_name(plan.final_timeline_id),
            digest="",
            created_at=request.created_at,
            node_id=request.recovery_node_id,
        )
        history_entry = replace(history_entry, digest=TimelineHistory.digest_for(history_entry))
        self.timelines.add(history_entry)
        self.archive.add_history(history_entry)
        self.active_timeline_id = plan.final_timeline_id
        self.event("timeline-promoted", timeline_id=plan.final_timeline_id, history_file=history_entry.history_file)

        slo = self.slo_result or benchmark_archive_slo(limits=self.limits)
        elapsed = modeled_recovery_seconds(len(applied_records), len(plan.required_segment_names))
        memory_stats = self.memory_stats()
        report = RecoveryReport(
            request_id=request.request_id,
            snapshot_id=plan.snapshot_id,
            fingerprint=plan.fingerprint,
            status=RecoveryStatus.COMPLETED,
            final_timeline_id=plan.final_timeline_id,
            elapsed_seconds=elapsed,
            wall_seconds=time.perf_counter() - wall_started,
            plan=plan,
            routes=routes,
            applied_records=applied_records,
            applied_pages=applied_pages,
            committed_transactions=transactions,
            replicas=list(self.replicas),
            checks=[],
            slo=slo,
            memory_stats=memory_stats,
            events=[dict(event) for event in self.events],
        )
        report.checks.extend(build_recovery_checks(report, self))
        if not all(check.ok for check in report.checks):
            failed = [check.name for check in report.checks if not check.ok]
            report.status = RecoveryStatus.FAILED
            raise RecoveryPreconditionError(
                "Recovery completed replay but invariant validation failed",
                details={"failed_checks": failed, "report": report.to_dict()},
            )
        self.completed[request.request_id] = report
        self.event("recovery-completed", snapshot_id=report.snapshot_id, elapsed_seconds=elapsed)
        return report

    def recover(self, request: RecoveryRequest) -> RecoveryReport:
        with self._lock:
            existing = self.completed.get(request.request_id)
            if existing is not None:
                return existing
            self.request_old_node_id = request.old_node_id
            self.event("recovery-request", request_id=request.request_id, target_lsn=request.target.target_lsn)
            self.cluster.fence_node(request.old_node_id, reason="Fence old timeline before PITR chain selection")
            required_names = self.required_names_for_request(request)
            scope = RouteScope(
                request_id=request.request_id,
                parent_timeline_id=request.base_snapshot.checkpoint.timeline_id,
                final_timeline_id=request.final_timeline_id,
                cutoff_lsn=request.target.target_lsn,
                required_segment_names=required_names,
            )
            routes = self.drain_pending(scope)
            self.route_history.extend(routes)
            plan = self.build_plan(request, required_names)
            self.preflight(plan, request)
            self.load_queue(plan)
            return self.execute_plan(plan, request, list(self.route_history))

    def memory_stats(self) -> dict[str, Any]:
        return {
            "timeline_history": self.timelines.stats(),
            "pending_archive_segments": self.pending.stats(),
            "recovery_queue": self.recovery_queue.stats(),
            "checkpoint_metadata": self.checkpoints.stats(),
            "archive": self.archive.stats(),
            "cluster": self.cluster.stats(),
            "events": self.events.stats(),
        }
