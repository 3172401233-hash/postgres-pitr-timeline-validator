"""Timeline history and single-chain lineage selection."""

from __future__ import annotations

from .limits import Limits, BoundedMetadataTable
from .models import TimelineHistoryEntry
from .util import format_lsn, sha256_json
from .errors import TimelineConflictError


class TimelineHistory:
    """Bounded timeline history table with parent-lineage validation."""

    def __init__(self, limits: Limits | None = None) -> None:
        self.limits = limits or Limits()
        self.table = BoundedMetadataTable[TimelineHistoryEntry](
            "timeline-history",
            self.limits.max_timeline_records,
            self.limits.max_timeline_history_bytes,
        )

    def add(self, entry: TimelineHistoryEntry) -> TimelineHistoryEntry:
        key = str(entry.timeline_id)
        existing = self.table.get(key)
        if existing is not None:
            if existing.digest == entry.digest:
                return existing
            raise TimelineConflictError(
                f"Timeline {entry.timeline_id} already has a different history record",
                details={"existing": existing.digest, "incoming": entry.digest},
            )
        if entry.timeline_id > 1 and entry.parent_timeline_id != 0:
            parent = self.table.get(str(entry.parent_timeline_id))
            if parent is None:
                raise TimelineConflictError(
                    f"Timeline {entry.timeline_id} references missing parent timeline {entry.parent_timeline_id}",
                    details={"timeline": entry.timeline_id, "parent": entry.parent_timeline_id},
                )
        self.table.add(key, entry)
        return entry

    def get(self, timeline_id: int) -> TimelineHistoryEntry | None:
        return self.table.get(str(timeline_id))

    def chain(self, timeline_id: int) -> list[TimelineHistoryEntry]:
        chain: list[TimelineHistoryEntry] = []
        seen: set[int] = set()
        current = timeline_id
        while current != 0:
            if current in seen:
                raise TimelineConflictError(f"Cycle detected in timeline ancestry at {current}")
            seen.add(current)
            entry = self.get(current)
            if entry is None:
                raise TimelineConflictError(f"Missing timeline history for timeline {current}")
            chain.append(entry)
            current = entry.parent_timeline_id
        return list(reversed(chain))

    def history_text(self, entry: TimelineHistoryEntry) -> str:
        return (
            f"{entry.parent_timeline_id:08X}\t{format_lsn(entry.switch_lsn)}\t"
            f"recovery-target={entry.reason}\n"
        )

    @staticmethod
    def digest_for(entry: TimelineHistoryEntry) -> str:
        return sha256_json(
            {
                "timeline_id": entry.timeline_id,
                "parent_timeline_id": entry.parent_timeline_id,
                "switch_lsn": entry.switch_lsn,
                "reason": entry.reason,
                "history_file": entry.history_file,
                "created_at": entry.created_at,
                "node_id": entry.node_id,
            }
        )

    def stats(self) -> dict[str, object]:
        return self.table.stats()
