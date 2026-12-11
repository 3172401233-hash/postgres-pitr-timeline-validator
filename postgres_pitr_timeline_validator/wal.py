"""WAL segment naming, checksums, immutable archive, and completeness lookup."""

from __future__ import annotations

import re
from dataclasses import asdict
from typing import Iterable

from .errors import ArchiveOverwriteError, MissingWALSegmentError, WALIntegrityError
from .limits import Limits, BoundedMetadataTable
from .models import TimelineHistoryEntry, WALRecord, WALSegment
from .util import canonical_json, sha256_json, sha256_text

WAL_SEGMENT_BYTES = 16 * 1024 * 1024
_SEGMENT_NAME_RE = re.compile(r"^([0-9A-Fa-f]{8})([0-9A-Fa-f]{16})$")


def segment_name(timeline_id: int, segment_no: int) -> str:
    return f"{timeline_id:08X}{segment_no:016X}"


def parse_segment_name(name: str) -> tuple[int, int]:
    match = _SEGMENT_NAME_RE.fullmatch(name)
    if not match:
        raise WALIntegrityError(f"Invalid WAL segment name: {name!r}", details={"name": name})
    return int(match.group(1), 16), int(match.group(2), 16)


def history_file_name(timeline_id: int) -> str:
    return f"{timeline_id:08X}.history"


def segment_start_lsn(segment_no: int, segment_bytes: int = WAL_SEGMENT_BYTES) -> int:
    return segment_no * segment_bytes


def segment_end_lsn(segment_no: int, segment_bytes: int = WAL_SEGMENT_BYTES) -> int:
    return (segment_no + 1) * segment_bytes - 1


def segment_no_for_lsn(lsn: int, segment_bytes: int = WAL_SEGMENT_BYTES) -> int:
    return lsn // segment_bytes


def make_record(
    *,
    record_id: str,
    timeline_id: int,
    lsn: int,
    record_type: str,
    xid: int | None = None,
    page_id: str | None = None,
    branch_id: str = "",
    timestamp: str = "",
    payload_digest: str | None = None,
    length: int = 256,
) -> WALRecord:
    digest = payload_digest or sha256_text(f"{record_id}:{lsn}:{record_type}:{page_id or ''}")
    return WALRecord(
        record_id=record_id,
        timeline_id=timeline_id,
        lsn=lsn,
        record_type=record_type,
        xid=xid,
        page_id=page_id,
        payload_digest=digest,
        branch_id=branch_id,
        timestamp=timestamp,
        length=length,
    )


def segment_checksum(segment: WALSegment) -> str:
    payload = {
        "name": segment.name,
        "timeline_id": segment.timeline_id,
        "segment_no": segment.segment_no,
        "start_lsn": segment.start_lsn,
        "end_lsn": segment.end_lsn,
        "size": segment.size,
        "records": [asdict(record) for record in segment.records],
    }
    return sha256_json(payload)


def build_segment(
    timeline_id: int,
    segment_no: int,
    records: Iterable[WALRecord],
    *,
    segment_bytes: int = WAL_SEGMENT_BYTES,
    source: str = "wal-archiver",
    received_at: str = "2026-12-11T02:09:00Z",
    start_lsn: int | None = None,
    end_lsn: int | None = None,
) -> WALSegment:
    ordered = tuple(sorted(records, key=lambda record: (record.lsn, record.record_id)))
    name = segment_name(timeline_id, segment_no)
    start = segment_start_lsn(segment_no, segment_bytes) if start_lsn is None else start_lsn
    end = segment_end_lsn(segment_no, segment_bytes) if end_lsn is None else end_lsn
    size = 512 + sum(record.length for record in ordered)
    provisional = WALSegment(
        name=name,
        timeline_id=timeline_id,
        segment_no=segment_no,
        start_lsn=start,
        end_lsn=end,
        records=ordered,
        sha256="",
        size=size,
        source=source,
        received_at=received_at,
        sealed=True,
    )
    return WALSegment(
        name=name,
        timeline_id=timeline_id,
        segment_no=segment_no,
        start_lsn=start,
        end_lsn=end,
        records=ordered,
        sha256=segment_checksum(provisional),
        size=size,
        source=source,
        received_at=received_at,
        sealed=True,
    )


def verify_segment(segment: WALSegment) -> None:
    parsed_timeline, parsed_number = parse_segment_name(segment.name)
    if parsed_timeline != segment.timeline_id or parsed_number != segment.segment_no:
        raise WALIntegrityError(
            f"Segment identity mismatch for {segment.name}",
            details={"parsed": [parsed_timeline, parsed_number], "stored": [segment.timeline_id, segment.segment_no]},
        )
    if segment.end_lsn < segment.start_lsn:
        raise WALIntegrityError(f"Segment {segment.name} has an invalid LSN range")
    expected = segment_checksum(segment)
    if expected != segment.sha256:
        raise WALIntegrityError(
            f"Checksum mismatch for WAL segment {segment.name}",
            details={"expected": expected, "actual": segment.sha256},
        )
    previous_lsn = -1
    for record in segment.records:
        if record.lsn < previous_lsn:
            raise WALIntegrityError(f"Records in {segment.name} are not LSN ordered")
        if record.timeline_id != segment.timeline_id:
            raise WALIntegrityError(f"Record {record.record_id} has timeline {record.timeline_id} in {segment.name}")
        previous_lsn = record.lsn


class WALArchive:
    """Immutable segment index plus explicit recovery pins and quarantine."""

    def __init__(self, limits: Limits | None = None) -> None:
        self.limits = limits or Limits()
        self.segments: dict[str, WALSegment] = {}
        self.history_files: dict[str, TimelineHistoryEntry] = {}
        self.pins: dict[str, str] = {}
        self.quarantine_reasons: dict[str, str] = {}
        self.quarantine_table = BoundedMetadataTable[WALSegment](
            "quarantine-branch-segments",
            self.limits.max_quarantine_segments,
            self.limits.max_pending_archive_bytes,
        )

    def put(self, segment: WALSegment) -> WALSegment:
        verify_segment(segment)
        existing = self.segments.get(segment.name)
        if existing is not None:
            if existing.sha256 == segment.sha256 and existing == segment:
                return existing
            owner = self.pins.get(segment.name)
            raise ArchiveOverwriteError(
                f"Refusing to overwrite sealed WAL segment {segment.name}",
                details={
                    "segment": segment.name,
                    "existing_digest": existing.sha256,
                    "incoming_digest": segment.sha256,
                    "pinned_by": owner,
                },
            )
        if segment.name in self.pins:
            raise ArchiveOverwriteError(
                f"Refusing to replace pinned WAL segment {segment.name}",
                details={"segment": segment.name, "pinned_by": self.pins[segment.name]},
            )
        self.segments[segment.name] = segment
        return segment

    def quarantine(self, segment: WALSegment, reason: str) -> None:
        verify_segment(segment)
        if segment.name in self.quarantine_table:
            existing = self.quarantine_table[segment.name]
            if existing.sha256 == segment.sha256:
                return
            raise ArchiveOverwriteError(f"Quarantine segment {segment.name} already has a different digest")
        self.quarantine_table.add(segment.name, segment)
        self.quarantine_reasons[segment.name] = reason

    def add_history(self, entry: TimelineHistoryEntry) -> None:
        self.history_files[entry.history_file] = entry

    def get(self, name: str) -> WALSegment | None:
        return self.segments.get(name)

    def pin(self, name: str, owner: str) -> None:
        if name not in self.segments:
            raise KeyError(f"Cannot pin missing WAL segment {name}")
        self.pins[name] = owner

    def unpin_owner(self, owner: str) -> list[str]:
        removed = [name for name, pin_owner in self.pins.items() if pin_owner == owner]
        for name in removed:
            self.pins.pop(name, None)
        return removed

    def is_pinned(self, name: str) -> bool:
        return name in self.pins

    def required_segment_names(
        self,
        timeline_id: int,
        start_lsn: int,
        end_lsn: int,
        segment_bytes: int = WAL_SEGMENT_BYTES,
    ) -> tuple[str, ...]:
        first = segment_no_for_lsn(start_lsn, segment_bytes)
        last = segment_no_for_lsn(end_lsn, segment_bytes)
        if last < first:
            raise ValueError("end LSN is before start LSN")
        return tuple(segment_name(timeline_id, number) for number in range(first, last + 1))

    def availability(self, names: Iterable[str]) -> tuple[list[str], list[str]]:
        missing: list[str] = []
        invalid: list[str] = []
        for name in names:
            segment = self.segments.get(name)
            if segment is None:
                missing.append(name)
                continue
            try:
                verify_segment(segment)
            except WALIntegrityError:
                invalid.append(name)
        return missing, invalid

    def verify_names(self, names: Iterable[str]) -> None:
        missing, invalid = self.availability(names)
        if missing or invalid:
            raise MissingWALSegmentError(missing, invalid=invalid)

    def stats(self) -> dict[str, object]:
        return {
            "archived_segments": len(self.segments),
            "history_files": len(self.history_files),
            "pinned_segments": len(self.pins),
            "quarantine": self.quarantine_table.stats(),
            "archive_metadata_bytes": sum(charged_segment_size(segment) for segment in self.segments.values()),
        }


def charged_segment_size(segment: WALSegment) -> int:
    from .util import charged_size

    return charged_size(segment)


def record_fingerprint(records: Iterable[WALRecord]) -> str:
    return sha256_text(canonical_json([asdict(record) for record in records]))
