"""Typed failures for the PITR timeline validator."""

from __future__ import annotations

from typing import Any


class PITRError(Exception):
    """Base class for all expected validator and recovery failures."""

    code = "PITR_ERROR"

    def __init__(self, message: str, *, details: dict[str, Any] | None = None) -> None:
        super().__init__(message)
        self.message = message
        self.details = details or {}

    def to_dict(self) -> dict[str, Any]:
        return {"type": type(self).__name__, "code": self.code, "message": self.message, "details": self.details}


class CapacityExceeded(PITRError):
    code = "CAPACITY_EXCEEDED"


class TimelineConflictError(PITRError):
    code = "TIMELINE_CONFLICT"


class ForeignBranchError(PITRError):
    code = "FOREIGN_BRANCH_PAGE"


class WALIntegrityError(PITRError):
    code = "WAL_INTEGRITY_ERROR"


class MissingWALSegmentError(PITRError):
    code = "MISSING_WAL_SEGMENT"

    def __init__(self, missing: list[str], *, invalid: list[str] | None = None, message: str | None = None) -> None:
        self.missing = tuple(missing)
        self.invalid = tuple(invalid or [])
        detail = ", ".join(self.missing) or ", ".join(self.invalid)
        super().__init__(
            message or f"Recovery blocked before replay: required WAL segment is unavailable or invalid: {detail}",
            details={"missing": list(self.missing), "invalid": list(self.invalid)},
        )


class ArchiveOverwriteError(PITRError):
    code = "ARCHIVE_OVERWRITE_REJECTED"


class FenceViolationError(PITRError):
    code = "FENCE_VIOLATION"


class RecoveryPreconditionError(PITRError):
    code = "RECOVERY_PRECONDITION_FAILED"


class SLOViolationError(PITRError):
    code = "SLO_VIOLATION"
