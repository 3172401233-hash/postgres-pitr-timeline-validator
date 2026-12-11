"""Deterministic PostgreSQL PITR timeline safety validator.

The package is a offline reference model and acceptance harness. It does not
connect to PostgreSQL, archive storage, or the operating system WAL directory.
"""

from .acceptance import run_acceptance
from .errors import (
    ArchiveOverwriteError,
    CapacityExceeded,
    FenceViolationError,
    ForeignBranchError,
    MissingWALSegmentError,
    PITRError,
    RecoveryPreconditionError,
    WALIntegrityError,
)
from .models import RecoveryRequest, Target
from .scenario import create_incident_lab, run_canonical_incident

__version__ = "1.0.0"

__all__ = [
    "ArchiveOverwriteError",
    "CapacityExceeded",
    "FenceViolationError",
    "ForeignBranchError",
    "MissingWALSegmentError",
    "PITRError",
    "RecoveryPreconditionError",
    "RecoveryRequest",
    "Target",
    "WALIntegrityError",
    "create_incident_lab",
    "run_acceptance",
    "run_canonical_incident",
    "__version__",
]
