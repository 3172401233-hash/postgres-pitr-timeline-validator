"""Small deterministic serialization and hashing helpers."""

from __future__ import annotations

import hashlib
import json
from dataclasses import asdict, is_dataclass
from datetime import datetime
from enum import Enum
from typing import Any


def json_default(value: Any) -> Any:
    if isinstance(value, Enum):
        return value.value
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, (bytes, bytearray)):
        return value.hex()
    if is_dataclass(value):
        return asdict(value)
    raise TypeError(f"Object of type {type(value).__name__} is not JSON serializable")


def canonical_json(value: Any) -> str:
    return json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        default=json_default,
    )


def sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def sha256_json(value: Any) -> str:
    return sha256_text(canonical_json(value))


def charged_size(value: Any, fixed_overhead: int = 64) -> int:
    """Return a conservative logical memory charge for a metadata object.

    The model intentionally charges canonical JSON bytes plus a fixed per-object
    overhead. It is a deterministic admission-control unit, not a claim about
    exact Python RSS.
    """
    if isinstance(value, (bytes, bytearray)):
        return len(value) + fixed_overhead
    if isinstance(value, str):
        return len(value.encode("utf-8")) + fixed_overhead
    return len(canonical_json(value).encode("utf-8")) + fixed_overhead


def format_lsn(lsn: int) -> str:
    return f"{lsn >> 32:X}/{lsn & 0xFFFFFFFF:08X}"
