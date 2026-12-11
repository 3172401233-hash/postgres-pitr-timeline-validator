"""Hard capacity and SLO limits used by every unbounded-looking collection."""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass
from typing import Generic, Iterable, Iterator, TypeVar

from .errors import CapacityExceeded
from .util import charged_size

T = TypeVar("T")


@dataclass(frozen=True)
class Limits:
    """Capacity contract for the four metadata structures named in the task."""

    max_timeline_records: int = 32
    max_timeline_history_bytes: int = 131_072

    max_pending_segments: int = 256
    max_pending_archive_bytes: int = 4 * 1024 * 1024

    max_recovery_queue_entries: int = 1_024
    max_recovery_queue_bytes: int = 4 * 1024 * 1024

    max_checkpoint_records: int = 256
    max_checkpoint_metadata_bytes: int = 262_144

    max_quarantine_segments: int = 128
    max_event_records: int = 1_000
    max_latency_samples: int = 4_096

    recovery_deadline_seconds: float = 10.0
    archive_throughput_floor_ratio: float = 0.80
    p99_increase_limit_ratio: float = 0.15

    def validate(self) -> None:
        for name, value in self.__dict__.items():
            if isinstance(value, int) and value <= 0 and name.startswith("max_"):
                raise ValueError(f"{name} must be positive")
        if not 0 < self.archive_throughput_floor_ratio <= 1:
            raise ValueError("archive throughput floor must be in (0, 1]")
        if self.p99_increase_limit_ratio < 0:
            raise ValueError("p99 increase limit must be non-negative")


class MemoryAccountant:
    """Byte admission control with deterministic logical charges."""

    def __init__(self, limit_bytes: int, name: str) -> None:
        if limit_bytes < 0:
            raise ValueError("limit_bytes must be non-negative")
        self.name = name
        self.limit_bytes = limit_bytes
        self.used_bytes = 0

    def reserve(self, size: int) -> int:
        if size < 0:
            raise ValueError("size must be non-negative")
        if self.used_bytes + size > self.limit_bytes:
            raise CapacityExceeded(
                f"{self.name} memory cap exceeded: {self.used_bytes + size} bytes > {self.limit_bytes}",
                details={
                    "component": self.name,
                    "used_bytes": self.used_bytes,
                    "requested_bytes": size,
                    "limit_bytes": self.limit_bytes,
                },
            )
        self.used_bytes += size
        return size

    def charge(self, value: object) -> int:
        return self.reserve(charged_size(value))

    def release(self, size: int) -> None:
        self.used_bytes = max(0, self.used_bytes - size)

    def stats(self) -> dict[str, int]:
        return {"used_bytes": self.used_bytes, "limit_bytes": self.limit_bytes, "remaining_bytes": self.limit_bytes - self.used_bytes}


class BoundedMetadataTable(Generic[T]):
    """Dict-like metadata table with both entry-count and byte budgets."""

    def __init__(self, name: str, max_entries: int, max_bytes: int) -> None:
        self.name = name
        self.max_entries = max_entries
        self.accountant = MemoryAccountant(max_bytes, name)
        self._items: dict[str, T] = {}
        self._sizes: dict[str, int] = {}

    def add(self, key: str, value: T, *, replace: bool = False) -> int:
        if key in self._items:
            if not replace:
                raise KeyError(f"{self.name} already contains {key!r}")
            self.accountant.release(self._sizes[key])
        size = charged_size(value)
        if key not in self._items and len(self._items) >= self.max_entries:
            raise CapacityExceeded(
                f"{self.name} entry cap exceeded: {len(self._items)} >= {self.max_entries}",
                details={"component": self.name, "max_entries": self.max_entries, "key": key},
            )
        self.accountant.reserve(size)
        self._items[key] = value
        self._sizes[key] = size
        return size

    def get(self, key: str, default: T | None = None) -> T | None:
        return self._items.get(key, default)

    def __getitem__(self, key: str) -> T:
        return self._items[key]

    def __contains__(self, key: object) -> bool:
        return key in self._items

    def __len__(self) -> int:
        return len(self._items)

    def __iter__(self) -> Iterator[str]:
        return iter(self._items)

    def items(self) -> Iterable[tuple[str, T]]:
        return self._items.items()

    def keys(self) -> Iterable[str]:
        return self._items.keys()

    def values(self) -> Iterable[T]:
        return self._items.values()

    def stats(self) -> dict[str, int | str]:
        return {"name": self.name, "entries": len(self._items), "max_entries": self.max_entries, **self.accountant.stats()}


class BoundedQueue(Generic[T]):
    """FIFO queue that rejects overflow instead of silently dropping work."""

    def __init__(self, name: str, max_entries: int, max_bytes: int) -> None:
        self.name = name
        self.max_entries = max_entries
        self.accountant = MemoryAccountant(max_bytes, name)
        self._items: deque[T] = deque()
        self._sizes: deque[int] = deque()

    def push(self, item: T) -> int:
        size = charged_size(item)
        if len(self._items) >= self.max_entries:
            raise CapacityExceeded(
                f"{self.name} queue entry cap exceeded: {len(self._items)} >= {self.max_entries}",
                details={"component": self.name, "max_entries": self.max_entries},
            )
        self.accountant.reserve(size)
        self._items.append(item)
        self._sizes.append(size)
        return size

    def pop_left(self) -> T:
        if not self._items:
            raise IndexError(f"{self.name} is empty")
        item = self._items.popleft()
        self.accountant.release(self._sizes.popleft())
        return item

    def peek(self) -> T:
        return self._items[0]

    def __len__(self) -> int:
        return len(self._items)

    def __iter__(self) -> Iterator[T]:
        return iter(self._items)

    def stats(self) -> dict[str, int | str]:
        return {"name": self.name, "entries": len(self._items), "max_entries": self.max_entries, **self.accountant.stats()}


class BoundedRing(Generic[T]):
    """Fixed-capacity event ring; oldest events are evicted."""

    def __init__(self, name: str, max_entries: int) -> None:
        self.name = name
        self.max_entries = max_entries
        self._items: deque[T] = deque(maxlen=max_entries)

    def append(self, item: T) -> None:
        self._items.append(item)

    def __len__(self) -> int:
        return len(self._items)

    def __iter__(self) -> Iterator[T]:
        return iter(self._items)

    def stats(self) -> dict[str, int | str]:
        return {"name": self.name, "entries": len(self._items), "max_entries": self.max_entries}
