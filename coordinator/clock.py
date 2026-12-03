"""Deterministic virtual-time primitives.

The simulation runs on integer virtual seconds. A :class:`SlidingWindow` is
shared in semantics between the coordinator's admission gate and the storage
backend's per-minute mount quota, so the gate can never promise capacity the
storage side would reject.
"""
from __future__ import annotations

from collections import deque


class SlidingWindow:
    """Count of events in the last ``window_seconds`` seconds.

    An event at time ``t`` is inside the window for queries at ``now`` while
    ``t > now - window_seconds`` (i.e. the interval is ``(now-W, now]``).
    """

    def __init__(self, limit: int, window_seconds: int = 60) -> None:
        self.limit = limit
        self.window = window_seconds
        self._events: deque[int] = deque()

    def _evict(self, now: int) -> None:
        cutoff = now - self.window
        while self._events and self._events[0] <= cutoff:
            self._events.popleft()

    def count(self, now: int) -> int:
        self._evict(now)
        return len(self._events)

    def remaining(self, now: int) -> int:
        return max(0, self.limit - self.count(now))

    def try_acquire(self, now: int) -> bool:
        """Reserve one slot at ``now``; return False if the quota is full."""
        self._evict(now)
        if len(self._events) >= self.limit:
            return False
        self._events.append(now)
        return True

    def snapshot(self, now: int) -> list[int]:
        self._evict(now)
        return list(self._events)


class IdGenerator:
    """Stable, readable unique ids (no uuid randomness -> reproducible runs)."""

    def __init__(self, prefix: str) -> None:
        self.prefix = prefix
        self._n = 0

    def next(self) -> str:
        self._n += 1
        return f"{self.prefix}-{self._n:04d}"
