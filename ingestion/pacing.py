"""Replay pacing: decide when each message may be sent.

GDELT publishes data in 15-minute batches, and every record in a batch has the same
DATEADDED. For replay we send records one at a time as a continuous stream; only
wall-clock timing changes. Event-time fields in the data are never modified.

Modes:
- unlimited: send as fast as possible (backfill).
- rate N:    a steady N messages/second, ignoring GDELT time. It catches up at most
             _MAX_CATCHUP seconds of lost time. That absorbs OS timer jitter (Windows waits
             can overshoot by ~15 ms), but a long stall does not turn into a large burst.
- speed X:   GDELT time runs X times faster than real time. Batch B starts at
             anchor + (B - first_batch) / X, and its messages are spread evenly over the
             next 900 / X seconds. Gaps in the GDELT data (missing batches) become gaps in
             the stream. If the producer falls behind, it catches up so the simulated clock
             stays correct.
"""
from __future__ import annotations

import time
from datetime import datetime
from typing import Callable

GDELT_BATCH_SECONDS = 900  # 15 minutes
_MIN_WAIT = 0.005  # don't wait for gaps shorter than 5 ms; keeps the average rate, avoids timer jitter
_MAX_CATCHUP = 0.25  # rate mode: most lost time (seconds) that may be made up with a burst


def _parse_ts(ts: str) -> datetime:
    return datetime.strptime(ts, "%Y%m%d%H%M%S")


class Pacer:
    def __init__(self, rate: float | None = None, speed: float | None = None,
                 clock: Callable[[], float] = time.monotonic,
                 wait: Callable[[float], object] = time.sleep):
        if rate is not None and speed is not None:
            raise ValueError("use either rate or speed, not both")
        if (rate is not None and rate <= 0) or (speed is not None and speed <= 0):
            raise ValueError("rate and speed must be positive")
        self.rate, self.speed = rate, speed
        self._clock, self._wait = clock, wait
        self._next: float | None = None  # rate mode: next send slot
        self._anchor: tuple[float, datetime] | None = None  # speed mode: (wall, first batch_ts)
        self._batch_start = 0.0
        self._spacing = 0.0
        self._i = 0
        self.max_lag = 0.0  # seconds behind schedule observed in the current batch (speed mode)

    @property
    def mode(self) -> str:
        return "rate" if self.rate else "speed" if self.speed else "unlimited"

    def describe(self) -> str:
        if self.rate:
            return f"rate={self.rate:g} msg/s"
        if self.speed:
            return f"speed={self.speed:g}x (one GDELT batch per {GDELT_BATCH_SECONDS / self.speed:.2f} s)"
        return "unlimited"

    def start_batch(self, batch_ts: str, n_messages: int) -> None:
        """Call before sending the messages of a batch (speed mode needs the count)."""
        self._i = 0
        self.max_lag = 0.0
        if not self.speed:
            return
        ts = _parse_ts(batch_ts)
        if self._anchor is None:
            self._anchor = (self._clock(), ts)
        wall0, ts0 = self._anchor
        self._batch_start = wall0 + (ts - ts0).total_seconds() / self.speed
        self._spacing = (GDELT_BATCH_SECONDS / self.speed) / max(n_messages, 1)

    def before_send(self) -> None:
        """Block until the next message may be sent."""
        if self.rate:
            now = self._clock()
            target = now if self._next is None else self._next
            self._wait_until(target)
            # Make up small timing losses, but never more than _MAX_CATCHUP seconds' worth.
            self._next = max(target, now - _MAX_CATCHUP) + 1.0 / self.rate
        elif self.speed:
            target = self._batch_start + self._i * self._spacing
            self._i += 1
            self.max_lag = max(self.max_lag, self._clock() - target)
            self._wait_until(target)

    def _wait_until(self, target: float) -> None:
        while (remaining := target - self._clock()) > _MIN_WAIT:
            self._wait(min(remaining, 0.5))
