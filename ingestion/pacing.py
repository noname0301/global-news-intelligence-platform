"""Replay pacing: decide when each message may be sent.

GDELT publishes data in 15-minute batches, and every record in a batch has the same
DATEADDED. For replay we send records one at a time as a continuous stream; only
wall-clock timing changes. Event-time fields in the data are never modified.

Modes:
- unlimited: send as fast as possible (backfill).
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


def _parse_ts(ts: str) -> datetime:
    return datetime.strptime(ts, "%Y%m%d%H%M%S")


class Pacer:
    def __init__(self, speed: float | None = None,
                 clock: Callable[[], float] = time.monotonic,
                 wait: Callable[[float], object] = time.sleep):
        if speed is not None and speed <= 0:
            raise ValueError("speed must be positive")
        self.speed = speed
        self._clock, self._wait = clock, wait
        self._anchor: tuple[float, datetime] | None = None  # (wall clock, first batch_ts)
        self._batch_start = 0.0
        self._spacing = 0.0
        self._i = 0
        self.max_lag = 0.0  # seconds behind schedule observed in the current batch (speed mode)

    def set_speed(self, speed: float | None) -> None:
        """Change the speed between batches (demo control panel). The next batch becomes the new anchor,
        so the stream continues from where it is at the new pace instead of jumping or waiting."""
        if speed is not None and speed <= 0:
            raise ValueError("speed must be positive")
        if speed != self.speed:
            self.speed = speed
            self.restart_clock()

    def restart_clock(self) -> None:
        """Forget the schedule (after a pause): the next batch starts at once, with no catch-up burst."""
        self._anchor = None

    def describe(self) -> str:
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
        if not self.speed:
            return
        target = self._batch_start + self._i * self._spacing
        self._i += 1
        self.max_lag = max(self.max_lag, self._clock() - target)
        while (remaining := target - self._clock()) > _MIN_WAIT:
            self._wait(min(remaining, 0.5))
