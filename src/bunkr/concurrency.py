"""Per-batch policy for uploads without an explicit concurrency limit."""

from dataclasses import dataclass

_SAMPLE_SECONDS = 15
_TIMEOUT_WINDOW = 60
_PROBE_PAUSE = 120
_MIN_REMAINING = 6  # Enough for two waves at the largest automatic limit.
_MIN_GAIN = 1.10
_RATE_CHANGE = 0.20


@dataclass(slots=True)
class _Sample:
    since: float
    files: int = 0
    chunked: int = 0
    size: int = 0
    busy_seconds: float = 0.0


class AdaptiveConcurrency:
    """Try one adjacent limit at a time, always starting with two slots."""

    def __init__(self, now: float) -> None:
        self.limit = 2
        self._sample = _Sample(now)
        self._last_timeout: tuple[str, float] | None = None
        self._backoff = False
        self._baseline: float | None = None
        self._last_probe: tuple[int, float] | None = None
        self._next_probe = now

    def failure(self, host: str, now: float, *, timeout: bool) -> None:
        # Leave an isolated bad node to the per-server cooldown. Only timeouts
        # on different hosts suggest that reducing parallelism might help.
        self._sample = _Sample(now)
        if timeout:
            if self._last_timeout is not None:
                previous, at = self._last_timeout
                if host != previous and now - at <= _TIMEOUT_WINDOW:
                    self._backoff = True
            self._last_timeout = host, now

    def accepted(self, size: int, started: float, now: float, *, chunked: bool) -> None:
        sample = self._sample
        # Exclude transfers spanning a change in parallelism or a failed request.
        if started < sample.since or now <= started or size <= 0:
            return
        sample.size += size
        sample.busy_seconds += now - started
        sample.files += 1
        sample.chunked += chunked

    def adjust(self, now: float, remaining: int) -> str | None:
        """Decide only at slot release, never interrupting active transfers."""
        if remaining <= 0:
            return None
        if self._backoff:
            self._backoff = False
            self._last_timeout = None
            self._sample = _Sample(now)
            self._baseline = None
            self._next_probe = now + _PROBE_PAUSE
            if self.limit > 1:
                self.limit -= 1
                return "Timeouts on multiple servers"
            return None

        sample = self._sample
        if sample.files < self.limit:
            return None

        # Estimate aggregate throughput from completed files and occupied slot
        # time. A burst of simultaneous completions must not inflate the rate.
        rate = self.limit * sample.size / sample.busy_seconds
        # End a clearly losing trial after one wave. Otherwise wait for a
        # longer sample before reacting to a small difference in throughput.
        losing = self._baseline is not None and rate < self._baseline * (1 - _RATE_CHANGE)
        if not losing and (sample.files < 2 * self.limit or now - sample.since < _SAMPLE_SECONDS):
            return None

        target = 1 if sample.chunked * 2 > sample.files else 3
        self._sample = _Sample(now)
        if self.limit == 2:
            if now < self._next_probe or remaining < _MIN_REMAINING:
                return None
            # A rejected probe costs a whole transfer for large files. Revisit
            # it only if the workload or measured two-slot rate has changed.
            if self._last_probe:
                previous, reference = self._last_probe
                if target == previous and abs(rate - reference) < reference * _RATE_CHANGE:
                    return None
            self._last_probe = target, rate
            self._baseline = rate
            self.limit = target
            return "Testing transfer speed"

        if self._baseline is None:
            reason = "Transfers stable again"
        elif target != self.limit:
            reason = "File mix changed"
        elif rate < self._baseline * _MIN_GAIN:
            reason = "No sustained speed gain"
        else:
            return None

        self.limit = 2
        self._baseline = None
        self._next_probe = now + _PROBE_PAUSE
        return reason
