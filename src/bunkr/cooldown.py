"""Persist node cooldowns across CLI invocations without storing account data."""

from __future__ import annotations

import hashlib
import logging
import os
from dataclasses import dataclass
from pathlib import Path
from tempfile import NamedTemporaryFile
from time import time
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from yarl import URL

logger = logging.getLogger(__name__)
COOLDOWN_SECONDS = 300
MAX_COOLDOWN_SECONDS = 1200
RECURRENCE_WINDOW = 300


@dataclass(slots=True)
class Cooldown:
    """Use monotonic deadlines in memory and a wall-clock start time on disk."""

    until: float
    seconds: int = COOLDOWN_SECONDS
    probe_used: bool = False
    marker_time: int | None = None

    def can_probe(self, now: float) -> bool:
        return not self.probe_used and 0 < self.until - now <= self.seconds - COOLDOWN_SECONDS

    def next_duration(self, now: float) -> int:
        if now >= self.until + RECURRENCE_WINDOW:
            return COOLDOWN_SECONDS
        return min(2 * self.seconds, MAX_COOLDOWN_SECONDS)


def cache_directory() -> Path | None:
    root = os.getenv("LOCALAPPDATA" if os.name == "nt" else "XDG_CACHE_HOME")
    try:
        base = Path(root) if root and Path(root).is_absolute() else Path.home() / ".cache"
    except (OSError, RuntimeError):
        return None
    return base / "bunkr" / "cooldowns"


def _marker(directory: Path, server: URL) -> Path:
    key = hashlib.sha256(str(server.origin()).encode()).hexdigest()
    return directory / f"{key}.cooldown"


def restore(directory: Path, server: URL, now: float) -> Cooldown | None:
    try:
        with _marker(directory, server).open("rb") as marker:
            stamp = os.fstat(marker.fileno())
            data = marker.read(16)
    except FileNotFoundError:
        return None
    except OSError:
        logger.debug("Could not read node cooldown cache")
        return None

    # Empty markers from earlier versions represent the initial five minutes.
    seconds = COOLDOWN_SECONDS
    if data:
        duration = data.removesuffix(b":used")
        seconds = int(duration) if duration.isdigit() else 0
        if seconds not in (2 * COOLDOWN_SECONDS, MAX_COOLDOWN_SECONDS):
            return None
    age = time() - stamp.st_mtime
    if not 0 <= age < seconds + RECURRENCE_WINDOW:
        return None
    return Cooldown(now + (seconds - age), seconds, data.endswith(b":used"), stamp.st_mtime_ns)


def save(directory: Path, server: URL, state: Cooldown) -> None:
    marker = _marker(directory, server)
    data = b"" if state.seconds == COOLDOWN_SECONDS else str(state.seconds).encode()
    if state.probe_used:
        data += b":used"
    try:
        directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        tmp = NamedTemporaryFile(dir=directory, delete=False)
        path = Path(tmp.name)
        try:
            with tmp:
                tmp.write(data)
            # Reserving a probe must not restart the original timer.
            if state.marker_time is not None:
                if marker.stat().st_mtime_ns != state.marker_time:
                    return
                os.utime(path, ns=(state.marker_time, state.marker_time))
            stamp = path.stat().st_mtime_ns
            path.replace(marker)
            state.marker_time = stamp
        finally:
            path.unlink(missing_ok=True)
    except OSError:
        logger.debug("Could not update node cooldown cache")


def clear(directory: Path, server: URL, state: Cooldown) -> None:
    if state.marker_time is None:
        return
    marker = _marker(directory, server)
    try:
        if marker.stat().st_mtime_ns == state.marker_time:
            marker.unlink()
    except FileNotFoundError:
        pass
    except OSError:
        logger.debug("Could not clear node cooldown cache")
