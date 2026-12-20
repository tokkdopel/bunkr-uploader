"""Persist node cooldowns across CLI invocations without storing account data."""

from __future__ import annotations

import hashlib
import logging
import os
from pathlib import Path
from time import time
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from yarl import URL

logger = logging.getLogger(__name__)
COOLDOWN_SECONDS = 300


def cache_directory() -> Path | None:
    root = os.getenv("LOCALAPPDATA" if os.name == "nt" else "XDG_CACHE_HOME")
    try:
        base = Path(root) if root and Path(root).is_absolute() else Path.home() / ".cache"
    except (OSError, RuntimeError):
        return None
    return base / "bunkr" / "cooldowns"


def _marker(directory: Path, server: URL) -> Path:
    # One empty marker per origin. Its modification time starts the cooldown.
    key = hashlib.sha256(str(server.origin()).encode()).hexdigest()
    return directory / f"{key}.cooldown"


def remaining(directory: Path, server: URL) -> float:
    try:
        age = time() - _marker(directory, server).stat().st_mtime
    except FileNotFoundError:
        return 0
    except OSError:
        logger.debug("Could not read node cooldown cache")
        return 0
    return COOLDOWN_SECONDS - age if 0 <= age < COOLDOWN_SECONDS else 0


def update(directory: Path, server: URL, *, active: bool) -> None:
    marker = _marker(directory, server)
    try:
        if active:
            directory.mkdir(mode=0o700, parents=True, exist_ok=True)
            marker.touch(mode=0o600)
        else:
            marker.unlink(missing_ok=True)
    except OSError:
        logger.debug("Could not update node cooldown cache")
