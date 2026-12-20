from __future__ import annotations

import asyncio
import hashlib
import logging
from collections import Counter, defaultdict
from itertools import chain
from typing import TYPE_CHECKING
from urllib.parse import unquote

from aiohttp import ClientError

if TYPE_CHECKING:
    from bunkr.api import BunkrAPI
    from bunkr.api.responses import ListedUpload
    from bunkr.api.upload import FileUpload
    from bunkr.uploader import FileUploadResult

logger = logging.getLogger(__name__)


def pending_uploads(files: tuple[FileUpload, ...], remote: list[ListedUpload]) -> list[FileUpload]:
    """Subtract the destination's name/size pairs, preserving local upload order."""
    local_names = {(f.name, f.size) for f in files}
    existing = Counter()
    for entry in remote:
        name = entry.original or entry.name
        if name:
            # Older uploads may have URL-encoded names. Prefer a literal match first.
            if (name, entry.size) not in local_names:
                name = unquote(name)
            existing[name, entry.size] += 1

    pending = []
    for file in files:
        # Direct uploads may truncate long filenames, while chunks retain the original.
        for name in (file.name, file.upload_name):
            if existing[name, file.size]:
                existing[name, file.size] -= 1
                break
        else:
            pending.append(file)
    return pending


def deduplicate_uploads(
    files: tuple[FileUpload, ...], pending: list[FileUpload]
) -> list[FileUpload]:
    """Keep one local copy per content, preferring files matched in the destination."""
    counts = Counter(file.size for file in files)
    candidates = {file.size for file in pending if counts[file.size] > 1}
    if not candidates:
        return pending

    pending_paths = {file.path for file in pending}
    matched = (file for file in files if file.path not in pending_paths)
    seen = {}
    unique = []
    # A local copy that already matches the album may sort after a new filename.
    for file in chain(matched, pending):
        if file.size in candidates:
            try:
                with file.path.open("rb") as source:
                    digest = hashlib.file_digest(source, "sha256").digest()
            except OSError:
                # Never discard an upload based on size alone.
                logger.warning("Could not check %s for duplicate content", file.name)
            else:
                key = (file.size, digest)
                if key in seen:
                    if file.path in pending_paths:
                        logger.debug(
                            "Skipping duplicate %s (same content as %s)", file.name, seen[key]
                        )
                    continue
                seen[key] = file.name
        if file.path in pending_paths:
            unique.append(file)
    return unique


def missing_uploads(
    results: list[FileUploadResult], remote: list[ListedUpload]
) -> list[FileUploadResult]:
    """Match each remote file at most once, preferring the returned /f/ identifier."""
    by_slug = {file.slug: file for file in remote if file.slug}
    by_name = defaultdict(list)
    for file in remote:
        for name in {file.original, file.name}:
            if name:
                by_name[unquote(name), file.size].append(file)

    used = set()
    missing = []
    for result in results:
        upload = result.file
        response = result.result.files[0]
        url = response.url
        slug = url.name if url and url.path.startswith("/f/") else None
        match = by_slug.get(slug) if slug else None
        if not match:
            # Some listings omit the slug. A name match must never override a different slug.
            match = next(
                (
                    file
                    for name in (response.name, upload.upload_name)
                    for file in by_name.get((name, upload.size), ())
                    if file.id not in used and not (slug and file.slug)
                ),
                None,
            )
        if match and match.id not in used and match.size == upload.size:
            used.add(match.id)
        else:
            missing.append(result)
    return missing


async def verify_uploads(api: BunkrAPI, results: list[FileUploadResult]) -> bool:
    """Check accepted uploads without retrying any writes or changing album membership."""
    accepted = [result for result in results if result.result.success]
    if not accepted:
        return True

    album_id = accepted[0].file.album_id
    destination = f"album {album_id}" if album_id else "unassigned uploads"
    missing = accepted
    for attempt in range(2):
        if attempt:
            # Newly accepted uploads may take a moment to appear in the listing.
            await asyncio.sleep(1)
        try:
            remote = await api.list_uploads(album_id)
        except (ClientError, TimeoutError, ValueError) as exc:
            if attempt:
                logger.error("Verification incomplete for %s (%s)", destination, type(exc).__name__)
                return False
        else:
            missing = missing_uploads(accepted, remote)
            if not missing:
                break

    for result in missing:
        logger.warning("Missing from %s: %s", destination, result.file.name)
    logger.info(
        "Verified %s | Present: %d/%d | Missing: %d",
        destination,
        len(accepted) - len(missing),
        len(accepted),
        len(missing),
    )
    return not missing
