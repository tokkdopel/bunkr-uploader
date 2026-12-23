from __future__ import annotations

import asyncio
import hashlib
import logging
from collections import Counter, defaultdict
from dataclasses import dataclass
from itertools import chain
from typing import TYPE_CHECKING
from urllib.parse import unquote

from aiohttp import ClientError

from bunkr.api.errors import UploadSyncError

if TYPE_CHECKING:
    from bunkr.api import BunkrAPI
    from bunkr.api.responses import ListedUpload
    from bunkr.api.upload import FileUpload
    from bunkr.uploader import FileUploadResult

logger = logging.getLogger(__name__)


def matches_upload(upload: FileUpload, entry: ListedUpload) -> bool:
    """Check a single destination entry after a potentially committed write."""
    name = entry.original or entry.name
    if not name or entry.size != upload.size:
        return False
    names = (upload.name, upload.upload_name)
    return name in names or unquote(name) in names


def pending_uploads(files: tuple[FileUpload, ...], remote: list[ListedUpload]) -> list[FileUpload]:
    """Subtract the destination's name/size pairs, preserving local upload order."""
    local_names = {(name, f.size) for f in files for name in {f.name, f.upload_name}}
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
    matched_digests = defaultdict(set)
    seen = {}
    unique = []
    # A local copy that already matches the album may sort after a new filename.
    for file in chain(matched, pending):
        if file.size in candidates:
            is_pending = file.path in pending_paths
            names = {file.name, file.upload_name}
            try:
                with file.path.open("rb") as source:
                    digest = hashlib.file_digest(source, "sha256").digest()
            except OSError:
                digest = None
                logger.warning("Could not check %s for duplicate content", file.name)
            # Sync assigned matching rows in scan order. A partial group of
            # homonyms is safe only when the local copies are interchangeable.
            if not is_pending:
                for name in names:
                    matched_digests[name, file.size].add(digest)
                    matched_digests[unquote(name), file.size].add(digest)
            else:
                for name in names:
                    matches = matched_digests.get((name, file.size))
                    if matches and (digest is None or matches != {digest}):
                        raise UploadSyncError(
                            f"Cannot resume {file.name}: same name and size but uncertain "
                            "content. Check the destination and rename the missing file. "
                            "No files sent."
                        )
            if digest is not None:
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
    results: list[FileUploadResult],
    remote: list[ListedUpload],
    *,
    initial_ids: set[int] | None = None,
) -> list[FileUploadResult]:
    """Block automatic retries if any accepted file lacks an exact match."""
    missing, mismatches, _, _ = _match_uploads(results, remote, initial_ids)
    return missing + [result for result, _ in mismatches]


def _match_uploads(
    results: list[FileUploadResult], remote: list[ListedUpload], initial_ids: set[int] | None
) -> tuple[list[FileUploadResult], list[tuple[FileUploadResult, int]], set[int], int]:
    initial_ids = initial_ids or set()
    local_names = {
        (name, r.file.size) for r in results for name in {r.file.name, r.file.upload_name}
    }
    by_id = {}
    by_slug = defaultdict(list)
    by_name = defaultdict(list)
    for file in remote:
        if file.slug:
            by_slug[file.slug].append(file)
        # Only a successful upload response can identify a reused file.
        # Names and IDs recovered from a listing must refer to new entries.
        if file.id in initial_ids:
            continue
        by_id[file.id] = file
        for name in {file.original, file.name}:
            if name:
                key = name if (name, file.size) in local_names else unquote(name)
                by_name[key, file.size].append(file)

    used = set()
    reused = 0
    missing = []
    mismatches = []
    fallback = []
    for result in results:
        if not result.result.files:
            missing.append(result)
            continue
        response = result.result.files[0]
        url = response.url
        if response.recovered_id is not None:
            match = by_id.get(response.recovered_id)
        else:
            slug = url.name if url and url.name and url.raw_path == f"/f/{url.name}" else None
            candidates = by_slug.get(slug) if slug else None
            if not candidates:
                fallback.append((result, slug))
                continue
            if len(candidates) != 1:
                missing.append(result)
                continue
            match = candidates[0]
            if match.id in initial_ids and (
                not result.result.success
                or not response.success
                or not url
                or url.scheme != "https"
                or str(match.albumid or "") != (result.file.album_id or "")
            ):
                missing.append(result)
                continue
        if not match or match.id in used:
            missing.append(result)
            continue
        used.add(match.id)
        # Only an ID or slug can identify an upload independently of its size.
        if match.size != result.file.size:
            mismatches.append((result, match.size))
        elif match.id in initial_ids:
            reused += 1

    # Reserve all identified rows before matching names, even if their sizes differ.
    for result, slug in fallback:
        upload = result.file
        match = next(
            (
                file
                for name in (result.result.files[0].name, upload.name, upload.upload_name)
                for file in by_name.get((name, upload.size), ())
                if file.id not in used and not (slug and file.slug)
            ),
            None,
        )
        if match:
            used.add(match.id)
        else:
            missing.append(result)
    return missing, mismatches, used, reused


@dataclass(frozen=True, slots=True)
class Verification:
    present: int
    verified_bytes: int
    missing: int = 0
    mismatches: int = 0
    extra: int = 0
    reused: int = 0

    @property
    def ok(self) -> bool:
        return not (self.missing or self.mismatches or self.extra)


async def verify_uploads(
    api: BunkrAPI, results: list[FileUploadResult], *, initial_ids: set[int] | None = None
) -> bool:
    report = await check_uploads(api, results, initial_ids=initial_ids)
    return report is not None and report.ok


async def check_uploads(
    api: BunkrAPI, results: list[FileUploadResult], *, initial_ids: set[int] | None = None
) -> Verification | None:
    """Return the final destination check, or None if the listing was incomplete."""
    accepted = [result for result in results if result.result.success]
    if not accepted:
        return Verification(0, 0)

    album_id = accepted[0].file.album_id
    destination = f"album {album_id}" if album_id else "unassigned uploads"
    names = {(name, r.file.size) for r in accepted for name in {r.file.name, r.file.upload_name}}
    missing = accepted
    mismatches = []
    extra = set()
    for attempt in range(2):
        if attempt:
            # Newly accepted uploads may take a moment to appear in the listing.
            await asyncio.sleep(1)
        try:
            remote = await api.list_uploads(album_id)
        except (ClientError, TimeoutError, ValueError) as exc:
            if attempt:
                logger.error("Verification incomplete for %s (%s)", destination, type(exc).__name__)
                return None
        else:
            missing, mismatches, used, reused = _match_uploads(accepted, remote, initial_ids)
            if initial_ids is not None:
                extra = {
                    row.id
                    for row in remote
                    if row.id not in initial_ids
                    and row.id not in used
                    and (name := row.original or row.name)
                    and ((name, row.size) in names or (unquote(name), row.size) in names)
                }
            if not missing and not mismatches:
                break

    for result in missing:
        logger.warning("Missing from %s: %s", destination, result.file.name)
    for result, size in mismatches:
        logger.warning(
            "Size mismatch in %s: %s | Local: %d bytes | Remote: %d bytes",
            destination,
            result.file.name,
            result.file.size,
            size,
        )
    if reused:
        logger.debug("Confirmed %d reused file(s) by URL in %s", reused, destination)
    report = Verification(
        present=len(accepted) - len(missing) - len(mismatches),
        verified_bytes=(
            sum(r.file.size for r in accepted)
            - sum(r.file.size for r in missing)
            - sum(r.file.size for r, _ in mismatches)
        ),
        missing=len(missing),
        mismatches=len(mismatches),
        extra=len(extra),
        reused=reused,
    )
    logger.info(
        "Verified %s | Present: %d/%d | Missing: %d%s",
        destination,
        report.present,
        len(accepted),
        report.missing,
        f" | Size mismatch: {report.mismatches}" if report.mismatches else "",
    )
    if extra:
        logger.warning("Possible duplicates: %d additional matching destination IDs.", len(extra))
    return report
