from __future__ import annotations

import asyncio
import dataclasses
import datetime  # noqa: TC003
import logging
from collections import Counter
from contextlib import aclosing
from time import monotonic
from typing import TYPE_CHECKING, ClassVar, Self
from urllib.parse import unquote
from uuid import uuid4

from aiohttp import ClientConnectionError, ClientError, ClientPayloadError, ClientResponseError
from pydantic import TypeAdapter

from bunkr import aio, cooldown, progress
from bunkr.api import API_BACKOFF, ApiProxy, BunkrAPI
from bunkr.api.errors import (
    ChunkUploadError,
    FileUploadError,
    NodeUnavailableError,
    UploadSyncError,
    connection_setup_failed,
    is_payload_too_large,
    is_timeout,
    may_have_committed,
)
from bunkr.api.responses import FileResponse, NodeResponse, UploadResponse
from bunkr.api.upload import Chunk, FileUpload
from bunkr.concurrency import AdaptiveConcurrency
from bunkr.logger import UPLOAD_DETAIL, utc_now
from bunkr.summary import UploadSummary
from bunkr.verification import (
    check_uploads,
    deduplicate_uploads,
    matches_upload,
    missing_uploads,
    pending_uploads,
)

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Callable
    from pathlib import Path

    from yarl import URL

    from bunkr.api.responses import Album, ListedUpload
    from bunkr.config import Config


logger = logging.getLogger(__name__)
_NODE_ATTEMPTS = 3
_VISIBILITY_DELAYS = (1, 2, 4)
_GATEWAY_VISIBILITY_DELAYS = (*_VISIBILITY_DELAYS, 8)
_RECHECK_DELAY = 8
_RECOVERY_BATCH_WINDOW = 0.1
_PENDING_CHECK_INTERVAL = 60.0
_RECOVERY_TIMEOUT = 180
_COOLDOWN_THRESHOLD = 3
_MAX_RETRY_CHUNK_SIZE = 5 * 1024 * 1024


def _smaller_chunk_size(payload_size: int | None, chunk_size: int | None, limit: int) -> int | None:
    # A rejected finish request has no file data. A short last chunk means
    # this server already accepted larger chunks from the same upload.
    if payload_size is None or payload_size < 2 or (chunk_size and payload_size < chunk_size):
        return None
    return min(payload_size // 2, _MAX_RETRY_CHUNK_SIZE, limit)


def _failed_upload(upload: FileUpload) -> UploadResponse:
    return UploadResponse(success=False, files=[FileResponse(name=upload.uuid, url=None)])


@dataclasses.dataclass(slots=True)
class FileUploadResult:
    file: FileUpload
    result: UploadResponse
    timestamp: datetime.datetime = dataclasses.field(init=False, default_factory=utc_now)

    _serializer: ClassVar[Callable[[Self], bytes] | None] = None

    def __str__(self) -> str:
        cls = type(self)
        if cls._serializer is None:
            cls._serializer = TypeAdapter(cls).dump_json
        return cls._serializer(self).decode()


def log_results(results: list[FileUploadResult]) -> None:
    for result in results:
        url = result.result.files[0].url if result.result.files else None
        logger.info(
            "%s: success: %s, url: %s",
            result.file.name,
            result.result.success,
            url,
            extra=UPLOAD_DETAIL if len(results) > 1 and result.result.success else None,
        )


@dataclasses.dataclass(slots=True)
class _PendingUpload:
    file: FileUpload
    # Only a possibly committed write has a server to reconcile and avoid.
    server: URL | None = None
    attempts: int = 0
    chunk_size: int | None = None
    gateway: bool = False
    unsafe: bool = False
    problem: str | None = None
    pending_since: float = 0.0
    retry_closed: bool = False

    @property
    def deferred(self) -> bool:
        return self.server is None


_Outcome = FileUploadResult | _PendingUpload | None


@dataclasses.dataclass(slots=True)
class _PeriodicRecovery:
    remaining: int = 0
    tasks: asyncio.TaskGroup = dataclasses.field(default_factory=asyncio.TaskGroup)
    pending: dict[int, _PendingUpload] = dataclasses.field(default_factory=dict)
    reserved: set[int] = dataclasses.field(default_factory=set)
    ready: asyncio.Event = dataclasses.field(default_factory=asyncio.Event)
    slot_ready: asyncio.Event = dataclasses.field(default_factory=asyncio.Event)


@dataclasses.dataclass(slots=True)
class BunkrUploader(ApiProxy):
    config: Config
    upload_callback: Callable[[FileUploadResult], None] = lambda _: None
    cooldown_dir: Path | None = None
    summary: UploadSummary = dataclasses.field(init=False, default_factory=UploadSummary)

    _api: BunkrAPI = dataclasses.field(init=False)
    _sem: asyncio.Semaphore = dataclasses.field(init=False)
    _adaptive: AdaptiveConcurrency | None = dataclasses.field(init=False, default=None)
    _failures: dict[URL, tuple[str, int]] = dataclasses.field(init=False, default_factory=dict)
    _cooldowns: dict[URL, cooldown.Cooldown] = dataclasses.field(init=False, default_factory=dict)
    _nodes_ready: asyncio.Event = dataclasses.field(init=False, default_factory=asyncio.Event)
    _nodes_offline: bool = dataclasses.field(init=False, default=False)
    _initial_ids: set[int] = dataclasses.field(init=False, default_factory=set)
    _oversized: dict[Path, int] = dataclasses.field(init=False, default_factory=dict)
    _size_limit: int = dataclasses.field(init=False, default=0)
    _claimed_ids: set[int] = dataclasses.field(init=False, default_factory=set)
    _pending_names: Counter[tuple[str, int]] = dataclasses.field(
        init=False, default_factory=Counter
    )
    _retry_owners: Counter[tuple[str, int]] = dataclasses.field(init=False, default_factory=Counter)
    _sync_error: UploadSyncError | None = dataclasses.field(init=False, default=None)
    _retry_blocked: bool = dataclasses.field(init=False, default=False)
    _periodic: _PeriodicRecovery | None = dataclasses.field(init=False, default=None)
    _listing_lock: asyncio.Lock = dataclasses.field(init=False, default_factory=asyncio.Lock)

    def __post_init__(self) -> None:
        self._api = BunkrAPI(
            self.config.token, self.config.chunk_size or 0, retry_delay=self.config.delay
        )
        self._sem = asyncio.BoundedSemaphore(self.config.concurrent_uploads)
        self._nodes_ready.set()

    async def _direct_upload(self, upload: FileUpload, server: URL) -> UploadResponse:
        with progress.new_upload(upload.name, upload.size, server.host or "") as hook:
            return await self._api.upload(upload, server, on_progress=hook.advance)

    async def _chunked_upload(
        self, upload: FileUpload, server: URL, chunk_size: int
    ) -> UploadResponse:
        with progress.new_upload(upload.name, upload.size, server.host or "") as hook:
            chunk_gen = _iter_chunked(upload, chunk_size)
            try:
                async for chunk in chunk_gen:
                    _ = await self.__upload_chunk(upload, server, chunk)
                    hook.advance(len(chunk.data))
            finally:
                await chunk_gen.aclose()

            return await self._api.finish_chunks(upload, server)

    async def __upload_chunk(self, upload: FileUpload, server: URL, chunk: Chunk) -> None:
        """Only reuse an index if the previous request could not have sent bytes."""
        timeouts = 0
        for attempt in range(self.config.chunk_retries):
            msg = (
                f"Uploading chunk {chunk.index + 1} of file '{upload.name}'"
                f" (attempt {attempt + 1}/{self.config.chunk_retries})"
            )
            logger.debug(msg)
            try:
                await self._api.upload_chunk(upload, server, chunk)
                return

            except ChunkUploadError as e:
                cause = e.__cause__
                if is_timeout(cause):
                    timeouts += 1
                if (
                    attempt == self.config.chunk_retries - 1
                    or not connection_setup_failed(cause)
                    or timeouts >= 2
                ):
                    raise FileUploadError(upload, payload_size=len(chunk.data)) from (cause or e)
                if self._adaptive and is_timeout(cause):
                    self._adaptive.failure(server.host or "", monotonic(), timeout=True)
                logger.error(str(e), extra=UPLOAD_DETAIL)
                await asyncio.sleep(self.config.delay)

    def _cooldown(self, server: URL, now: float) -> cooldown.Cooldown | None:
        state = self._cooldowns.get(server)
        if state is None and self.cooldown_dir is not None:
            state = cooldown.restore(self.cooldown_dir, server, now)
            if state is not None:
                self._cooldowns[server] = state
                if state.until > now:
                    logger.debug(
                        "Restored cooldown for %s (%d seconds left)", server.host, state.until - now
                    )
        return state

    def _record_failure(self, server: URL, reason: str) -> None:
        # Parallel uploads can finish after the cooldown starts. Don't extend it.
        now = monotonic()
        if self._adaptive:
            self._adaptive.failure(server.host or "", now, timeout=reason == "Timeout")
        state = self._cooldown(server, now)
        if state and state.until > now:
            return
        last_reason, count = self._failures.get(server, (reason, 0))
        count = count + 1 if last_reason == reason else 1
        if count < _COOLDOWN_THRESHOLD:
            self._failures[server] = reason, count
            return
        self._failures.pop(server, None)
        seconds = state.next_duration(now) if state else cooldown.COOLDOWN_SECONDS
        state = self._cooldowns[server] = cooldown.Cooldown(now + seconds, seconds)
        progress.note("Cooldown", f"{server.host}  /  {reason}  /  {seconds}s")
        if self.cooldown_dir is not None:
            cooldown.save(self.cooldown_dir, server, state)
        logger.debug("%s: cooling down %s for %d seconds", reason, server, seconds)

    def _match_write(self, upload: FileUpload, remote: list[ListedUpload]) -> UploadResponse | None:
        candidates = []
        for entry in remote:
            if entry.id in self._initial_ids or entry.size != upload.size:
                continue
            name = entry.original or entry.name
            if not name or not matches_upload(upload, entry):
                continue
            owners = sum(self._pending_names[n, entry.size] for n in {name, unquote(name)})
            if owners > 1 or entry.id in self._claimed_ids:
                raise UploadSyncError(
                    f"Cannot confirm {upload.name}: same name and size or encoded aliases."
                )
            candidates.append(entry)

        if len(candidates) > 1:
            raise UploadSyncError(f"Multiple new matches for {upload.name}.")
        if not candidates:
            return None
        match = candidates[0]
        self._claimed_ids.add(match.id)
        logger.debug("Confirmed %s by listing (ID %d)", upload.name, match.id)
        return match.recovered_response(upload.name)

    def _apply_listing(
        self,
        outcomes: list[_Outcome],
        pending: dict[int, _PendingUpload],
        remote: list[ListedUpload],
        *,
        indices: list[int] | None = None,
    ) -> None:
        unnamed = {row.size for row in remote if not (row.original or row.name)}
        for index in list(pending) if indices is None else indices:
            item = pending[index]
            if item.file.size in unnamed or any(
                row.id in self._initial_ids and matches_upload(item.file, row) for row in remote
            ):
                item.unsafe = True
            if item.deferred:
                # A file that was never sent cannot claim another writer's upload.
                if any(matches_upload(item.file, row) for row in remote):
                    item.unsafe = True
                continue
            try:
                response = self._match_write(item.file, remote)
            except UploadSyncError as exc:
                item.problem = str(exc)
            else:
                if response is None:
                    continue
                outcomes[index] = self._record_result(item.file, response)
            del pending[index]

    def _recovery_phase(self, phase: str, detail: str, *, delay: float | None = None) -> None:
        if self._periodic:
            progress.note(phase, detail)
        elif delay is None:
            progress.phase(phase, detail)
        else:
            progress.phase(phase, detail, delay=delay)

    async def _check_pending(
        self,
        outcomes: list[_Outcome],
        pending: dict[int, _PendingUpload],
        album_id: str | None,
        *,
        once: bool = False,
    ) -> None:
        """Share one paginated listing per check across all uncertain writes."""
        logger.info(
            "Checking destination for %d pending upload(s).", len(pending), extra=UPLOAD_DETAIL
        )
        failures = iter(API_BACKOFF)
        round_number = 0
        while pending:
            self._recovery_phase("Checking", "Checking destination for pending uploads")
            try:
                remote = await self._api.list_uploads(album_id)
            except (ClientError, TimeoutError, ValueError) as exc:
                delay = next(failures, None)
                if delay is None or (
                    isinstance(exc, ClientResponseError) and exc.status in (401, 403)
                ):
                    raise UploadSyncError(
                        "Could not verify pending uploads. Check the destination before you "
                        "run the same command again to sync and resume."
                    ) from exc
                logger.warning(
                    "Verification unavailable (%s). Retrying in %g seconds.",
                    type(exc).__name__,
                    max(delay, self.config.delay),
                )
                wait = max(delay, self.config.delay)
                self._recovery_phase("Checking", "Retry destination check", delay=wait)
                await asyncio.sleep(wait)
                continue

            self._apply_listing(outcomes, pending, remote)
            if once:
                return
            delays = (
                _GATEWAY_VISIBILITY_DELAYS
                if any(p.gateway for p in pending.values())
                else _VISIBILITY_DELAYS
            )
            if not pending or round_number >= len(delays):
                return
            wait = max(delays[round_number], self.config.delay)
            self._recovery_phase("Checking", "Next destination check", delay=wait)
            await asyncio.sleep(wait)
            round_number += 1

    async def _recovery_servers(
        self, pending: dict[int, _PendingUpload], eligible: list[int], outcomes: list[_Outcome]
    ) -> AsyncGenerator[dict[int, URL]]:
        """Give only files without a usable node one final selection pass."""
        for final in (False, True):
            detail = "Final server selection" if final else "Selecting upload servers"
            if final and self.config.delay:
                self._recovery_phase("Round 2", detail, delay=self.config.delay)
                await asyncio.sleep(self.config.delay)

            unavailable = []
            start = 0
            while start < len(eligible):
                # During dispatch the available capacity can change in either
                # direction. Select candidates now and reserve slots at preflight.
                width = self._adaptive.limit if self._adaptive else self.config.concurrent_uploads
                if not self._periodic:
                    width = max(1, width - outcomes.count(None))
                self._recovery_phase("Round 2", detail)
                servers = {}
                for index in eligible[start : start + width]:
                    item = pending.get(index)
                    if item is None or item.unsafe:
                        continue
                    try:
                        server = await self._request_upload_server(
                            previous=item.server, recovery=True
                        )
                    except NodeUnavailableError:
                        return
                    except (ClientError, TimeoutError, RuntimeError, ValueError):
                        logger.warning(
                            "No alternative upload server available for %s.", item.file.name
                        )
                        continue
                    if server is None or (
                        item.server is not None and server.origin() == item.server.origin()
                    ):
                        unavailable.append(index)
                    else:
                        servers[index] = server
                start += width
                if servers:
                    yield servers
                    if self._nodes_offline or self._sync_error:
                        return

            # A check for another group may already have resolved these files.
            eligible = [i for i in unavailable if i in pending and not pending[i].unsafe]
            if not eligible:
                return

    async def _preflight(
        self, outcomes: list[_Outcome], pending: dict[int, _PendingUpload], album_id: str | None
    ) -> bool:
        """Require a complete snapshot before each group of writes."""
        for attempt in range(2):
            # Dispatch can append new first attempts while the listing is read.
            accepted_before = {
                id(r) for r in outcomes if isinstance(r, FileUploadResult) and r.result.success
            }
            indices = list(pending)
            try:
                remote = await self._api.list_uploads(album_id)
            except (ClientError, TimeoutError, ValueError):
                logger.warning("Destination check unavailable. Skipping remaining retries.")
                self._retry_blocked = True
                return False
            self._apply_listing(outcomes, pending, remote, indices=indices)
            if self._nodes_offline or self._sync_error:
                return False
            if self._initial_ids.issubset({row.id for row in remote}):
                accepted = [
                    r for r in outcomes if isinstance(r, FileUploadResult) and r.result.success
                ]
                missing = missing_uploads(accepted, remote, initial_ids=self._initial_ids)
                if not missing:
                    return True
                # Refresh immediately if only concurrent acceptances are missing.
                if not attempt and all(id(r) not in accepted_before for r in missing):
                    continue
            if attempt or self._periodic or not pending:
                break
            # At drain there is no next timer tick. Allow one delayed read.
            wait = max(_RECHECK_DELAY, self.config.delay)
            self._recovery_phase("Checking", "Rechecking destination", delay=wait)
            await asyncio.sleep(wait)
        logger.warning("Destination listing changed. Pausing retries until a consistent check.")
        self._recovery_phase("Checking", "Waiting for a consistent destination listing")
        return False

    def _retry_delay(self, pending: dict[int, _PendingUpload], eligible: list[int]) -> float:
        wait = max(_RECHECK_DELAY, self.config.delay)
        if not self._periodic:
            return wait

        # The periodic read replaces the visibility rounds. A younger member
        # of the cohort still needs its full visibility and recheck window.
        deadline = 0.0
        for index in eligible:
            item = pending.get(index)
            if item is None or item.deferred:
                continue
            delays = _GATEWAY_VISIBILITY_DELAYS if item.gateway else _VISIBILITY_DELAYS
            visibility = sum(max(delay, self.config.delay) for delay in delays)
            deadline = max(deadline, item.pending_since + visibility + wait)
        return max(0.0, deadline - monotonic())

    def _release_slot(self) -> None:
        # First attempts and recovery share one semaphore. Grow by releasing
        # an extra permit, or shrink by retiring the one that just finished.
        permits = 1
        if self._adaptive and self._periodic:
            old = self._adaptive.limit
            reason = self._adaptive.adjust(monotonic(), self._periodic.remaining)
            if reason:
                new = self._adaptive.limit
                permits += new - old
                logger.debug("Adaptive concurrency: %d -> %d (%s)", old, new, reason)
                progress.note("Parallel", f"{old} -> {new}  /  {reason}")
        for _ in range(permits):
            self._sem.release()
        if self._periodic:
            self._periodic.slot_ready.set()

    async def _retry_group(
        self,
        outcomes: list[_Outcome],
        pending: dict[int, _PendingUpload],
        album_id: str | None,
        servers: dict[int, URL],
        uncertain: dict[int, _PendingUpload],
    ) -> bool:
        """Consume as many selected servers as can start with one fresh preflight."""

        async def retry(index: int, item: _PendingUpload, server: URL) -> None:
            result = await self._try_upload(item.file, album_id, previous=item, server=server)
            if result is not None:
                outcomes[index] = result
            if isinstance(result, _PendingUpload):
                if self._periodic:
                    result.retry_closed = not result.deferred
                    result.pending_since = monotonic()
                    pending[index] = result
                    self._periodic.ready.set()
                elif not result.deferred:
                    uncertain[index] = result

        await self._sem.acquire()
        reserved = 1
        try:
            async with self._listing_lock:
                if self._nodes_offline or self._sync_error or self._retry_blocked:
                    return False
                # A periodic read may have confirmed the entire group while it waited.
                if not any(i in pending and not pending[i].unsafe for i in servers):
                    servers.clear()
                    return True
                self._recovery_phase("Round 2", "Checking destination before upload")
                if not await self._preflight(outcomes, pending, album_id):
                    return False

            # Never wait for another slot after reading the destination. Leave
            # the remaining candidates for a fresh check when capacity returns.
            ready = {}
            for index in list(servers):
                item = pending.get(index)
                if item is None or item.unsafe:
                    del servers[index]
                    continue
                if ready:
                    if self._sem.locked():
                        break
                    await self._sem.acquire()
                    reserved += 1
                ready[index] = servers.pop(index)
            if not ready:
                return True

            deferred = sum(pending[i].deferred for i in ready)
            if 0 < deferred < len(ready):
                detail = f"Retrying {len(ready) - deferred}  /  Starting {deferred} deferred"
            else:
                action = "Uploading" if deferred else "Retrying"
                noun = "file" if len(ready) == 1 else "files"
                detail = f"{action} {len(ready)} pending {noun}"
            self._recovery_phase("Round 2", detail)
            logger.info("Retrying %d pending upload(s).", len(ready), extra=UPLOAD_DETAIL)
            async with asyncio.TaskGroup() as tg:
                uploads = self._periodic.tasks if self._periodic else tg
                for index, server in ready.items():
                    # Only waiting writes belong in a destination check. An active
                    # retry owns its outcome until it returns.
                    item = pending.pop(index)
                    task = uploads.create_task(retry(index, item, server))
                    task.add_done_callback(lambda _: self._release_slot())
                    reserved -= 1
        finally:
            # A failed or cancelled preflight has no upload task to release its slot.
            for _ in range(reserved):
                self._release_slot()
        return True

    async def _second_round(
        self, outcomes: list[_Outcome], pending: dict[int, _PendingUpload], album_id: str | None
    ) -> dict[int, _PendingUpload]:
        """Start deferred files and retry uncertain writes on a different node."""
        eligible = [
            i
            for i, item in pending.items()
            if not item.unsafe
            and not item.retry_closed
            and not (self._periodic and i in self._periodic.reserved)
            and item.attempts < self.config.retries
            and (
                item.deferred
                or all(
                    self._retry_owners[unquote(n), item.file.size] == 1
                    for n in {item.file.name, item.file.upload_name}
                )
            )
        ]
        uncertain = {}
        waited = all(item.deferred or item.retry_closed for item in pending.values())
        if self._periodic:
            # Reserve this recovery pass before yielding to another check. Keep
            # waiting candidates visible until their upload actually starts.
            self._periodic.reserved.update(eligible)
            pending = self._periodic.pending
        async for servers in self._recovery_servers(pending, eligible, outcomes):
            # Recheck immediately before each group of parallel writes. A late
            # commit can become visible while another file is being retried.
            if not waited:
                wait = self._retry_delay(pending, eligible)
                if wait or not self._periodic:
                    self._recovery_phase("Round 2", "Pre-upload check", delay=wait)
                    await asyncio.sleep(wait)
                waited = True
            while servers:
                if not await self._retry_group(outcomes, pending, album_id, servers, uncertain):
                    # A stale read consumed no writes. Already dispatched retries
                    # own their outcomes and return with retry_closed set.
                    if self._periodic:
                        self._periodic.reserved.difference_update(eligible)
                    return uncertain
        if self._periodic:
            self._periodic.reserved.difference_update(eligible)
            # Preserve the selection budget for uncertain writes. A deferred
            # file still has its first send when a node becomes available.
            for index in eligible:
                item = pending.get(index)
                if item is not None:
                    item.retry_closed = not item.deferred
        return uncertain

    async def _recover_pending(
        self,
        outcomes: list[_Outcome],
        album_id: str | None,
        group: dict[int, _PendingUpload] | None = None,
        *,
        early: bool = False,
    ) -> None:
        # A slower first attempt may turn pending while this group is checking.
        # Give it its own visibility window, without reopening earlier retries.
        if group is None:
            group = {i: r for i, r in enumerate(outcomes) if isinstance(r, _PendingUpload)}
        pending = {i: item for i, item in group.items() if self._periodic or not item.deferred}
        if pending:
            async with asyncio.timeout(_RECOVERY_TIMEOUT):
                await self._check_pending(
                    outcomes, pending, album_id, once=self._periodic is not None
                )
        if self._periodic:
            for index in group.keys() - pending.keys():
                del self._periodic.pending[index]
        else:
            pending.update({i: item for i, item in group.items() if item.deferred})
        # A retry needs the baseline captured by the initial destination sync.
        if (
            pending
            and self._pending_names
            and not self._nodes_offline
            and not self._sync_error
            and not self._retry_blocked
        ):
            if self._periodic:
                self._periodic.tasks.create_task(self._second_round(outcomes, pending, album_id))
                return
            uncertain = await self._second_round(outcomes, pending, album_id)
            if uncertain:
                async with asyncio.timeout(_RECOVERY_TIMEOUT):
                    await self._check_pending(outcomes, uncertain, album_id)

        # Exhaustion belongs to the file. Report it only after all groups had
        # their chance, leaving destination and API failures as global stops.
        if early:
            return
        problems = []
        for item in outcomes:
            if not isinstance(item, _PendingUpload):
                continue
            if item.deferred:
                problems.append(f"Still deferred: {item.file.name}.")
            else:
                problems.append(item.problem or f"Could not confirm {item.file.name}.")
        if problems:
            for problem in problems[1:]:
                logger.warning("%s", problem)
            raise UploadSyncError(
                f"{problems[0]} No automatic resend left. Check the destination before resuming."
            )

    async def _upload(
        self, upload: FileUpload, server: URL, *, previous: _PendingUpload | None = None
    ) -> UploadResponse | _PendingUpload:
        """Track one outcome per file attempt, including chunked uploads."""
        started = monotonic()
        info = await self._api.check()
        limit = min(self._api.chunk_size or info.chunkSize.max, info.chunkSize.max)
        chunk_size = limit if upload.size > info.chunkSize.max else None
        reduced_on = None
        start = previous.attempts if previous else 0
        stop = min(start + 1, self.config.retries) if start else self.config.retries
        if previous and start:
            upload.uuid = str(uuid4())
            if previous.chunk_size is not None:
                chunk_size = min(previous.chunk_size, limit)
        for attempt in range(start, stop):
            # Another worker can start a cooldown while this file is waiting.
            now = monotonic()
            state = self._cooldown(server, now) if server is not None else None
            if server is None or (state and state.until > now and not state.can_probe(now)):
                if previous is not None and not previous.deferred:
                    return previous
                return _PendingUpload(upload, attempts=attempt, chunk_size=chunk_size)
            if state and state.can_probe(now):
                # Claim the only probe before yielding to another upload worker.
                state.probe_used = True
                if self.cooldown_dir is not None:
                    cooldown.save(self.cooldown_dir, server, state)
                logger.debug("Trying %s during extended cooldown: no alternative", server.host)
            try:
                if chunk_size is None:
                    result = await self._direct_upload(upload, server)
                else:
                    result = await self._chunked_upload(upload, server, chunk_size)

            except FileUploadError as e:
                cause = e.__cause__ or e
                status = cause.status if isinstance(cause, ClientResponseError) else None
                detail = f"HTTP {status}" if status else type(cause).__name__
                reason = None
                if status in (500, 502):
                    reason = detail
                elif is_timeout(cause):
                    reason = "Timeout"
                if reason:
                    self._record_failure(server, reason)
                else:
                    self._failures.pop(server, None)
                # A chunk by itself cannot create an album entry. Only a direct
                # upload or finish_chunks can commit before the response is lost.
                can_commit = chunk_size is None or e.payload_size is None
                early_rejection = e.incomplete_body and status in (502, 503)
                if can_commit and may_have_committed(cause) and not early_rejection:
                    progress.note("Pending", f"{upload.name}  /  {detail} on {server.host}")
                    logger.warning(
                        "Pending confirmation: %s (%s, %s).",
                        upload.name,
                        detail,
                        server.host,
                        extra=UPLOAD_DETAIL,
                    )
                    return _PendingUpload(
                        upload, server, attempt + 1, chunk_size, gateway=status in (502, 503)
                    )
                if attempt < stop - 1:
                    progress.note("Retry", f"{upload.name}  /  {detail} on {server.host}")
                    logger.error(
                        "%s (%s, %s, attempt %d/%d)",
                        upload.name,
                        detail,
                        server.host,
                        attempt + 1,
                        self.config.retries,
                        extra=UPLOAD_DETAIL,
                    )
                    await asyncio.sleep(self.config.delay)
                    if reason:
                        server = await self._request_upload_server(previous=server, reason=reason)
                    elif is_payload_too_large(cause):
                        smaller = _smaller_chunk_size(e.payload_size, chunk_size, limit)
                        if smaller is None or reduced_on == server:
                            server = await self._request_upload_server(
                                previous=server, reason="HTTP 413"
                            )
                        if smaller is not None:
                            chunk_size = smaller
                            reduced_on = server
                        logger.debug(
                            "HTTP 413: restarting %s from byte zero (%s)",
                            upload.name,
                            f"{chunk_size} bytes per chunk" if chunk_size else "direct upload",
                        )
                    # A node may append data even if its reply never reaches us.
                    # Never restart at byte zero in a partially written session.
                    if chunk_size is not None or is_payload_too_large(cause):
                        upload.uuid = str(uuid4())
                    continue

                logger.error(
                    "Skipping upload of '%s' after %d failed attempt(s) (%s, %s).",
                    upload.name,
                    stop,
                    detail,
                    server.host,
                )
            else:
                if self._adaptive and result.success:
                    self._adaptive.accepted(
                        upload.size, started, monotonic(), chunked=chunk_size is not None
                    )
                # A late success must not cancel a cooldown started in parallel.
                self._failures.pop(server, None)
                if state and self._cooldowns.get(server) is state and result.success:
                    del self._cooldowns[server]
                    if self.cooldown_dir is not None:
                        cooldown.clear(self.cooldown_dir, server, state)
                return result

        return _failed_upload(upload)

    async def _lookup_node(self) -> NodeResponse:
        # Healthy lookups run in parallel. Only one task probes a stalled API.
        while True:
            await self._nodes_ready.wait()
            if self._nodes_offline:
                raise NodeUnavailableError
            try:
                return await self._api.node()
            except (TimeoutError, ClientConnectionError, ClientResponseError) as exc:
                if isinstance(exc, ClientResponseError) and not is_timeout(exc):
                    raise
                if not self._nodes_ready.is_set():
                    continue
                if self._nodes_offline:
                    raise NodeUnavailableError from exc
                self._nodes_ready.clear()
                break

        logger.warning(
            "Upload server lookup unavailable. Pausing queue and retrying automatically."
        )
        try:
            for delay in API_BACKOFF:
                await asyncio.sleep(max(delay, self.config.delay))
                try:
                    node = await self._api.node()
                except (
                    TimeoutError,
                    ClientConnectionError,
                    ClientPayloadError,
                    ClientResponseError,
                ) as exc:
                    if isinstance(exc, ClientResponseError) and exc.status not in (
                        408,
                        500,
                        502,
                        503,
                        504,
                    ):
                        raise
                    logger.debug("Upload server lookup still unavailable (%s)", type(exc).__name__)
                    continue
                logger.info("Upload server lookup restored. Resuming queue.")
                return node
            self._nodes_offline = True
            raise NodeUnavailableError
        finally:
            self._nodes_ready.set()

    async def _request_upload_server(
        self, *, previous: URL | None = None, reason: str = "HTTP 502", recovery: bool = False
    ) -> URL | None:
        previous_available = False
        fallback = None
        for attempt in range(1, _NODE_ATTEMPTS + 1):
            try:
                node_response = await self._lookup_node()
            except (
                ClientConnectionError,
                ClientPayloadError,
                ClientResponseError,
                TimeoutError,
            ) as e:
                if isinstance(e, ClientResponseError) and e.status not in (500, 502, 503, 504):
                    raise
                if attempt == _NODE_ATTEMPTS:
                    raise
                logger.warning(
                    "Node lookup failed (%d/%d): %s",
                    attempt,
                    _NODE_ATTEMPTS,
                    e,
                    extra=UPLOAD_DETAIL,
                )
                await asyncio.sleep(self.config.delay)
                continue

            if not node_response.success:
                raise RuntimeError("Unable to get server to upload")

            server = node_response.url.with_path("/api/")
            same_origin = previous is not None and server.origin() == previous.origin()
            now = monotonic()
            state = self._cooldown(server, now)
            if state and state.until > now:
                if not same_origin and state.can_probe(now):
                    fallback = server
                continue
            if not same_origin:
                break
            # Recovery must never resend an uncertain write to its original node.
            previous_available = not recovery
        else:
            # Prefer any eligible node outside cooldown, even on the last lookup.
            if previous_available and previous is not None:
                now = monotonic()
                state = self._cooldown(previous, now)
                if state is None or state.until <= now:
                    fallback = previous
            if fallback is None:
                return None
            server = fallback

        if recovery:
            return server
        if server == previous:
            logger.warning(
                "No alternative server returned after %s. Retrying %s",
                reason,
                server,
                extra=UPLOAD_DETAIL,
            )
        elif previous is not None:
            logger.info(
                "%s: switching from %s to %s", reason, previous, server, extra=UPLOAD_DETAIL
            )
            progress.note("Switch", f"{previous.host} -> {server.host}  /  {reason}")
            logger.info("server = %r", server, extra=UPLOAD_DETAIL)
        return server

    async def _find_album(self, selector: str | int) -> Album | None:
        by_name = isinstance(selector, str)
        target = selector.casefold() if by_name else selector
        async with aclosing(self._api.iter_albums()) as pages:
            async for albums in pages:
                for album in albums:
                    key = album.name.casefold() if by_name else album.id
                    if key == target:
                        return album
        return None

    async def _get_album_id(self, album_name: str) -> int:
        existing = await self._find_album(album_name)
        if existing is not None:
            return existing.id
        logger.info(f"Album '{album_name}' does not exist, creating")
        # The dashboard uses "download" for public listing and "public" for the album link.
        album = await self._api.create_album(
            album_name,
            description=album_name,
            public=self.config.public,
            download=self.config.public,
        )
        return album.id

    def log_rejections(self) -> None:
        if not self._oversized:
            return
        logger.warning(
            "Rejected: %d | File size limit: %s B", len(self._oversized), f"{self._size_limit:,}"
        )
        for path, size in sorted(self._oversized.items()):
            logger.warning("Too large: %s (%s B)", path, f"{size:,}")

    async def _prepare_uploads(self, path: Path, *, recurse: bool) -> tuple[FileUpload, ...]:
        self._oversized.clear()
        files = await asyncio.to_thread(_get_files, path, recurse=recurse)
        info = await self._api.check()
        self._size_limit = info.maxSize
        root = path.parent if files == [path] else path

        async def _prepare_upload(path: Path) -> FileUpload | None:
            try:
                if path.suffix.casefold() in info.stripTags.blacklistExtensions:
                    self.summary.failed += 1
                    logger.error(f"File '{path}' has blacklisted extension: {path.suffix}")
                    return

                size = (await asyncio.to_thread(path.stat)).st_size

                if size > self._size_limit:
                    self._oversized[path.relative_to(root)] = size
                    return

                upload = await asyncio.to_thread(FileUpload.create, path, size)
            except Exception:
                self.summary.failed += 1
                logger.exception(f"Unable to prepare upload of '{path}'")
                return

            else:
                return upload

        return tuple(filter(None, await asyncio.gather(*map(_prepare_upload, files))))

    async def _sync_uploads(
        self, files: tuple[FileUpload, ...], album_id: str | None
    ) -> list[FileUpload]:
        destination = f"album {album_id}" if album_id else "unassigned uploads"
        for attempt in range(2):
            try:
                remote = await self._api.list_uploads(album_id)
                break
            except (ClientError, TimeoutError, ValueError) as exc:
                if attempt:
                    raise UploadSyncError(
                        f"Could not read {destination} ({type(exc).__name__}). No files sent."
                    ) from exc
                await asyncio.sleep(self.config.delay)

        pending = pending_uploads(files, remote)
        files_to_upload = await asyncio.to_thread(deduplicate_uploads, files, pending)
        # A stopped uncertain write may still be unnamed on the next run.
        unnamed_sizes = {entry.size for entry in remote if not (entry.original or entry.name)}
        if any(file.size in unnamed_sizes for file in files_to_upload):
            raise UploadSyncError(
                "An unnamed destination entry could match a pending file. "
                "Check the destination before resuming. No files sent."
            )
        self._initial_ids = {entry.id for entry in remote}
        self._claimed_ids.clear()
        self._pending_names = Counter(
            (name, f.size) for f in files_to_upload for name in {f.name, f.upload_name}
        )
        # Include in-flight files when checking for ambiguous encoded aliases.
        self._retry_owners = Counter(
            (name, f.size)
            for f in files_to_upload
            for name in {unquote(f.name), unquote(f.upload_name)}
        )
        duplicates = len(pending) - len(files_to_upload)
        logger.info(
            "Sync %s | Skipped: %d | To upload: %d%s%s",
            destination,
            len(files) - len(files_to_upload),
            len(files_to_upload),
            f" | Local duplicates: {duplicates}" if duplicates else "",
            f" | Rejected: {len(self._oversized)}" if self._oversized else "",
        )
        return files_to_upload

    async def upload(
        self, path: Path, *, recurse: bool = False, album: str | None = None
    ) -> list[FileUploadResult]:
        """Send only missing files and return results for attempted uploads."""
        album = album or self.config.album
        if self.config.auto_album:
            if album is not None:
                raise UploadSyncError("Use --auto-album without an explicit album name.")
            album = await asyncio.to_thread(_folder_album_name, path)
        self.summary = UploadSummary(
            album=album, album_id=str(self.config.album_id) if self.config.album_id else None
        )
        files = await self._prepare_uploads(path, recurse=recurse)
        self.summary.rejected = len(self._oversized)
        self.summary.total = len(files) + self.summary.rejected + self.summary.failed
        if not files:
            if not self._oversized:
                logger.error("No files left to upload")
            return []

        album_id = None
        if self.config.album_id is not None:
            if album is not None:
                raise UploadSyncError("Choose an album by name or ID, not both. No files sent.")
            existing = await self._find_album(self.config.album_id)
            if existing is None:
                raise UploadSyncError(
                    f"Album ID {self.config.album_id} not found in your account. No files sent."
                )
            album_id = str(existing.id)
            album = existing.name or f"Album {album_id}"
        elif album:
            album_id = str(await self._get_album_id(album))
        if album_id is not None:
            logger.debug(f"album id: '{album_id}'")

        self.summary.album = album
        self.summary.album_id = album_id
        files_to_upload = await self._sync_uploads(files, album_id)
        self.summary.skipped = len(files) - len(files_to_upload)
        if not files_to_upload:
            return []

        self._nodes_offline = False
        self._sync_error = None
        self._retry_blocked = False
        # Explicit -c 2 must stay fixed even though its value equals the default.
        if "concurrent_uploads" in self.config.model_fields_set:
            self._adaptive = None
            self._sem = asyncio.BoundedSemaphore(self.config.concurrent_uploads)
        else:
            self._adaptive = AdaptiveConcurrency(monotonic())
            self._sem = asyncio.Semaphore(self._adaptive.limit)
            logger.debug("Adaptive concurrency: starting with %d slots", self._adaptive.limit)
        outcomes: list[_Outcome] = []
        active: set[asyncio.Task[None]] = set()
        periodic = _PeriodicRecovery()
        pending = periodic.pending
        dispatched = asyncio.Event()

        async def send(index: int, file: FileUpload) -> None:
            result = await self._try_upload(file, album_id)
            outcomes[index] = result
            if isinstance(result, _PendingUpload):
                result.pending_since = monotonic()
                pending[index] = result
                periodic.ready.set()

        async def recover(*, early: bool = False) -> None:
            group = dict(sorted(pending.items()))
            if early and not self._periodic:
                # Leave exhausted periodic writes for one last check at EOF.
                group = {i: item for i, item in group.items() if not item.retry_closed}
            try:
                await self._recover_pending(outcomes, album_id, group, early=early)
            except TimeoutError:
                self._sync_error = self._sync_error or UploadSyncError(
                    "Verification timed out. Check the destination before resuming."
                )
            except UploadSyncError as exc:
                self._sync_error = self._sync_error or exc

            if early and not self._periodic:
                for index in group:
                    item = outcomes[index]
                    if isinstance(item, _PendingUpload) and item.deferred:
                        pending[index] = item
                    else:
                        del pending[index]

        async def periodic_checks() -> None:
            last_check = float("-inf")
            while not dispatched.is_set() and not self._sync_error and not self._nodes_offline:
                if not pending or (_PENDING_CHECK_INTERVAL <= 0 and not periodic.ready.is_set()):
                    periodic.ready.clear()
                    await periodic.ready.wait()
                    continue

                # Keep the original visibility clock separate from the shared
                # listing cadence. Later arrivals cannot postpone an older check.
                oldest = min(item.pending_since for item in pending.values())
                remaining = max(oldest, last_check) + _PENDING_CHECK_INTERVAL - monotonic()
                if remaining > 0:
                    try:
                        async with asyncio.timeout(remaining):
                            await dispatched.wait()
                            return
                    except TimeoutError:
                        continue
                async with self._listing_lock:
                    if dispatched.is_set() or self._sync_error or self._nodes_offline:
                        return
                    if pending:
                        periodic.ready.clear()
                        last_check = monotonic()
                        await recover(early=True)

        async def dispatch(tg: asyncio.TaskGroup) -> None:
            self._periodic = periodic
            try:
                async with periodic.tasks:
                    periodic.tasks.create_task(periodic_checks())
                    for file in files_to_upload:
                        # Only retries queue on the semaphore. Dispatch waits for
                        # spare capacity after ready retries have claimed their slots.
                        while self._sem.locked():
                            periodic.slot_ready.clear()
                            await periodic.slot_ready.wait()
                        await self._sem.acquire()
                        if self._nodes_offline or self._sync_error:
                            self._release_slot()
                            break
                        outcomes.append(None)
                        periodic.remaining = len(files_to_upload) - len(outcomes)
                        task = tg.create_task(send(len(outcomes) - 1, file))
                        task.add_done_callback(lambda _: self._release_slot())
                        active.add(task)
                        task.add_done_callback(active.discard)
                    # The last file may occupy the only slot for several minutes.
                    # Keep checking until idle capacity allows immediate recovery.
                    while active and (not pending or self._sem.locked()):
                        periodic.slot_ready.clear()
                        await periodic.slot_ready.wait()
                    dispatched.set()
                    periodic.ready.set()
            finally:
                self._periodic = None

        with progress.new_progress(
            len(files_to_upload),
            album or "Unassigned uploads",
            self.summary.skipped,
            rejected=self.summary.rejected,
        ):
            async with asyncio.TaskGroup() as tg:
                await dispatch(tg)
                if active and pending:
                    # Coalesce near-simultaneous failures into one paginated check.
                    await asyncio.wait(active, timeout=_RECOVERY_BATCH_WINDOW)
                    if active:
                        await recover(early=True)
                        progress.phase("Uploading")

            interrupted = len(outcomes) < len(files_to_upload) or any(r is None for r in outcomes)
            await recover()

        results = [r for r in outcomes if isinstance(r, FileUploadResult)]
        if self._sync_error or self._nodes_offline:
            log_results(results)
            logger.warning(
                "Batch %s | Accepted: %d | Failed: %d | Pending: %d",
                "interrupted" if interrupted else "completed",
                sum(r.result.success for r in results),
                sum(not r.result.success for r in results),
                len(files_to_upload) - len(results),
            )
            await self.verify(results)
        if self._sync_error:
            raise self._sync_error
        if self._nodes_offline:
            raise NodeUnavailableError(
                "Upload server lookup still unavailable. Stopped with files pending. "
                "Run the same command again to sync and resume."
            )
        return results

    async def verify(self, results: list[FileUploadResult]) -> bool:
        with progress.verifying(any(result.result.success for result in results)):
            report = await check_uploads(self._api, results, initial_ids=self._initial_ids)
        self.summary.verification = report
        return report is not None and report.ok

    async def _try_upload(
        self,
        upload: FileUpload,
        album_id: str | None,
        *,
        previous: _PendingUpload | None = None,
        server: URL | None = None,
    ) -> _Outcome:
        upload.album_id = album_id
        try:
            if server is None:
                server = await self._request_upload_server()
                if server is None:
                    progress.pending(upload, deferred=True)
                    logger.warning(
                        "Deferring %s: all offered servers are on cooldown.",
                        upload.name,
                        extra=UPLOAD_DETAIL,
                    )
                    return _PendingUpload(upload)
            logger.info("server = %r", server, extra=UPLOAD_DETAIL)
            if previous is None:
                response = await self._upload(upload, server)
            else:
                response = await self._upload(upload, server, previous=previous)
        except NodeUnavailableError:
            return None
        except UploadSyncError as exc:
            self._sync_error = exc
            return None
        except Exception:
            logger.exception(f"Upload of '{upload.path}' failed")
            response = _failed_upload(upload)

        if isinstance(response, _PendingUpload):
            progress.pending(upload, deferred=response.deferred)
            if response.deferred:
                logger.warning(
                    "Deferring %s: all offered servers are on cooldown.",
                    upload.name,
                    extra=UPLOAD_DETAIL,
                )
            return response
        if previous is not None and not previous.deferred and not response.success:
            # A rejected retry says nothing about the original uncertain write.
            return previous
        return self._record_result(upload, response)

    def _record_result(self, upload: FileUpload, response: UploadResponse) -> FileUploadResult:
        """Record the same final outcome for the summary, JSONL and live display."""
        if response.success:
            self.summary.uploaded += 1
        else:
            self.summary.failed += 1
        result = FileUploadResult(upload, response)
        self.upload_callback(result)
        progress.resolved(upload, response.success)
        return result


def _folder_album_name(path: Path) -> str:
    # Resolve "." and ".." but keep a named symlink's own name.
    name = path.resolve().name if path.name in ("", "..") else path.name
    if not name.strip() or not path.is_dir():
        raise UploadSyncError("--auto-album requires an existing folder with a name.")
    return name


def _get_files(path: Path, *, recurse: bool) -> list[Path]:
    if not path.exists():
        raise FileNotFoundError(path)
    if path.is_file():
        files_to_upload = [path]

    elif recurse:
        files_to_upload = path.rglob("*")
    else:
        files_to_upload = path.iterdir()

    def is_log(file: Path) -> bool:
        name = file.name.casefold()
        return name == "uploaded_bunkr.log" or (
            file.parent.name.casefold() == "bunkr_uploader_logs"
            and name.endswith((".log", ".results.jsonl"))
        )

    return sorted(
        (f for f in files_to_upload if not is_log(f) and f.is_file()),
        key=lambda p: p.as_posix().casefold(),
    )


async def _iter_chunked(upload: FileUpload, chunk_size: int) -> AsyncGenerator[Chunk]:
    """Iterate over file chunks."""
    n_chunks = (upload.size + chunk_size - 1) // chunk_size
    index = 0
    async with aio.open(upload.path, mode="rb") as fp:
        while data := await fp.read(chunk_size):
            offset = chunk_size * index
            yield Chunk(data, index, n_chunks, offset, chunk_size)
            index += 1
