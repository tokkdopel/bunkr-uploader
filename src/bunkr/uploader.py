from __future__ import annotations

import asyncio
import dataclasses
import datetime  # noqa: TC003
import logging
from time import monotonic
from typing import TYPE_CHECKING, ClassVar, Self

from aiohttp import ClientConnectionError, ClientError, ClientPayloadError, ClientResponseError
from pydantic import TypeAdapter

from bunkr import aio, progress
from bunkr.api import ApiProxy, BunkrAPI
from bunkr.api.errors import ChunkUploadError, FileUploadError, UploadSyncError, is_bad_gateway
from bunkr.api.responses import FileResponse, UploadResponse
from bunkr.api.upload import Chunk, FileUpload
from bunkr.logger import UPLOAD_DETAIL, utc_now
from bunkr.verification import deduplicate_uploads, pending_uploads, verify_uploads

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Callable
    from pathlib import Path

    from yarl import URL

    from bunkr.config import Config


logger = logging.getLogger(__name__)
_NODE_ATTEMPTS = 3
_COOLDOWN_THRESHOLD = 3
_COOLDOWN_SECONDS = 300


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


@dataclasses.dataclass(slots=True)
class BunkrUploader(ApiProxy):
    config: Config
    upload_callback: Callable[[FileUploadResult], None] = lambda _: None

    _api: BunkrAPI = dataclasses.field(init=False)
    _sem: asyncio.BoundedSemaphore = dataclasses.field(init=False)
    _consecutive_502s: dict[URL, int] = dataclasses.field(init=False, default_factory=dict)
    _cooldowns: dict[URL, float] = dataclasses.field(init=False, default_factory=dict)

    def __post_init__(self) -> None:
        self._api = BunkrAPI(self.config.token, self.config.chunk_size or 0)
        self._sem = asyncio.BoundedSemaphore(self.config.concurrent_uploads)

    async def _direct_upload(self, upload: FileUpload, server: URL) -> UploadResponse:
        with progress.new_upload(upload.name, upload.size) as hook:
            return await self._api.upload(upload, server, on_progress=hook.advance)

    async def _chunked_upload(self, upload: FileUpload, server: URL) -> UploadResponse:
        with progress.new_upload(upload.name, upload.size) as hook:
            chunk_gen = _iter_chunked(upload, self._api.chunk_size)
            try:
                async for chunk in chunk_gen:
                    _ = await self.__upload_chunk(upload, server, chunk)
                    hook.advance(len(chunk.data))
            finally:
                await chunk_gen.aclose()

            return await self._api.finish_chunks(upload, server)

    async def __upload_chunk(self, upload: FileUpload, server: URL, chunk: Chunk) -> None:
        """Upload a single chunk with retry mechanism."""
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
                if attempt < self.config.chunk_retries - 1 and not is_bad_gateway(e.__cause__):
                    logger.error(str(e), extra=UPLOAD_DETAIL)
                    await asyncio.sleep(self.config.delay)
                    continue
                raise FileUploadError(upload) from e.__cause__

    def _record_502(self, server: URL) -> None:
        # Parallel uploads can finish after the cooldown starts. Don't extend it.
        now = monotonic()
        if self._cooldowns.get(server, 0) > now:
            return
        count = self._consecutive_502s.get(server, 0) + 1
        if count < _COOLDOWN_THRESHOLD:
            self._consecutive_502s[server] = count
            return
        self._consecutive_502s.pop(server, None)
        self._cooldowns[server] = now + _COOLDOWN_SECONDS
        logger.debug("HTTP 502: cooling down %s for %d seconds", server, _COOLDOWN_SECONDS)

    async def _upload(self, upload: FileUpload, server: URL) -> UploadResponse:
        """Track one outcome per file attempt, including chunked uploads."""
        info = await self._api.check()
        for attempt in range(self.config.retries):
            try:
                if upload.size <= info.chunkSize.max:
                    result = await self._direct_upload(upload, server)
                else:
                    result = await self._chunked_upload(upload, server)

            except FileUploadError as e:
                cause = e.__cause__ or e
                bad_gateway = is_bad_gateway(cause)
                if bad_gateway:
                    self._record_502(server)
                else:
                    self._consecutive_502s.pop(server, None)
                if attempt < self.config.retries - 1:
                    msg = f"{cause} (attempt {attempt + 1}/{self.config.retries})"
                    logger.error(msg, extra=UPLOAD_DETAIL)
                    await asyncio.sleep(self.config.delay)
                    if bad_gateway:
                        server = await self._request_upload_server(previous=server)
                    continue

                msg = f"Skipping upload of '{upload.path}' after {self.config.retries} failed attempt(s) ({str(cause)[:40]}"
                logger.error(msg, exc_info=cause)
            else:
                self._consecutive_502s.pop(server, None)
                self._cooldowns.pop(server, None)
                return result

        return _failed_upload(upload)

    async def _request_upload_server(self, *, previous: URL | None = None) -> URL:
        candidates = []
        for attempt in range(1, _NODE_ATTEMPTS + 1):
            try:
                node_response = await self._api.node()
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
            if self._cooldowns.get(server, 0) <= monotonic():
                self._cooldowns.pop(server, None)
                if server != previous:
                    break
            candidates.append(server)
        else:
            # Prefer the previous node over a cooling node. If all are cooling,
            # try the first one due back instead of blocking the entire queue.
            server = min(candidates, key=lambda url: self._cooldowns.get(url, 0))
            if server in self._cooldowns:
                logger.debug("No server outside cooldown available. Trying %s", server)

        if server == previous:
            logger.warning(
                "No alternative server returned after HTTP 502. Retrying %s",
                server,
                extra=UPLOAD_DETAIL,
            )
        elif previous is not None:
            logger.info("HTTP 502: switching from %s to %s", previous, server, extra=UPLOAD_DETAIL)
            logger.info("server = %r", server)
        return server

    async def _get_album_id(self, album_name: str) -> int:
        album_name_ci = album_name.casefold()
        iter_albums = self._api.iter_albums()
        try:
            async for albums in iter_albums:
                for album in albums:
                    if album.name.casefold() == album_name_ci:
                        return album.id
        finally:
            await iter_albums.aclose()

        logger.info(f"Album '{album_name}' does not exist, creating")
        album = await self._api.create_album(album_name, description=album_name)
        return album.id

    async def _prepare_uploads(self, path: Path, *, recurse: bool) -> tuple[FileUpload, ...]:
        files = await asyncio.to_thread(_get_files, path, recurse=recurse)
        info = await self._api.check()
        human_max_size = info.maxSize.human_readable(decimal=True)

        async def _prepare_upload(path: Path) -> FileUpload | None:
            try:
                if path.suffix.casefold() in info.stripTags.blacklistExtensions:
                    logger.error(f"File '{path}' has blacklisted extension: {path.suffix}")
                    return

                size = (await asyncio.to_thread(path.stat)).st_size

                if size > info.maxSize:
                    msg = f"File '{path}' ({size:,} B) is bigger than max file size: {info.maxSize:,} B ({human_max_size})"
                    logger.error(msg)
                    return

                upload = await asyncio.to_thread(FileUpload.create, path, size)
            except Exception:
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
        duplicates = len(pending) - len(files_to_upload)
        logger.info(
            "Sync %s | Skipped: %d | To upload: %d%s",
            destination,
            len(files) - len(files_to_upload),
            len(files_to_upload),
            f" | Local duplicates: {duplicates}" if duplicates else "",
        )
        return files_to_upload

    async def upload(
        self, path: Path, *, recurse: bool = False, album: str | None = None
    ) -> list[FileUploadResult]:
        """Send only missing files and return results for attempted uploads."""
        files = await self._prepare_uploads(path, recurse=recurse)
        if not files:
            logger.error("No files left to upload")
            return []

        album_id = None
        album = album or self.config.album
        if album:
            album_id = str(await self._get_album_id(album))
            logger.debug(f"album id: '{album_id}'")

        files_to_upload = await self._sync_uploads(files, album_id)
        if not files_to_upload:
            return []

        tasks: list[asyncio.Task[FileUploadResult]] = []
        with progress.new_progress():
            async with asyncio.TaskGroup() as tg:
                for file in files_to_upload:
                    _ = await self._sem.acquire()
                    task = tg.create_task(self._try_upload(file, album_id))
                    tasks.append(task)

        return [task.result() for task in tasks]

    async def verify(self, results: list[FileUploadResult]) -> bool:
        return await verify_uploads(self._api, results)

    async def _try_upload(self, upload: FileUpload, album_id: str | None) -> FileUploadResult:
        upload.album_id = album_id
        try:
            server = await self._request_upload_server()
            logger.info("server = %r", server)
            response = await self._upload(upload, server)
        except Exception:
            logger.exception(f"Upload of '{upload.path}' failed")
            response = _failed_upload(upload)
        finally:
            self._sem.release()

        result = FileUploadResult(upload, response)
        self.upload_callback(result)
        return result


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
            yield Chunk(data, index, n_chunks, offset)
            index += 1
