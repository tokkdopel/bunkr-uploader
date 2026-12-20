import asyncio
import dataclasses
import itertools
import logging
from collections.abc import AsyncGenerator, Callable, Mapping
from json import dumps as json_dumps
from typing import Any, Self

from aiohttp import (
    ClientConnectionError,
    ClientPayloadError,
    ClientResponseError,
    ClientSession,
    ClientTimeout,
    FormData,
)
from aiohttp.abc import AbstractStreamWriter
from aiohttp.payload import BytesPayload
from multidict import CIMultiDict
from pydantic.type_adapter import TypeAdapter
from yarl import URL

from bunkr.api.album import PublicAlbum
from bunkr.api.errors import (
    ChunkUploadError,
    FileUploadError,
    UploadSyncError,
)
from bunkr.api.responses import (
    Album,
    CreateAlbumResponse,
    InfoResponse,
    ListedUpload,
    NodeResponse,
    UploadResponse,
    VerifyTokenResponse,
)
from bunkr.api.upload import Chunk, FileUpload

_API_ENTRYPOINT = URL("https://dash.bunkr.cr/api/")
API_BACKOFF = (5, 10, 20, 40)
_LIST_PAGE_TIMEOUT = 30
_LIST_TIMEOUT = 120
_SEMAPHORE = asyncio.Semaphore(50)
_parse_albums = TypeAdapter(list[Album]).validate_python
_parse_uploads = TypeAdapter(list[ListedUpload]).validate_python
_parse_chunk_success = TypeAdapter(bool).validate_python

logger = logging.getLogger(__name__)


def _completed_upload(file: FileUpload, response: object) -> UploadResponse:
    """A chunk acknowledgement alone is insufficient for a completed file."""
    try:
        result = UploadResponse.model_validate(response)
        if result.success and (
            len(result.files) != 1 or not result.files[0].success or not result.files[0].url
        ):
            raise ValueError("Missing upload confirmation")
    except ValueError as exc:
        raise FileUploadError(file) from exc
    if not result.success:
        raise FileUploadError(file)
    return result


class _UploadPayload(BytesPayload):
    """Report file bytes written without counting multipart headers."""

    def __init__(self, data: bytes, mimetype: str, advance: Callable[[int], None] | None):
        super().__init__(data, content_type=mimetype)
        self.advance = advance
        self.last_block_started = not data

    async def write(self, writer: AbstractStreamWriter) -> None:
        block_size = 64 * 1024
        data = memoryview(self._value)
        for offset in range(0, len(data), block_size):
            block = data[offset : offset + block_size]
            # A failed await can still mean the transport received the final bytes.
            if offset + len(block) == len(data):
                self.last_block_started = True
            await writer.write(block)
            if self.advance:
                self.advance(len(block))


@dataclasses.dataclass(slots=True)
class BunkrAPI:
    _token: str | None = None
    _chunk_size: int = 0
    retry_delay: float = dataclasses.field(default=0, kw_only=True)
    _session: ClientSession | None = dataclasses.field(init=False, default=None)
    _info: InfoResponse | None = dataclasses.field(init=False, default=None)

    @property
    def chunk_size(self) -> int:
        return self._chunk_size

    async def connect(self) -> None:
        info = await self.check()
        self._chunk_size = self.chunk_size or info.chunkSize.max
        if self._chunk_size > info.chunkSize.max:
            msg = f"Chunk size is too high. Using max chunksize ({info.chunkSize.max.human_readable(decimal=True)})"
            logger.warning(msg)
            self._chunk_size = info.chunkSize.max

        if self._token:
            _ = await self.verify_token(self._token)

    async def __aenter__(self) -> Self:
        try:
            await self.connect()
        except BaseException:
            await self.aclose()
            raise
        return self

    async def __aexit__(self, *_: Any) -> None:
        await self.aclose()

    async def aclose(self) -> None:
        if self._session is not None:
            await self._session.close()

    @property
    def session(self) -> ClientSession:
        if self._session is None:
            self._session = ClientSession(
                headers={
                    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:142.0) Gecko/20100101 Firefox/142.0",
                    "Referer": "https://dash.bunkr.cr/",
                    "striptags": "null",
                    "Origin": "https://dash.bunkr.cr",
                },
                raise_for_status=True,
                timeout=ClientTimeout(sock_connect=30, sock_read=20),
            )
        return self._session

    async def _request_json(
        self,
        path_or_url: URL | str,
        *,
        form: FormData | None = None,
        headers: Mapping[str, str] | None = None,
        **json: Any,
    ) -> dict[str, Any]:
        method = "POST" if (form or json) else "GET"
        url = _API_ENTRYPOINT / path_or_url if isinstance(path_or_url, str) else path_or_url

        async with (
            _SEMAPHORE,
            self.session.request(
                method,
                url,
                data=form,
                json=json or None,
                headers=self._prepare_json_headers(headers),
            ) as resp,
        ):
            data = await resp.json()
            if isinstance(path_or_url, str) and path_or_url.startswith("uploads/"):
                # A verification page may contain unrelated files from the account.
                logger.debug("%s %s %d", method, resp.url.path, resp.status)
                return data
            record = {
                "url": resp.url,
                "headers": dict(resp.headers),
                "data": data,
            }
            logger.debug(json_dumps(record, indent=4, default=str))

            return data

    def _prepare_json_headers(self, headers: Mapping[str, str] | None = None) -> CIMultiDict[str]:
        """Add default headers and transform it to CIMultiDict"""

        combined = CIMultiDict(Accept="application/json, text/plain")
        if self._token:
            combined["token"] = self._token

        if headers:
            headers = CIMultiDict(headers)
            new: set[str] = set()
            for key, value in headers.items():
                if key in new:
                    combined.add(key, value)
                else:
                    combined[key] = value
                    new.add(key)
        return combined

    async def _startup_request(self, path: str, stage: str, **data: Any) -> dict[str, Any]:
        """Retry only read-only setup calls. A timed-out write may have succeeded."""
        for attempt, wait in enumerate((*API_BACKOFF, None), start=1):
            try:
                async with asyncio.timeout(30):
                    return await self._request_json(path, **data)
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
                    raise UploadSyncError(
                        f"{stage} failed (HTTP {exc.status}). No files sent."
                    ) from None
                if wait is None:
                    break
                delay = max(self.retry_delay, wait)
                logger.warning(
                    "%s unavailable (%s). Retrying in %g seconds (%d/%d).",
                    stage,
                    type(exc).__name__,
                    delay,
                    attempt,
                    len(API_BACKOFF),
                )
                await asyncio.sleep(delay)
        raise UploadSyncError(
            f"{stage} unavailable after {len(API_BACKOFF) + 1} attempts. No files sent. "
            "Run the same command again later."
        )

    async def check(self) -> InfoResponse:
        if not self._info:
            response = await self._startup_request("check", "Bunkr service check")
            self._info = InfoResponse.model_validate(response)
        return self._info

    async def node(self) -> NodeResponse:
        async with asyncio.timeout(30):
            response = await self._request_json("node")
        return NodeResponse.model_validate(response)

    async def verify_token(self, token: str) -> VerifyTokenResponse:
        response = await self._startup_request("tokens/verify", "Token verification", token=token)
        try:
            resp = VerifyTokenResponse.model_validate(response)
        except ValueError:
            raise ValueError("Invalid Token") from None
        if not resp.success:
            raise ValueError("Invalid Token")
        return resp

    async def albums(self) -> list[Album]:
        albums: list[Album] = []
        async for new_albums in self.iter_albums():
            albums.extend(new_albums)
        return albums

    async def iter_albums(self) -> AsyncGenerator[list[Album]]:
        seen: set[int] = set()
        for page in itertools.count():
            response = await self._startup_request(f"albums/{page}", "Album listing")
            try:
                if not isinstance(response, dict) or response.get("success") is False:
                    raise ValueError
                new_albums = _parse_albums(response["albums"])
            except (KeyError, ValueError):
                raise UploadSyncError("Invalid album listing. No files sent.") from None
            ids = {album.id for album in new_albums}
            if ids and ids <= seen:
                raise UploadSyncError("Repeated album listing page. No files sent.")
            seen.update(ids)
            yield new_albums
            if len(new_albums) < 50:
                break

    async def list_uploads(self, album_id: str | None) -> list[ListedUpload]:
        """Read the complete destination. A partial listing cannot establish absence."""
        async with asyncio.timeout(_LIST_TIMEOUT):
            return await self._list_uploads(album_id)

    async def _list_uploads(self, album_id: str | None) -> list[ListedUpload]:
        headers = {"Filters": f"albumid:{album_id or '-'}"}
        expected = int(album_id) if album_id else None
        entries: dict[int, ListedUpload] = {}
        for page in itertools.count():
            async with asyncio.timeout(_LIST_PAGE_TIMEOUT):
                response = await self._request_json(f"uploads/{page}", headers=headers)
            if isinstance(response, dict):
                if response.get("success") is False or "files" not in response:
                    raise ValueError("Invalid upload listing")
                response = response["files"]
            files = _parse_uploads(response)
            if not files:
                break
            previous = len(entries)
            for file in files:
                if (file.albumid or None) != expected:
                    raise ValueError("Upload listing did not respect the album filter")
                entries[file.id] = file
            if len(entries) == previous:
                raise ValueError("Repeated upload listing page")
            if len(files) < 50:
                break
        return list(entries.values())

    async def public_album(self, url_or_slug: URL | str, /) -> PublicAlbum:
        url = (
            URL(f"https://bunkr.cr/a/{url_or_slug}", encoded="%" in url_or_slug)
            if isinstance(url_or_slug, str) and "/" not in url_or_slug
            else URL(url_or_slug)
        )
        async with _SEMAPHORE, self.session.get(url.with_query(advanced=1)) as resp:
            page = await resp.text()

        return PublicAlbum.parse(url.name, page)

    async def create_album(
        self,
        name: str,
        *,
        description: str = "",
        public: bool = True,
        download: bool = True,
    ) -> CreateAlbumResponse:
        response = await self._request_json(
            "albums",
            name=name,
            description=description,
            public=public,
            download=download,
        )
        return CreateAlbumResponse.model_validate(response)

    async def upload(
        self,
        upload: FileUpload,
        server: URL,
        album_id: str | None = None,
        *,
        on_progress: Callable[[int], None] | None = None,
    ) -> UploadResponse:
        upload.album_id = upload.album_id or album_id
        payload = None
        try:
            form = _upload_form(upload)
            data = await asyncio.to_thread(upload.path.read_bytes)
            payload = _UploadPayload(data, upload.mimetype, on_progress)
            form.add_field(
                "files[]",
                value=payload,
                filename=upload.upload_name,
                content_type=upload.mimetype,
            )
            headers = {"albumid": upload.album_id} if upload.album_id else None
            response = await self._request_json(server / "upload", form=form, headers=headers)

        except Exception as e:
            raise FileUploadError(
                upload,
                payload_size=upload.size,
                incomplete_body=payload is not None and not payload.last_block_started,
            ) from e

        return _completed_upload(upload, response)

    async def upload_chunk(self, file: FileUpload, server: URL, chunk: Chunk) -> None:
        try:
            form = _create_chunk_form(file, chunk, chunk.chunk_size or self.chunk_size)
            result = await self._request_json(server / "upload", form=form)
            acknowledged = isinstance(result, dict) and _parse_chunk_success(result.get("success"))
        except Exception as e:
            raise ChunkUploadError(file, chunk) from e

        if not acknowledged:
            raise ChunkUploadError(file, chunk)

    async def finish_chunks(
        self, file: FileUpload, server: URL, album_id: str | None = None
    ) -> UploadResponse:
        file.album_id = album_id = file.album_id or album_id

        # Completion may commit the file even when its response is lost.
        # Only the uploader can reconcile that write against the initial listing.
        try:
            response = await self._request_json(
                server / "upload/finishchunks",
                files=[
                    {
                        "uuid": file.uuid,
                        "original": file.name,
                        "type": file.mimetype,
                        "albumid": album_id or None,
                        "filelength": None,
                        "age": None,
                    }
                ],
            )
        except Exception as e:
            raise FileUploadError(file) from e

        return _completed_upload(file, response)


class ApiProxy:
    _api: BunkrAPI  # pyright: ignore[reportUninitializedInstanceVariable]

    async def __aenter__(self) -> Self:
        _ = await self._api.__aenter__()
        return self

    async def __aexit__(self, *args: Any) -> None:
        await self._api.__aexit__(*args)


def _upload_form(file: FileUpload) -> FormData:
    # Bunkr stores the multipart filename literally, including aiohttp's default %20.
    # Keep percent encoding for control characters that could break a part header.
    needs_encoding = any(ord(char) < 32 or ord(char) == 127 for char in file.upload_name)
    return FormData(quote_fields=needs_encoding)


def _create_chunk_form(file: FileUpload, chunk: Chunk, chunk_size: int) -> FormData:
    form = _upload_form(file)
    form.add_fields(
        ("dzuuid", file.uuid),
        ("dzchunkindex", str(chunk.index)),
        ("dztotalfilesize", str(file.size)),
        ("dzchunksize", str(chunk_size)),
        ("dztotalchunkcount", str(chunk.total)),
        ("dzchunkbyteoffset", str(chunk.offset)),
    )
    form.add_field(
        "files[]",
        chunk.data,
        filename=file.upload_name,
        content_type="application/octet-stream",
    )
    return form
