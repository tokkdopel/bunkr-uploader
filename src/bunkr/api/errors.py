from __future__ import annotations

from typing import TYPE_CHECKING

from aiohttp import (
    ClientConnectionError,
    ClientConnectorError,
    ClientPayloadError,
    ClientResponseError,
    ConnectionTimeoutError,
    ContentTypeError,
)

if TYPE_CHECKING:
    from bunkr.api.upload import Chunk, FileUpload


def is_bad_gateway(error: BaseException | None) -> bool:
    return isinstance(error, ClientResponseError) and error.status == 502


def is_payload_too_large(error: BaseException | None) -> bool:
    return isinstance(error, ClientResponseError) and error.status == 413


def is_timeout(error: BaseException | None) -> bool:
    return isinstance(error, TimeoutError) or (
        isinstance(error, ClientResponseError) and error.status in (408, 504)
    )


def connection_setup_failed(error: BaseException | None) -> bool:
    """Only a failure before connecting rules out sending any request bytes."""
    return isinstance(error, (ClientConnectorError, ConnectionTimeoutError))


def may_have_committed(error: BaseException) -> bool:
    if connection_setup_failed(error):
        return False
    if isinstance(error, ClientResponseError):
        return isinstance(error, ContentTypeError) or error.status == 408 or error.status >= 500
    return isinstance(error, (TimeoutError, ClientConnectionError, ClientPayloadError, ValueError))


class BunkrUploaderError(Exception): ...


class UploadSyncError(BunkrUploaderError): ...


class NodeUnavailableError(BunkrUploaderError): ...


class ChunkUploadError(BunkrUploaderError):
    def __init__(self, file: FileUpload, chunk: Chunk) -> None:
        self.message = f"Failed uploading chunk #{chunk.index + 1}/{chunk.total} of {file.uuid} ('{file.name}')"
        super().__init__(self.message)


class FileUploadError(BunkrUploaderError):
    def __init__(
        self, file: FileUpload, *, payload_size: int | None = None, incomplete_body: bool = False
    ) -> None:
        # Only requests carrying file bytes can be retried with smaller chunks.
        self.payload_size = payload_size
        self.incomplete_body = incomplete_body
        self.message = f"Failed to upload {file.path}"
        super().__init__(self.message)
