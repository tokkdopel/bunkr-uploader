from __future__ import annotations

from typing import TYPE_CHECKING

from aiohttp import ClientResponseError

if TYPE_CHECKING:
    from bunkr.api.upload import Chunk, FileUpload


def is_bad_gateway(error: BaseException | None) -> bool:
    return isinstance(error, ClientResponseError) and error.status == 502


class BunkrUploaderError(Exception): ...


class UploadSyncError(BunkrUploaderError): ...


class ChunkUploadError(BunkrUploaderError):
    def __init__(self, file: FileUpload, chunk: Chunk) -> None:
        self.message = f"Failed uploading chunk #{chunk.index + 1}/{chunk.total} of {file.uuid} ('{file.name}')"
        super().__init__(self.message)


class FileUploadError(BunkrUploaderError):
    def __init__(self, file: FileUpload) -> None:
        self.message = f"Failed to upload {file.path}"
        super().__init__(self.message)
