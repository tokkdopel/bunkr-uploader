import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

from yarl import URL

from bunkr.api import BunkrAPI, _create_chunk_form
from bunkr.api.upload import Chunk, FileUpload


class UploadFilenameTests(unittest.IsolatedAsyncioTestCase):
    async def multipart_bytes(self, form):
        writer = AsyncMock()
        await form().write(writer)
        return b"".join(call.args[0] for call in writer.write.await_args_list)

    async def test_direct_and_chunked_send_literal_utf8_filename(self):
        name = "Férias de verão (01) + 100% #1.mp4"
        header = f'name="files[]"; filename="{name}"'.encode()
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / name
            path.write_bytes(b"abc")
            upload = FileUpload.create(path)
            with patch.object(
                BunkrAPI,
                "_request_json",
                return_value={
                    "success": True,
                    "files": [{"name": "sample.jpg", "url": "https://example.test/f/ok"}],
                },
            ) as request:
                await BunkrAPI().upload(upload, URL("https://example.test/api/"))
            direct = request.await_args.kwargs["form"]
            chunked = _create_chunk_form(upload, Chunk(b"abc", 0, 1, 0), 3)
            for form in (direct, chunked):
                with self.subTest(form=form):
                    self.assertIn(header, await self.multipart_bytes(form))

    async def test_control_characters_cannot_create_multipart_headers(self):
        upload = FileUpload.create(Path("sample.mp4"), 3)
        upload.upload_name = "name\r\nExtra-Header: value.mp4"
        form = _create_chunk_form(upload, Chunk(b"abc", 0, 1, 0), 3)
        body = await self.multipart_bytes(form)
        self.assertNotIn(b"\r\nExtra-Header:", body)
        self.assertIn(b"%0D%0A", body)
