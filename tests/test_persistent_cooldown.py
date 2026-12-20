import os
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from yarl import URL

from bunkr import cooldown
from bunkr.api import BunkrAPI
from bunkr.api.responses import NodeResponse, UploadResponse
from bunkr.api.upload import FileUpload
from bunkr.config import Config
from bunkr.uploader import BunkrUploader

FIRST = URL("https://first.example/api/")
SECOND = URL("https://second.example/api/")


class PersistentCooldownTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.directory = self.root / "cache"
        self.failing = self.client()

    def client(self):
        client = BunkrUploader(Config(token="test"), cooldown_dir=self.directory)
        self.addAsyncCleanup(client._api.aclose)
        return client

    async def select(self, client, *servers):
        replies = [NodeResponse(url=str(s)) for s in servers]
        with patch.object(BunkrAPI, "node", side_effect=replies) as node:
            result = await client._request_upload_server()
        self.assertEqual(node.await_count, len(servers))
        return result

    async def test_restart_keeps_only_the_remaining_time(self):
        for _ in range(2):
            self.failing._record_failure(FIRST, "HTTP 502")
        self.assertFalse(self.directory.exists())
        self.failing._record_failure(FIRST, "HTTP 502")
        (marker,) = self.directory.iterdir()
        self.assertEqual(marker.read_bytes(), b"")
        self.assertNotIn("first", marker.name)
        start = marker.stat().st_mtime
        with patch("bunkr.cooldown.time", return_value=start + 299):
            self.assertEqual(await self.select(self.client(), FIRST, SECOND), SECOND)
        self.assertEqual(marker.stat().st_mtime, start)
        with patch("bunkr.cooldown.time", return_value=start + 300):
            self.assertEqual(await self.select(self.client(), FIRST), FIRST)
        with patch("bunkr.cooldown.time", return_value=start - 1):
            self.assertEqual(await self.select(self.client(), FIRST), FIRST)

    async def test_late_success_does_not_clear_active_cooldown(self):
        client = self.client()

        async def late_success(*args):
            for _ in range(3):
                client._record_failure(FIRST, "Timeout")
            return UploadResponse(files=[])

        info = SimpleNamespace(chunkSize=SimpleNamespace(max=32))
        with (
            patch.object(BunkrAPI, "check", return_value=info),
            patch.object(BunkrUploader, "_direct_upload", side_effect=late_success),
        ):
            result = await client._upload(FileUpload.create(self.root / "photo.jpg", 3), FIRST)
        self.assertTrue(result.success)
        self.assertIsNone(await self.select(client, FIRST, FIRST, FIRST))
        self.assertEqual(await self.select(self.client(), FIRST, SECOND), SECOND)
        self.assertEqual(len(list(self.directory.iterdir())), 1)

    async def test_unwritable_cache_still_uses_memory(self):
        self.directory.write_text("not a directory")
        for _ in range(3):
            self.failing._record_failure(FIRST, "HTTP 502")
        self.assertEqual(await self.select(self.failing, FIRST, SECOND), SECOND)
        self.assertEqual(await self.select(self.client(), FIRST), FIRST)

    def test_cli_cache_is_independent_of_working_directory(self):
        with patch.dict(os.environ, LOCALAPPDATA=str(self.root), XDG_CACHE_HOME=str(self.root)):
            self.assertEqual(cooldown.cache_directory(), self.root / "bunkr" / "cooldowns")
