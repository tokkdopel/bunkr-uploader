import asyncio
import os
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from yarl import URL

from bunkr import cooldown
from bunkr.api import BunkrAPI
from bunkr.api.errors import FileUploadError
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

    def start_extended_cooldown(self):
        for _ in range(3):
            self.failing._record_failure(FIRST, "HTTP 502")
        (marker,) = self.directory.iterdir()
        # A fresh CLI sees the first cooldown expire and the server fail again.
        with patch("bunkr.cooldown.time", return_value=marker.stat().st_mtime + 311):
            restarted = self.client()
            for _ in range(3):
                restarted._record_failure(FIRST, "HTTP 502")
        return marker

    async def test_extended_cooldown_survives_restart_and_resets_on_recovery(self):
        marker = self.start_extended_cooldown()
        start = marker.stat().st_mtime
        with patch("bunkr.cooldown.time", return_value=start + 299):
            self.assertIsNone(await self.select(self.client(), FIRST, FIRST, FIRST))
        with patch("bunkr.cooldown.time", return_value=start + 301):
            client = self.client()
            self.assertEqual(await self.select(client, FIRST, SECOND), SECOND)
            self.assertEqual(await self.select(client, FIRST, FIRST, FIRST), FIRST)
            info = SimpleNamespace(chunkSize=SimpleNamespace(max=32))
            with (
                patch.object(BunkrAPI, "check", return_value=info),
                patch.object(
                    BunkrUploader, "_direct_upload", return_value=UploadResponse(files=[])
                ),
            ):
                result = await client._upload(FileUpload.create(self.root / "photo.jpg", 3), FIRST)
            self.assertTrue(result.success)
            self.assertFalse(marker.exists())
            self.assertEqual(await self.select(self.client(), FIRST), FIRST)

    async def test_failed_probe_is_shared_by_workers_and_does_not_restart_the_clock(self):
        marker = self.start_extended_cooldown()
        start = marker.stat().st_mtime
        client = self.client()

        async def timeout(upload, server):
            await asyncio.sleep(0)
            raise FileUploadError(upload) from TimeoutError()

        info = SimpleNamespace(chunkSize=SimpleNamespace(max=32))
        with (
            patch("bunkr.cooldown.time", return_value=start + 350),
            patch.object(BunkrAPI, "check", return_value=info),
            patch.object(BunkrUploader, "_direct_upload", side_effect=timeout) as send,
        ):
            # Both workers select a server before either starts its request.
            servers = [await self.select(client, FIRST, FIRST, FIRST) for _ in range(2)]
            self.assertEqual(servers, [FIRST, FIRST])
            results = await asyncio.gather(
                *(
                    client._upload(FileUpload.create(self.root / f"{i}.jpg", 3), server)
                    for i, server in enumerate(servers)
                )
            )
            send.assert_awaited_once()
            self.assertCountEqual([result.attempts for result in results], [0, 1])
            self.assertIsNone(await self.select(client, FIRST, FIRST, FIRST))
        self.assertEqual(marker.stat().st_mtime, start)
        with patch("bunkr.cooldown.time", return_value=start + 599):
            self.assertIsNone(await self.select(self.client(), FIRST, FIRST, FIRST))
        with patch("bunkr.cooldown.time", return_value=start + 600):
            self.assertEqual(await self.select(self.client(), FIRST), FIRST)

    async def test_invalid_cooldown_marker_is_ignored(self):
        marker = self.start_extended_cooldown()
        for data in (b":used", b"unreadable", b"-600", b"999999999999999999"):
            with self.subTest(data=data):
                marker.write_bytes(data)
                self.assertEqual(await self.select(self.client(), FIRST), FIRST)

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
