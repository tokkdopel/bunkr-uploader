import asyncio
import tempfile
import unittest
from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, call, patch

from aiohttp import ClientResponseError, ConnectionTimeoutError, SocketTimeoutError
from yarl import URL

from bunkr import progress
from bunkr.__main__ import _upload
from bunkr.api import BunkrAPI
from bunkr.api.errors import NodeUnavailableError, UploadSyncError
from bunkr.api.responses import NodeResponse, UploadResponse
from bunkr.api.upload import FileUpload
from bunkr.config import Config
from bunkr.uploader import BunkrUploader

FIRST = URL("https://first.example/api/")
SECOND = URL("https://second.example/api/")
NODE = NodeResponse(url=str(SECOND))
OK = {"success": True, "files": [{"name": "sample.jpg", "url": "https://example.test/f/ok"}]}


class StartupTimeoutTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.request = self.enterContext(patch.object(BunkrAPI, "_request_json"))
        self.sleep = self.enterContext(patch("bunkr.api.asyncio.sleep", new_callable=AsyncMock))
        self.api = BunkrAPI("local-fake")
        self.enterContext(
            patch.object(
                BunkrAPI, "check", return_value=SimpleNamespace(chunkSize=SimpleNamespace(max=8))
            )
        )

    async def test_token_timeout_retries_verification_only(self):
        self.request.side_effect = [
            SocketTimeoutError("slow"),
            {
                "success": True,
                "defaultRetentionPeriod": 0,
                "group": "demo",
                "username": "demo",
                "retentionPeriods": [],
                "permissions": dict.fromkeys(
                    ["admin", "moderator", "superadmin", "user", "vip", "vvip"], False
                ),
            },
        ]
        with self.assertLogs("bunkr.api", "WARNING") as logs:
            await self.api.connect()
        self.assertIn("Token verification", logs.output[0])
        self.assertNotIn("local-fake", logs.output[0])
        self.assertEqual(
            self.request.await_args_list, [call("tokens/verify", token="local-fake")] * 2
        )
        self.sleep.assert_awaited_once_with(5)

    async def test_repeated_album_page_stops_before_create(self):
        self.request.return_value = {"albums": [{}] * 50}
        albums = [SimpleNamespace(id=i, name=f"album-{i}") for i in range(50)]
        client = BunkrUploader(Config(token="test"))
        with (
            patch("bunkr.api._parse_albums", side_effect=[albums, albums]),
            patch.object(BunkrAPI, "create_album") as create,
            self.assertRaisesRegex(UploadSyncError, "Repeated album"),
        ):
            await client._get_album_id("missing")
        create.assert_not_awaited()
        self.assertEqual(self.request.await_count, 2)

    async def test_permanent_timeout_never_starts_batch(self):
        self.request.side_effect = TimeoutError()
        with (
            patch("bunkr.__main__.setup_logger", return_value=nullcontext(None)),
            patch.object(BunkrUploader, "upload") as send,
            self.assertLogs("bunkr", "WARNING") as logs,
            self.assertRaises(SystemExit) as status,
        ):
            await _upload(Path(), False, Config(token="local-fake"))
        self.assertEqual(status.exception.code, 1)
        self.assertIn("Token verification unavailable after 5 attempts", logs.output[-1])
        self.assertNotIn("local-fake", "\n".join(logs.output))
        self.assertEqual(self.sleep.await_args_list, [call(5), call(10), call(20), call(40)])
        send.assert_not_awaited()

    async def test_http_denial_does_not_retry(self):
        for status in (401, 403):
            with self.subTest(status=status):
                self.request.side_effect = ClientResponseError(None, (), status=status)
                with self.assertRaisesRegex(UploadSyncError, f"HTTP {status}"):
                    await self.api.connect()
        self.assertEqual(self.request.await_count, 2)
        self.sleep.assert_not_awaited()

    async def test_retry_album_read_but_not_create(self):
        self.api.retry_delay = 7
        self.request.side_effect = [TimeoutError(), {"albums": []}, TimeoutError()]
        with self.assertLogs("bunkr.api", "WARNING"):
            self.assertEqual(await self.api.albums(), [])
        with self.assertRaises(TimeoutError):
            await self.api.create_album("example")
        self.assertEqual(
            [c.args[0] for c in self.request.await_args_list], ["albums/0", "albums/0", "albums"]
        )
        self.sleep.assert_awaited_once_with(7)


class UploadTimeoutTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.client = BunkrUploader(
            Config(token="test", retries=2, chunk_retries=5, delay=0, chunk_size=2)
        )
        self.enterContext(progress.new_progress())
        info = SimpleNamespace(chunkSize=SimpleNamespace(max=2))
        self.enterContext(patch.object(BunkrAPI, "check", return_value=info))
        self.request = self.enterContext(patch.object(BunkrAPI, "_request_json"))
        self.node = self.enterContext(patch.object(BunkrAPI, "node", return_value=NODE))
        self.listing = self.enterContext(patch.object(BunkrAPI, "list_uploads", return_value=[]))
        self.sleep = self.enterContext(
            patch("bunkr.uploader.asyncio.sleep", new_callable=AsyncMock)
        )

    async def send(self, data, replies):
        path = self.folder / "sample.jpg"
        path.write_bytes(data)
        file = FileUpload.create(path)
        before = file.uuid
        self.request.side_effect = replies
        with self.assertLogs("bunkr.uploader", "DEBUG") as logs:
            result = await self.client._upload(file, FIRST)
        return result.success, before != file.uuid, "\n".join(logs.output)

    async def test_socket_timeout_defers_confirmation_without_replay(self):
        self.request.side_effect = [SocketTimeoutError("slow"), OK]
        path = self.folder / "sample.jpg"
        path.write_bytes(b"a")
        with self.assertLogs("bunkr", "WARNING"):
            result = await self.client._upload(FileUpload.create(path), FIRST)
        self.listing.assert_not_awaited()
        with self.assertRaisesRegex(UploadSyncError, "No automatic resend"):
            await self.client._recover_pending([result], None)
        self.assertEqual(self.listing.await_args_list, [call(None)] * 4)
        self.assertEqual(self.sleep.await_args_list, [call(1), call(2), call(4)])
        self.assertEqual(self.request.await_count, 1)
        self.node.assert_not_awaited()

    async def test_connection_timeout_changes_server(self):
        success, _, logs = await self.send(b"a", [ConnectionTimeoutError("slow"), OK])
        self.assertTrue(success)
        self.assertIn("Timeout: switching", logs)
        self.assertNotIn("HTTP 502", logs)
        self.listing.assert_not_awaited()
        self.assertEqual(
            [c.args[0] for c in self.request.await_args_list],
            [FIRST / "upload", SECOND / "upload"],
        )

    async def test_connection_setup_failure_retries_only_the_affected_chunk(self):
        success, changed, _ = await self.send(b"abc", [OK, ConnectionTimeoutError(), OK, OK])
        self.assertTrue(success)
        self.assertFalse(changed)
        self.assertEqual(self.request.await_count, 4)
        self.node.assert_not_awaited()
        self.listing.assert_not_awaited()

    async def test_ambiguous_chunk_failure_obeys_file_retry_limit_without_finishing(self):
        success, changed, _ = await self.send(b"abc", [OK, TimeoutError(), TimeoutError()])
        self.assertFalse(success)
        self.assertTrue(changed)
        self.assertEqual(
            [c.args[0] for c in self.request.await_args_list],
            [FIRST / "upload", FIRST / "upload", SECOND / "upload"],
        )
        self.node.assert_awaited_once()
        self.listing.assert_not_awaited()

    async def test_missing_or_invalid_chunk_ack_restarts_with_new_uuid(self):
        for reply in (None, {}, {"success": False}, {"success": "false"}, ValueError()):
            with self.subTest(reply=reply):
                self.request.reset_mock()
                success, changed, _ = await self.send(b"abc", [OK, reply, OK, OK, OK])
                self.assertTrue(success)
                self.assertTrue(changed)
                self.assertEqual(self.request.await_count, 5)
                self.node.assert_not_awaited()

    async def test_numeric_ack_does_not_restart_chunks(self):
        success, changed, _ = await self.send(b"abc", [{"success": 1}, OK, OK])
        self.assertTrue(success)
        self.assertFalse(changed)
        self.assertEqual(self.request.await_count, 3)

    async def test_read_timeout_on_second_chunk_restarts_on_new_server(self):
        success, changed, _ = await self.send(b"abc", [OK, SocketTimeoutError(), OK, OK, OK])
        self.assertTrue(success)
        self.assertTrue(changed)
        self.listing.assert_not_awaited()
        self.assertEqual(
            [c.args[0] for c in self.request.await_args_list],
            [FIRST / "upload"] * 2 + [SECOND / "upload"] * 2 + [SECOND / "upload/finishchunks"],
        )

    async def test_finish_connection_timeout_restarts_on_new_server(self):
        success, changed, _ = await self.send(
            b"abc", [OK, OK, ConnectionTimeoutError(), OK, OK, OK]
        )
        self.assertTrue(success)
        self.assertTrue(changed)
        self.assertEqual(self.request.await_args_list[3].args[0], SECOND / "upload")

    async def test_timeout_cooldown_is_bounded_and_resets_after_success(self):
        self.client.config.retries = 1
        clock = self.enterContext(patch("bunkr.uploader.monotonic", return_value=10))
        for _ in range(2):
            await self.send(b"a", [ConnectionTimeoutError()])
        self.request.side_effect = [OK]
        result = await self.client._upload(FileUpload.create(self.folder / "sample.jpg"), FIRST)
        self.assertTrue(result.success)
        for _ in range(2):
            await self.send(b"a", [ConnectionTimeoutError()])
        self.assertNotIn(FIRST, self.client._cooldowns)
        success, _, logs = await self.send(b"a", [ConnectionTimeoutError()])
        self.assertFalse(success)
        self.assertIn("Timeout: cooling down", logs)
        self.node.assert_not_awaited()
        first = NodeResponse(url=str(FIRST))
        self.node.side_effect = [first, NODE, first]
        self.assertEqual(await self.client._request_upload_server(), SECOND)
        clock.return_value = 310
        self.assertEqual(await self.client._request_upload_server(), FIRST)


class NodeTimeoutTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.config = Config(token="test", delay=0, concurrent_uploads=3, retries=1)
        self.saved = []
        self.client = BunkrUploader(self.config, upload_callback=self.saved.append)
        self.files = tuple(FileUpload.create(Path(f"{i}.jpg"), i + 1) for i in range(10))
        self.enterContext(patch.object(BunkrUploader, "_prepare_uploads", return_value=self.files))
        self.enterContext(patch.object(BunkrAPI, "list_uploads", return_value=[]))
        self.node = self.enterContext(patch.object(BunkrAPI, "node"))
        self.send = self.enterContext(
            patch.object(BunkrUploader, "_upload", return_value=UploadResponse.model_validate(OK))
        )

    async def test_concurrent_timeouts_run_one_probe_and_resume_same_files(self):
        started = asyncio.Barrier(3)
        calls = 0

        async def lookup():
            nonlocal calls
            calls += 1
            if calls <= 3:
                await started.wait()
                raise TimeoutError()
            return NODE

        self.node.side_effect = lookup
        with (
            patch("bunkr.uploader.API_BACKOFF", (0,)),
            self.assertLogs("bunkr.uploader", "INFO") as logs,
        ):
            results = await asyncio.wait_for(self.client.upload(Path()), timeout=3)
        self.assertEqual([r.file for r in results], list(self.files))
        self.assertCountEqual(results, self.saved)
        self.assertEqual(self.send.await_count, 10)
        self.assertEqual(calls, 13)
        self.assertEqual(sum("Pausing queue" in line for line in logs.output), 1)
        self.assertEqual(sum("Resuming queue" in line for line in logs.output), 1)

    async def test_outage_stops_queue_without_discarding_completed_work(self):
        self.node.side_effect = [NODE, TimeoutError(), TimeoutError(), TimeoutError()]
        with (
            patch("bunkr.uploader.API_BACKOFF", (0, 0)),
            self.assertLogs("bunkr.uploader", "WARNING"),
            self.assertRaisesRegex(NodeUnavailableError, "sync and resume"),
        ):
            await asyncio.wait_for(self.client.upload(Path()), timeout=3)
        self.assertEqual(self.node.await_count, 4)
        self.assertEqual([r.file for r in self.saved], [self.files[0]])
        self.assertTrue(self.client._nodes_ready.is_set())
        self.node.side_effect = None
        self.node.return_value = NODE
        results = await asyncio.wait_for(self.client.upload(Path()), timeout=3)
        self.assertEqual(len(results), 10)

    async def test_backoff_is_independent_of_file_attempts(self):
        self.node.side_effect = [TimeoutError()] * 4 + [NODE]
        with (
            patch("bunkr.uploader.asyncio.sleep", new_callable=AsyncMock) as sleep,
            self.assertLogs("bunkr.uploader", "INFO"),
        ):
            self.assertEqual(await self.client._request_upload_server(), SECOND)
        self.assertEqual(sleep.await_args_list, [call(5), call(10), call(20), call(40)])
        self.assertFalse(self.client._cooldowns)

    async def test_cancelling_recovery_releases_queue(self):
        self.node.side_effect = [TimeoutError(), NODE]
        with self.assertLogs("bunkr.uploader", "WARNING"):
            task = asyncio.create_task(self.client._request_upload_server())
            await asyncio.sleep(0)
            self.assertFalse(self.client._nodes_ready.is_set())
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
        self.assertTrue(self.client._nodes_ready.is_set())
        self.assertEqual(await self.client._request_upload_server(), SECOND)

    async def test_cli_exits_cleanly_on_persistent_outage(self):
        self.node.side_effect = TimeoutError()
        with (
            patch("bunkr.__main__.setup_logger", return_value=nullcontext(self.saved.append)),
            patch.object(BunkrAPI, "connect"),
            patch("bunkr.uploader.API_BACKOFF", (0, 0)),
            self.assertLogs("bunkr", "WARNING") as logs,
            self.assertRaises(SystemExit) as status,
        ):
            await _upload(Path(), False, self.config)
        self.assertEqual(status.exception.code, 1)
        self.assertIn("Run the same command again", logs.output[-1])
        self.send.assert_not_awaited()
        self.assertEqual(self.saved, [])
