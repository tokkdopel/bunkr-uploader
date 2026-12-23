import asyncio
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from aiohttp import ClientConnectionError, ClientResponseError, RequestInfo
from multidict import CIMultiDict, CIMultiDictProxy
from yarl import URL

from bunkr import progress
from bunkr.api import BunkrAPI, _create_chunk_form
from bunkr.api.errors import UploadSyncError
from bunkr.api.upload import FileUpload
from bunkr.config import Config
from bunkr.uploader import BunkrUploader, _PendingUpload

FIRST = URL("https://first.example/api/")
SECOND = URL("https://second.example/api/")
THIRD = URL("https://third.example/api/")
OK = {"success": True, "files": [{"name": "sample.jpg", "url": "https://example.test/f/ok"}]}
SAME_NODE = {"success": True, "url": str(FIRST)}
NEW_NODE = {"success": True, "url": str(SECOND)}


def http_error(status):
    request = RequestInfo(FIRST / "upload", "POST", CIMultiDictProxy(CIMultiDict()))
    return ClientResponseError(request, (), status=status)


class FailoverTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.enterContext(patch("bunkr.uploader._GATEWAY_VISIBILITY_DELAYS", (0, 0, 0, 0)))
        self.listing = self.enterContext(patch.object(BunkrAPI, "list_uploads", return_value=[]))

    async def run_upload(self, data, replies, **options):
        client = BunkrUploader(Config(token="test", delay=0, chunk_size=2, **options))
        request = AsyncMock(side_effect=replies)
        info = SimpleNamespace(chunkSize=SimpleNamespace(max=2))
        with (
            tempfile.TemporaryDirectory() as tmp,
            patch.object(BunkrAPI, "check", new=AsyncMock(return_value=info)),
            patch.object(BunkrAPI, "_request_json", new=request),
            patch("bunkr.api._create_chunk_form", wraps=_create_chunk_form) as make_form,
            progress.new_progress(),
            self.assertLogs("bunkr.uploader", level="WARNING"),
        ):
            path = Path(tmp) / "sample"
            path.write_bytes(data)
            result = await client._upload(FileUpload.create(path), FIRST)
            await client._recover_pending([result], None)
        destinations = [call.args[0] for call in request.await_args_list]
        chunks = [(call.args[1].index, call.args[1].data) for call in make_form.call_args_list]
        return result.success, destinations, chunks

    async def test_direct_502_before_payload_switches_node(self):
        self.assertEqual(
            await self.run_upload(b"a", [http_error(502), NEW_NODE, OK]),
            (True, [FIRST / "upload", "node", SECOND / "upload"], []),
        )
        self.listing.assert_not_awaited()

    async def test_gateway_error_during_write_retries_only_before_final_block(self):
        first_block = b"a" * 65536
        last_block = b"b"
        data = first_block + last_block
        info = SimpleNamespace(chunkSize=SimpleNamespace(max=len(data)))
        with tempfile.TemporaryDirectory() as tmp, progress.new_progress():
            path = Path(tmp) / "sample.jpg"
            path.write_bytes(data)
            for status in (502, 503):
                for block in (first_block, last_block):
                    with self.subTest(status=status, final=block is last_block):
                        client = BunkrUploader(Config(token="test", delay=0))
                        self.listing.reset_mock()
                        destinations = []

                        async def write(part, *, target=block, code=status):
                            if bytes(part) == target:
                                raise http_error(code)

                        async def send(url, *, form, headers, calls=destinations, writer=write):
                            calls.append(url)
                            if len(calls) == 1:
                                await form().write(SimpleNamespace(write=writer))
                            return OK

                        with (
                            patch.object(BunkrAPI, "check", return_value=info),
                            patch.object(BunkrAPI, "_request_json", side_effect=send),
                            patch.object(
                                BunkrUploader, "_request_upload_server", return_value=SECOND
                            ),
                            self.assertLogs("bunkr.uploader", "WARNING"),
                        ):
                            if block is last_block:
                                result = await client._upload(FileUpload.create(path), FIRST)
                                self.listing.assert_not_awaited()
                                with self.assertRaises(UploadSyncError):
                                    await client._recover_pending([result], None)
                                self.assertEqual(self.listing.await_count, 5)
                                self.assertEqual(destinations, [FIRST / "upload"])
                            else:
                                result = await client._upload(FileUpload.create(path), FIRST)
                                self.assertTrue(result.success)
                                self.listing.assert_not_awaited()
                                retry = SECOND if status == 502 else FIRST
                                self.assertEqual(destinations, [FIRST / "upload", retry / "upload"])

    async def test_repeated_node_does_not_waste_the_next_upload(self):
        self.assertEqual(
            await self.run_upload(b"a", [http_error(502), SAME_NODE, NEW_NODE, OK]),
            (True, [FIRST / "upload", "node", "node", SECOND / "upload"], []),
        )

    async def test_transient_lookup_failure_does_not_consume_an_upload_attempt(self):
        self.enterContext(patch("bunkr.uploader.API_BACKOFF", (0,)))
        for error in (http_error(503), TimeoutError(), ClientConnectionError()):
            with self.subTest(error=type(error).__name__):
                replies = [http_error(502), error, NEW_NODE, OK]
                self.assertEqual(
                    await self.run_upload(b"a", replies, retries=2),
                    (True, [FIRST / "upload", "node", "node", SECOND / "upload"], []),
                )

    async def test_failed_lookup_keeps_both_batch_results(self):
        for status, attempts in ((503, 3), (403, 1)):
            with self.subTest(status=status), tempfile.TemporaryDirectory() as tmp:
                saved = []
                config = Config(token="test", concurrent_uploads=1, delay=0)
                client = BunkrUploader(config, upload_callback=saved.append)
                files = []
                for name in ("first.jpg", "second.jpg"):
                    path = Path(tmp) / name
                    path.write_bytes(name[0].encode())
                    files.append(FileUpload.create(path))

                replies = [SAME_NODE, http_error(502)]
                replies.extend(http_error(status) for _ in range(attempts))
                replies.extend([NEW_NODE, OK])
                request = AsyncMock(side_effect=replies)
                info = SimpleNamespace(chunkSize=SimpleNamespace(max=2))
                with (
                    patch.object(BunkrUploader, "_prepare_uploads", return_value=tuple(files)),
                    patch.object(BunkrAPI, "check", return_value=info),
                    patch.object(BunkrAPI, "list_uploads", return_value=[]),
                    patch.object(BunkrAPI, "_request_json", new=request),
                    self.assertLogs("bunkr.uploader", level="ERROR"),
                ):
                    results = await client.upload(Path(tmp))

                self.assertEqual([r.file for r in results], files)
                self.assertEqual(saved, results)
                self.assertEqual([r.result.success for r in results], [False, True])
                self.assertIsNone(results[0].result.files[0].url)
                self.assertEqual(request.await_count, attempts + 4)

    async def test_only_node_available_has_bounded_lookup(self):
        self.assertEqual(
            await self.run_upload(b"a", [http_error(502), SAME_NODE, SAME_NODE, SAME_NODE, OK]),
            (True, [FIRST / "upload", "node", "node", "node", FIRST / "upload"], []),
        )

    async def test_chunk_502_restarts_from_first_byte(self):
        self.assertEqual(
            await self.run_upload(b"abcd", [OK, http_error(502), NEW_NODE, OK, OK, OK]),
            (
                True,
                [FIRST / "upload"] * 2
                + ["node", SECOND / "upload", SECOND / "upload", SECOND / "upload/finishchunks"],
                [(0, b"ab"), (1, b"cd"), (0, b"ab"), (1, b"cd")],
            ),
        )

    async def test_finish_502_never_restarts_an_unconfirmed_write(self):
        with self.assertRaisesRegex(UploadSyncError, "No automatic resend"):
            await self.run_upload(b"abc", [OK, OK, http_error(502)])
        self.assertEqual(self.listing.await_count, 5)

    async def test_default_allows_three_attempts(self):
        third_node = {"success": True, "url": str(THIRD)}
        for success in (True, False):
            with self.subTest(success=success):
                replies = [http_error(502), NEW_NODE, http_error(502), third_node]
                replies.append(OK if success else http_error(502))
                self.assertEqual(
                    await self.run_upload(b"a", replies),
                    (
                        success,
                        [FIRST / "upload", "node", SECOND / "upload", "node", THIRD / "upload"],
                        [],
                    ),
                )

    async def test_no_discovery_after_last_attempt(self):
        self.assertEqual(
            await self.run_upload(b"a", [http_error(502), NEW_NODE, http_error(502)], retries=2),
            (False, [FIRST / "upload", "node", SECOND / "upload"], []),
        )

    async def test_other_status_retries_same_node(self):
        self.assertEqual(
            await self.run_upload(b"a", [http_error(503), OK]),
            (True, [FIRST / "upload"] * 2, []),
        )
        self.assertEqual(
            await self.run_upload(b"abc", [http_error(503), OK, OK, OK]),
            (
                True,
                [FIRST / "upload"] * 3 + [FIRST / "upload/finishchunks"],
                [(0, b"ab"), (0, b"ab"), (1, b"c")],
            ),
        )


class CooldownTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.client = BunkrUploader(Config(token="test", retries=1, delay=0, chunk_size=2))
        self.enterContext(patch("bunkr.uploader._GATEWAY_VISIBILITY_DELAYS", (0, 0, 0, 0)))
        self.enterContext(patch.object(BunkrAPI, "list_uploads", return_value=[]))
        self.clock = self.enterContext(patch("bunkr.uploader.monotonic", return_value=100))
        info = SimpleNamespace(chunkSize=SimpleNamespace(max=2))
        self.enterContext(patch.object(BunkrAPI, "check", return_value=info))
        self.request = self.enterContext(patch.object(BunkrAPI, "_request_json"))
        self.enterContext(progress.new_progress())
        self.folder = Path(self.enterContext(tempfile.TemporaryDirectory()))

    def sample(self, name="sample", data=b"a"):
        path = self.folder / name
        path.write_bytes(data)
        return FileUpload.create(path)

    async def fail(self, server, status=502):
        self.request.side_effect = [http_error(status)]
        with self.assertLogs("bunkr.uploader", level="ERROR"):
            result = await self.client._upload(self.sample(), server)
        self.assertFalse(result.success)

    async def succeed(self, server):
        self.request.side_effect = [OK]
        result = await self.client._upload(self.sample(), server)
        self.assertTrue(result.success)

    async def select(self, *nodes, previous=None, recovery=False):
        self.request.side_effect = nodes
        before = self.request.await_count
        selected = await self.client._request_upload_server(previous=previous, recovery=recovery)
        self.assertEqual(self.request.await_count - before, len(nodes))
        return selected

    async def test_repeated_500_cools_only_the_failing_node_and_keeps_writes_pending(self):
        with patch("bunkr.uploader.progress.note") as note:
            for _ in range(2):
                self.request.side_effect = [http_error(500)]
                result = await self.client._upload(self.sample(), FIRST)
                self.assertIsInstance(result, _PendingUpload)
                self.assertEqual(await self.select(SAME_NODE), FIRST)
            await self.succeed(SECOND)
            self.request.side_effect = [http_error(500)]
            result = await self.client._upload(self.sample(), FIRST)
            self.assertIsInstance(result, _PendingUpload)
            note.assert_any_call("Cooldown", f"{FIRST.host}  /  HTTP 500  /  300s")
            self.assertEqual(await self.select(SAME_NODE, NEW_NODE), SECOND)
            self.clock.return_value = 400
            self.assertEqual(await self.select(SAME_NODE), FIRST)

    async def test_third_502_on_last_attempt_starts_five_minute_cooldown(self):
        await self.fail(FIRST)
        await self.fail(FIRST)
        self.assertEqual(await self.select(SAME_NODE), FIRST)
        await self.fail(FIRST)
        self.clock.return_value = 399
        self.assertEqual(await self.select(SAME_NODE, NEW_NODE), SECOND)
        self.client._record_failure(FIRST, "HTTP 502")  # Late response, same timer.
        self.clock.return_value = 400
        self.assertEqual(await self.select(SAME_NODE), FIRST)
        await self.fail(FIRST)
        self.assertEqual(await self.select(SAME_NODE), FIRST)

    async def test_progressive_cooldown_doubles_only_after_another_streak_and_caps(self):
        with patch("bunkr.uploader.progress.note") as note:
            for seconds in (300, 600, 1200, 1200):
                for _ in range(2):
                    await self.fail(FIRST)
                self.assertEqual(await self.select(SAME_NODE), FIRST)
                await self.fail(FIRST)
                note.assert_called_with("Cooldown", f"{FIRST.host}  /  HTTP 502  /  {seconds}s")
                self.clock.return_value += seconds - 1
                self.assertEqual(await self.select(SAME_NODE, NEW_NODE), SECOND)
                self.client._record_failure(FIRST, "HTTP 502")
                self.clock.return_value += 1
                self.assertEqual(await self.select(SAME_NODE), FIRST)

    async def test_progressive_cooldown_resets_after_success_or_quiet_period(self):
        for reset in ("success", "quiet"):
            with self.subTest(reset=reset):
                for _ in range(3):
                    await self.fail(FIRST)
                self.clock.return_value += 300
                if reset == "success":
                    await self.succeed(FIRST)
                else:
                    self.clock.return_value += 300
                for _ in range(3):
                    await self.fail(FIRST)
                self.clock.return_value += 300
                self.assertEqual(await self.select(SAME_NODE), FIRST)
                await self.succeed(FIRST)

    async def test_progressive_cooldown_does_not_mix_failure_streaks_or_servers(self):
        for _ in range(3):
            self.client._record_failure(FIRST, "Timeout")
        self.clock.return_value += 310
        for reason in ("HTTP 502", "Timeout", "Timeout"):
            self.client._record_failure(FIRST, reason)
        self.assertEqual(await self.select(SAME_NODE), FIRST)
        self.client._record_failure(FIRST, "Timeout")
        for _ in range(3):
            self.client._record_failure(SECOND, "Timeout")
        self.clock.return_value += 300
        self.assertEqual(await self.select(SAME_NODE, NEW_NODE), SECOND)
        self.clock.return_value += 300
        self.assertEqual(await self.select(SAME_NODE), FIRST)

    async def test_only_server_can_recover_during_extended_cooldown(self):
        for _ in range(3):
            await self.fail(FIRST)
        self.clock.return_value += 310
        for _ in range(3):
            await self.fail(FIRST)
        self.clock.return_value += 299
        self.assertIsNone(await self.select(SAME_NODE, SAME_NODE, SAME_NODE))
        self.clock.return_value += 1
        self.assertEqual(await self.select(SAME_NODE, NEW_NODE), SECOND)
        self.assertIsNone(await self.select(SAME_NODE, SAME_NODE, SAME_NODE, previous=FIRST))
        self.assertEqual(await self.select(SAME_NODE, SAME_NODE, SAME_NODE), FIRST)
        await self.succeed(FIRST)
        self.assertEqual(await self.select(SAME_NODE), FIRST)
        for _ in range(3):
            await self.fail(FIRST)
        self.clock.return_value += 300
        self.assertEqual(await self.select(SAME_NODE), FIRST)

    async def test_recovery_excludes_the_original_node_even_when_only_a_probe_remains(self):
        for _ in range(2):
            for _ in range(3):
                self.client._record_failure(FIRST, "HTTP 502")
            self.clock.return_value += 300
        offers = SAME_NODE, NEW_NODE, SAME_NODE
        # A safe retry can use SECOND. An uncertain write to SECOND cannot.
        self.assertEqual(await self.select(*offers, previous=SECOND), SECOND)
        self.assertEqual(await self.select(*offers, previous=SECOND, recovery=True), FIRST)
        self.assertIsNone(
            await self.select(SAME_NODE, SAME_NODE, SAME_NODE, previous=FIRST, recovery=True)
        )

    async def test_success_and_unrelated_errors_break_the_streak(self):
        for status in (200, 400, 503):
            with self.subTest(status=status):
                await self.fail(FIRST)
                await self.fail(FIRST)
                if status == 200:
                    await self.succeed(FIRST)
                else:
                    await self.fail(FIRST, status)
                await self.fail(FIRST)
                self.assertEqual(await self.select(SAME_NODE), FIRST)
                await self.succeed(FIRST)

    async def test_chunk_and_finish_failures_count_once_and_retry_avoids_cooling_node(self):
        with self.assertLogs("bunkr.uploader", level="ERROR"):
            self.request.side_effect = [OK, http_error(502)]
            result = await self.client._upload(self.sample(data=b"abc"), FIRST)
            self.assertFalse(result.success)
            self.request.side_effect = [OK, OK, http_error(502)]
            result = await self.client._upload(self.sample(data=b"abc"), FIRST)
            with self.assertRaises(UploadSyncError):
                await self.client._recover_pending([result], None)
            self.assertEqual(await self.select(SAME_NODE), FIRST)
            await self.fail(FIRST)
            self.client.config.retries = 2
            third_node = {"success": True, "url": str(THIRD)}
            self.request.side_effect = [http_error(502), SAME_NODE, third_node, OK]
            result = await self.client._upload(self.sample(), SECOND)
        self.assertTrue(result.success)
        self.assertEqual(self.request.await_args.args[0], THIRD / "upload")

    async def test_fallback_only_uses_previous_if_still_available(self):
        for _ in range(3):
            await self.fail(FIRST)
        self.assertEqual(await self.select(NEW_NODE, SAME_NODE, SAME_NODE, previous=SECOND), SECOND)
        self.clock.return_value += 30
        for _ in range(3):
            await self.fail(SECOND)
        self.assertIsNone(await self.select(NEW_NODE, SAME_NODE, NEW_NODE))
        self.clock.return_value = 400
        self.assertEqual(await self.select(SAME_NODE), FIRST)

    async def test_parallel_files_share_cooldown_only_within_one_client(self):
        barrier = asyncio.Barrier(3)

        async def fail_together(*args, **kwargs):
            await barrier.wait()
            raise http_error(502)

        self.request.side_effect = fail_together
        files = [self.sample(f"{i}.jpg") for i in range(3)]
        with self.assertLogs("bunkr.uploader", level="ERROR"):
            async with asyncio.timeout(5):
                results = await asyncio.gather(
                    *(self.client._upload(file, FIRST) for file in files)
                )
        self.assertFalse(any(result.success for result in results))
        self.assertEqual(await self.select(SAME_NODE, NEW_NODE), SECOND)
        other = BunkrUploader(self.client.config)
        self.request.side_effect = [SAME_NODE]
        self.assertEqual(await other._request_upload_server(), FIRST)
