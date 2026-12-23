import asyncio
import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from aiohttp import ClientResponseError, ClientSession, ClientTimeout, web
from aiohttp.test_utils import TestServer
from pydantic import ByteSize

from bunkr.api import BunkrAPI
from bunkr.api.errors import FileUploadError, UploadSyncError
from bunkr.api.responses import FileResponse, ListedUpload, NodeResponse, UploadResponse
from bunkr.config import Config
from bunkr.uploader import BunkrUploader


class TimeoutRecoveryTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.path = self.folder / "sample file.jpg"
        self.path.write_bytes(b"abc")
        self.saved = []
        self.config = Config(token="test", album="Photos", delay=0, retries=2)
        self.client = BunkrUploader(self.config, upload_callback=self.saved.append)
        self.addAsyncCleanup(self.client._api.aclose)
        self.enterContext(patch.object(BunkrUploader, "_get_album_id", return_value=42))
        info = SimpleNamespace(
            chunkSize=SimpleNamespace(max=4),
            maxSize=ByteSize(1024),
            stripTags=SimpleNamespace(blacklistExtensions=set()),
        )
        self.enterContext(patch.object(BunkrAPI, "check", return_value=info))
        app = web.Application()
        app.router.add_get("/api/uploads/{page}", self.listing)
        app.router.add_post("/api/upload", self.upload)
        app.router.add_post("/api/upload/finishchunks", self.finish)
        server = await self.enterAsyncContext(TestServer(app, host="127.0.0.1"))
        base = server.make_url("/api/")
        self.enterContext(patch("bunkr.api._API_ENTRYPOINT", base))
        self.node = self.enterContext(
            patch.object(BunkrAPI, "node", return_value=NodeResponse(url=str(base)))
        )
        self.reads = []
        self.posts = []
        self.pages = []
        self.status = 504
        self.release = asyncio.Event()
        self.addCleanup(self.release.set)

    def entry(self, index=7, **kwargs):
        return {
            "id": index,
            "albumid": 42,
            "size": 3,
            "original": "sample%20file.jpg",
            "slug": f"s{index}",
            "basedomain": "example.test",
        } | kwargs

    async def listing(self, request):
        self.reads.append((request.headers["Filters"], int(request.match_info["page"])))
        page = self.pages.pop(0)
        if isinstance(page, int):
            return web.Response(status=page)
        return web.json_response({"files": page})

    async def upload(self, request):
        form = await request.post()
        form["files[]"].file.close()
        if "dzuuid" in form:
            self.first_id = form["dzuuid"]
            self.posts.append(int(form["dzchunkindex"]))
            return web.json_response({"success": True})
        self.posts.append("direct")
        if self.status is None:
            await self.release.wait()
        return self.reply(request)

    async def finish(self, request):
        await request.json()
        self.posts.append("finish")
        return self.reply(request)

    def reply(self, request):
        if self.status == "disconnect":
            request.transport.close()
            return web.Response()
        if self.status == "empty":
            return web.json_response({"success": True})
        if self.status == "malformed":
            return web.Response(text="{", content_type="application/json")
        return web.Response(status=self.status or 200)

    async def alternative(self, *, status=200, count=1):
        """Offer a second local node after the initial group of uploads."""
        self.enterContext(patch("bunkr.uploader._GATEWAY_VISIBILITY_DELAYS", (0, 0, 0, 0)))
        self.enterContext(patch("bunkr.uploader._VISIBILITY_DELAYS", (0, 0, 0)))
        self.enterContext(patch("bunkr.uploader._RECHECK_DELAY", 0))
        self.replays = []
        self.retry_ids = []

        def reply(name):
            if status != 200:
                return web.Response(status=status)
            slug = "s7" if name == self.path.name else "s8"
            return web.json_response(
                {
                    "success": True,
                    "files": [{"name": name, "url": f"https://example.test/f/{slug}"}],
                }
            )

        async def send(request):
            form = await request.post()
            part = form["files[]"]
            part.file.close()
            if "dzuuid" in form:
                self.retry_ids.append(form["dzuuid"])
                self.replays.append(int(form["dzchunkindex"]))
                return web.json_response({"success": True})
            self.replays.append(part.filename)
            return reply(part.filename)

        async def finish(request):
            await request.json()
            self.replays.append("finish")
            return reply(self.path.name)

        app = web.Application()
        app.router.add_post("/api/upload", send)
        app.router.add_post("/api/upload/finishchunks", finish)
        server = await self.enterAsyncContext(TestServer(app, host="127.0.0.1"))
        node = NodeResponse(url=str(server.make_url("/api/")))
        self.node.side_effect = [self.node.return_value] * count + [node] * count
        return node

    async def test_reused_url_does_not_block_retry_of_another_file(self):
        alternative = await self.alternative(count=2)
        (self.folder / "z.jpg").write_bytes(b"xyz")
        existing = self.entry(7, original="renamed.jpeg")
        self.pages = [[existing]] * 6 + [[existing, self.entry(8, original="z.jpg")]]
        self.node.side_effect = [alternative, self.node.return_value, alternative]
        results = await self.client.upload(self.folder)
        self.assertEqual(self.posts, ["direct"])
        self.assertEqual(self.replays, [self.path.name, "z.jpg"])
        self.assertTrue(await self.client.verify(results))
        self.assertEqual(self.client.summary.verification.reused, 1)
        self.assertEqual(self.client.summary.pending, 0)

    async def test_batch_defers_two_files_after_three_gateway_failures(self):
        # 38 local files, one duplicate. The fourth and fifth selections each
        # exhaust three node lookups before another worker gets a healthy node.
        for i in range(37):
            (self.folder / f"{i:02}.jpg").write_bytes(i.to_bytes(3, "little"))
        self.path.write_bytes(bytes(3))
        self.config.retries = 5
        failing = self.node.return_value
        healthy = NodeResponse(url="https://healthy.example/api/")
        self.node.side_effect = [failing] * 9 + [healthy] * 37
        stored = []
        rejected = []
        reads = []

        async def send(file, server):
            if server == failing.url:
                rejected.append(file.name)
                raise FileUploadError(file) from ClientResponseError(None, (), status=502)
            index = len(stored) + 1
            stored.append(ListedUpload(**self.entry(index, original=file.name)))
            response = FileResponse(name=file.name, url=f"https://example.test/f/s{index}")
            return UploadResponse(files=[response])

        async def listing(album_id):
            reads.append(len(stored))
            return stored.copy()

        with (
            patch.object(BunkrUploader, "_direct_upload", side_effect=send),
            patch.object(BunkrAPI, "list_uploads", side_effect=listing),
            patch("bunkr.uploader._GATEWAY_VISIBILITY_DELAYS", (0, 0, 0, 0)),
            patch("bunkr.uploader._RECHECK_DELAY", 0),
            self.assertLogs("bunkr", "INFO") as logs,
        ):
            results = await self.client.upload(self.folder)
            self.assertTrue(await self.client.verify(results))
            self.assertEqual(await self.client.upload(self.folder), [])

        self.assertEqual(len(rejected), 3)
        self.assertEqual(len(self.saved), 37)
        self.assertEqual(len({row.original for row in stored}), 37)
        self.assertEqual([r.file.name for r in results], [f"{i:02}.jpg" for i in range(37)])
        self.assertEqual(self.node.await_count, 46)
        self.assertEqual(reads, [0] + [32] * 6 + [34, 36, 37, 37])
        output = "\n".join(logs.output)
        self.assertEqual(output.count("Deferring "), 2)
        self.assertEqual(output.count("Pending confirmation:"), 3)
        self.assertIn("Checking destination for 3 pending upload(s)", output)
        self.assertIn("Present: 37/37", output)

    async def test_deferred_file_keeps_first_attempt_and_does_not_block_queue(self):
        healthy = await self.alternative()
        cooling = self.node.return_value
        for _ in range(3):
            self.client._record_failure(cooling.url, "HTTP 502")
        self.config.retries = 1
        (self.folder / "z.jpg").write_bytes(b"xyz")
        self.node.side_effect = [cooling] * 3 + [healthy, healthy]
        first = self.entry(8, original="z.jpg")
        self.pages = [[], [first], [first, self.entry()]]
        with self.assertLogs("bunkr", "INFO") as logs:
            results = await self.client.upload(self.folder)
        self.assertEqual(self.posts, [])
        self.assertEqual(self.replays, ["z.jpg", self.path.name])
        self.assertEqual([r.file.name for r in results], [self.path.name, "z.jpg"])
        self.assertEqual(len(self.saved), 2)
        self.assertNotIn("Checking destination for", "\n".join(logs.output))
        self.assertEqual(self.node.await_count, 5)
        self.assertTrue(await self.client.verify(results))

    async def test_no_healthy_server_after_final_selection_leaves_file_pending(self):
        cooling = self.node.return_value
        for _ in range(3):
            self.client._record_failure(cooling.url, "Timeout")
        self.pages = [[]]
        with self.assertRaisesRegex(UploadSyncError, "Still deferred"):
            await self.client.upload(self.folder)
        self.assertEqual(self.node.await_count, 9)
        self.assertEqual(self.posts, [])
        self.assertEqual(self.saved, [])
        self.assertEqual(len(self.reads), 1)

    async def test_final_selection_waits_once_for_all_deferred_groups(self):
        healthy = await self.alternative()
        cooling = self.node.return_value
        for _ in range(3):
            self.client._record_failure(cooling.url, "HTTP 502")
        (self.folder / "z.jpg").write_bytes(b"xyz")
        self.config.concurrent_uploads = 1
        self.config.retries = 1
        self.config.delay = 3
        self.node.side_effect = [cooling] * 12 + [healthy, healthy]
        self.pages = [[], [], [self.entry()], [self.entry(), self.entry(8, original="z.jpg")]]

        with (
            patch("bunkr.uploader.asyncio.sleep") as sleep,
            patch("bunkr.uploader.progress.phase") as phase,
        ):
            results = await self.client.upload(self.folder)
        phase.assert_any_call("Round 2", "Final server selection", delay=3)
        self.assertEqual([c.args[0] for c in sleep.await_args_list if c.args[0]], [3])
        self.assertTrue(await self.client.verify(results))
        self.assertEqual(self.node.await_count, 14)
        self.assertEqual(self.posts, [])
        self.assertEqual(self.replays, [self.path.name, "z.jpg"])
        self.assertEqual(self.saved, results)
        self.assertEqual(self.client.summary.pending, 0)

    async def test_deferred_file_appearing_in_album_is_not_sent_or_claimed(self):
        healthy = await self.alternative()
        cooling = self.node.return_value
        for _ in range(3):
            self.client._record_failure(cooling.url, "HTTP 502")
        self.node.side_effect = [cooling] * 3 + [healthy]
        self.pages = [[], [self.entry()]]
        with self.assertRaisesRegex(UploadSyncError, "Still deferred"):
            await self.client.upload(self.folder)
        self.assertEqual(self.posts, [])
        self.assertEqual(self.replays, [])
        self.assertEqual(self.saved, [])

    async def test_deferred_chunked_file_gets_one_round_then_confirmation(self):
        healthy = await self.alternative(status=502)
        cooling = self.node.return_value
        for _ in range(3):
            self.client._record_failure(cooling.url, "HTTP 502")
        self.node.side_effect = [cooling] * 3 + [healthy]
        self.path.write_bytes(b"abcdef")
        row = self.entry(size=6)
        self.pages = [[], [], [row], [row]]
        results = await self.client.upload(self.folder)
        self.assertTrue(await self.client.verify(results))
        self.assertEqual(self.posts, [])
        self.assertEqual(self.replays, [0, 1, "finish"])
        self.assertEqual(self.saved, results)
        self.assertEqual(self.node.await_count, 4)

    async def test_second_round_on_alternative_node_records_one_result(self):
        await self.alternative()
        self.status = 502
        self.pages = [[]] * 7 + [[self.entry()]]
        results = await self.client.upload(self.folder)
        self.assertTrue(await self.client.verify(results))
        self.assertFalse(self.pages)
        self.assertEqual(self.posts, ["direct"])
        self.assertEqual(self.replays, [self.path.name])
        self.assertEqual(self.saved, results)
        self.assertEqual(len(results), 1)
        self.assertEqual(self.node.await_count, 2)

    async def test_final_selection_retries_only_the_file_that_lacked_a_server(self):
        healthy = await self.alternative()
        (self.folder / "z.jpg").write_bytes(b"xyz")
        self.status = 502
        # Both writes lose their replies. Only z.jpg gets an alternative
        # during the first selection. The other file gets one on the last pass.
        self.node.side_effect = [self.node.return_value] * 5 + [healthy, healthy]
        first = self.entry(8, original="z.jpg")
        self.pages = [[]] * 7 + [[first], [first, self.entry()]]

        results = await self.client.upload(self.folder)
        self.assertTrue(await self.client.verify(results))
        self.assertEqual(self.node.await_count, 7)
        self.assertEqual(self.posts, ["direct", "direct"])
        self.assertEqual(self.replays, ["z.jpg", self.path.name])
        self.assertEqual([r.file.name for r in results], [self.path.name, "z.jpg"])
        self.assertEqual(len(self.saved), 2)
        self.assertEqual(self.client.summary.pending, 0)

    async def test_final_selection_skips_files_confirmed_by_another_group(self):
        healthy = await self.alternative()
        (self.folder / "z.jpg").write_bytes(b"xyz")
        self.node.side_effect = [self.node.return_value] * 5 + [healthy]
        self.pages = [[]] * 5 + [[self.entry()], [self.entry(), self.entry(8, original="z.jpg")]]

        results = await self.client.upload(self.folder)
        self.assertTrue(await self.client.verify(results))
        self.assertEqual(self.node.await_count, 6)
        self.assertEqual(self.replays, ["z.jpg"])
        self.assertEqual(results[0].result.files[0].recovered_id, 7)
        self.assertEqual(len(self.saved), 2)

    async def test_final_selection_checks_for_late_commit_before_resending(self):
        healthy = await self.alternative()
        self.status = 502
        self.node.side_effect = [self.node.return_value] * 4 + [healthy]
        self.pages = [[]] * 6 + [[self.entry()], [self.entry()]]

        results = await self.client.upload(self.folder)
        self.assertTrue(await self.client.verify(results))
        self.assertEqual(self.node.await_count, 5)
        self.assertEqual(self.posts, ["direct"])
        self.assertEqual(self.replays, [])
        self.assertEqual(results[0].result.files[0].recovered_id, 7)
        self.assertEqual(self.saved, results)

    async def test_final_selection_stops_on_incomplete_destination(self):
        healthy = await self.alternative()
        self.node.side_effect = [self.node.return_value] * 4 + [healthy]
        known = self.entry(11, original="earlier.jpg")
        self.pages = [[known]] * 5 + [[], []]

        with self.assertRaisesRegex(UploadSyncError, "No automatic resend"):
            await self.client.upload(self.folder)
        self.assertEqual(self.node.await_count, 5)
        self.assertFalse(self.pages)
        self.assertEqual(self.posts, ["direct"])
        self.assertFalse(self.replays)
        self.assertFalse(self.saved)

    async def test_final_selection_never_reuses_the_uncertain_server(self):
        await self.alternative()
        self.node.side_effect = None
        self.config.retries = 5
        self.status = 502
        self.pages = [[]] * 6

        with self.assertRaisesRegex(UploadSyncError, "No automatic resend"):
            await self.client.upload(self.folder)
        self.assertEqual(self.node.await_count, 7)
        self.assertEqual(self.posts, ["direct"])
        self.assertFalse(self.saved)
        self.assertEqual(self.client.summary.pending, 1)

    async def test_lookup_error_does_not_trigger_final_selection(self):
        healthy = await self.alternative()
        self.node.side_effect = [self.node.return_value, RuntimeError("lookup failed"), healthy]
        self.pages = [[]] * 5

        with self.assertRaisesRegex(UploadSyncError, "No automatic resend"):
            await self.client.upload(self.folder)
        self.assertEqual(self.node.await_count, 2)
        self.assertEqual(self.posts, ["direct"])
        self.assertFalse(self.replays)

    async def test_late_commit_in_last_check_prevents_second_post(self):
        await self.alternative()
        self.status = 502
        self.pages = [[]] * 6 + [[self.entry()], [self.entry()]]
        results = await self.client.upload(self.folder)
        self.assertTrue(await self.client.verify(results))
        self.assertEqual(self.posts, ["direct"])
        self.assertEqual(self.replays, [])
        self.assertEqual(results[0].result.files[0].recovered_id, 7)
        self.assertEqual(self.saved, results)

    async def test_second_round_restarts_chunks_with_new_id(self):
        await self.alternative()
        self.status = 503
        self.path.write_bytes(b"abcdef")
        self.pages = [[]] * 7 + [[self.entry(size=6)]]
        results = await self.client.upload(self.folder)
        self.assertEqual(self.posts, [0, 1, "finish"])
        self.assertEqual(self.replays, [0, 1, "finish"])
        self.assertEqual(len(set(self.retry_ids)), 1)
        self.assertNotEqual(self.first_id, self.retry_ids[0])
        self.assertTrue(await self.client.verify(results))

    async def test_second_lost_reply_is_checked_without_third_round(self):
        await self.alternative(status=504)
        self.config.retries = 5
        self.status = "disconnect"
        self.pages = [[]] * 6 + [[], [self.entry()], [self.entry()]]
        results = await self.client.upload(self.folder)
        self.assertTrue(await self.client.verify(results))
        self.assertEqual(self.posts, ["direct"])
        self.assertEqual(self.replays, [self.path.name])
        self.assertEqual(self.saved, results)
        self.assertEqual(len(results), 1)
        self.assertEqual(results[0].result.files[0].recovered_id, 7)

    async def test_unconfirmed_on_two_nodes_stays_pending_even_with_five_attempts(self):
        await self.alternative(status=502)
        self.config.retries = 5
        self.status = 502
        self.pages = [[]] * 12
        with self.assertRaisesRegex(UploadSyncError, "No automatic resend"):
            await self.client.upload(self.folder)
        self.assertEqual(self.node.await_count, 2)
        self.assertEqual(self.posts, ["direct"])
        self.assertEqual(self.replays, [self.path.name])
        self.assertEqual(self.saved, [])
        self.assertFalse(self.pages)

    async def test_failed_final_read_blocks_replay(self):
        await self.alternative()
        self.pages = [[]] * 5 + [503]
        with self.assertRaises(UploadSyncError):
            await self.client.upload(self.folder)
        self.assertEqual(self.posts, ["direct"])
        self.assertFalse(self.replays)
        self.assertFalse(self.saved)
        self.assertFalse(self.pages)

    async def test_second_round_skips_unidentified_and_confirmed_files(self):
        await self.alternative(count=3)
        (self.folder / "b.jpg").write_bytes(b"bb")
        (self.folder / "c.jpg").write_bytes(b"cccc")
        self.status = 502
        row = self.entry(9, original="b.jpg", size=2)
        self.pages = (
            [[], [self.entry(8, original=None, size=4)]]
            + [[]] * 4
            + [
                [row],
                [row, self.entry()],
            ]
        )
        with self.assertRaisesRegex(UploadSyncError, "c.jpg"):
            await self.client.upload(self.folder)
        self.assertEqual(self.posts, ["direct"] * 3)
        self.assertEqual(self.replays, [self.path.name])
        self.assertCountEqual([r.file.name for r in self.saved], ["b.jpg", self.path.name])
        self.assertFalse(self.pages)

    async def test_preflight_confirms_later_group_without_another_lookup(self):
        await self.alternative(count=2)
        self.config.concurrent_uploads = 1
        self.client = BunkrUploader(self.config, upload_callback=self.saved.append)
        self.addAsyncCleanup(self.client._api.aclose)
        (self.folder / "z.jpg").write_bytes(b"xyz")
        late = self.entry(8, original="z.jpg")
        self.pages = [[]] * 5 + [[late], [late, self.entry()]]
        results = await self.client.upload(self.folder)
        self.assertEqual(self.node.await_count, 3)
        self.assertEqual(self.replays, [self.path.name])
        self.assertEqual([r.file.name for r in results], [self.path.name, "z.jpg"])
        self.assertEqual(len(self.saved), 2)
        self.assertTrue(await self.client.verify(results))

    async def test_incomplete_destination_snapshot_blocks_retry(self):
        await self.alternative()
        known = self.entry(11, original="earlier.jpg")
        self.pages = [[known]] * 5 + [[], []]
        with self.assertRaises(UploadSyncError):
            await self.client.upload(self.folder)
        self.assertEqual(self.posts, ["direct"])
        self.assertFalse(self.replays)
        self.assertFalse(self.saved)
        self.assertFalse(self.pages)

    async def test_final_refresh_finds_late_commit_in_restored_snapshot(self):
        await self.alternative()
        known = self.entry(11, original="earlier.jpg")
        self.pages = [[known]] * 5 + [[], [known, self.entry()]]
        results = await self.client.upload(self.folder)
        self.assertEqual(results[0].result.files[0].recovered_id, 7)
        self.assertEqual(self.posts, ["direct"])
        self.assertFalse(self.replays)
        self.assertFalse(self.pages)

    async def test_pending_aliases_cannot_be_safely_retried(self):
        await self.alternative(count=2)
        (self.folder / "sample%20file.jpg").write_bytes(b"xyz")
        self.pages = [[]] * 5
        with self.assertRaises(UploadSyncError):
            await self.client.upload(self.folder)
        self.assertEqual(self.node.await_count, 2)
        self.assertEqual(self.posts, ["direct", "direct"])
        self.assertFalse(self.replays)
        self.assertFalse(self.saved)

    async def test_rejected_retry_does_not_hide_original_late_commit(self):
        await self.alternative(status=400)
        self.pages = [[]] * 6 + [[self.entry()], [self.entry()]]
        results = await self.client.upload(self.folder)
        self.assertTrue(await self.client.verify(results))
        self.assertEqual(self.posts, ["direct"])
        self.assertEqual(self.replays, [self.path.name])
        self.assertEqual(self.saved, results)
        self.assertEqual(len(results), 1)
        self.assertEqual(results[0].result.files[0].recovered_id, 7)

    async def test_one_attempt_never_starts_second_round(self):
        await self.alternative()
        self.config.retries = 1
        self.pages = [[]] * 5
        with self.assertRaises(UploadSyncError):
            await self.client.upload(self.folder)
        self.node.assert_awaited_once()
        self.assertFalse(self.replays)
        self.assertEqual(self.posts, ["direct"])

    async def test_socket_timeout_recovers_once_and_verifies_by_id(self):
        self.client._api._session = ClientSession(
            timeout=ClientTimeout(sock_read=0.5), raise_for_status=True
        )
        self.config.retries = 1
        self.status = None
        row = self.entry()
        self.pages = [[], [row], [row], [self.entry(8)], [self.entry(8)]]
        try:
            results = await self.client.upload(self.folder)
        finally:
            self.release.set()
        self.assertEqual(self.posts, ["direct"])
        self.assertEqual(self.saved, results)
        self.assertEqual(len(results), 1)
        data = json.loads(str(results[0]))["result"]
        self.assertTrue(data["success"])
        self.assertEqual(data["files"][0]["url"], "https://example.test/f/s7")
        self.assertTrue(await self.client.verify(results))
        self.assertEqual(self.reads, [("albumid:42", 0)] * 3)
        self.node.assert_awaited_once()
        with self.assertLogs("bunkr.verification", "WARNING"):
            self.assertFalse(await self.client.verify(results))
        self.assertEqual(self.posts, ["direct"])

    async def test_finish_timeout_on_second_page_does_not_restart_chunks(self):
        self.path.write_bytes(b"abcdef")
        page = [self.entry(i, original="other.jpg") for i in range(50)]
        found = self.entry(80, size=6, finalurl="https://photos.example/f/s80")
        self.pages = [[], page, [found]]
        self.status = 408
        results = await self.client.upload(self.folder)
        self.assertEqual(self.posts, [0, 1, "finish"])
        self.assertEqual(self.reads[-1], ("albumid:42", 1))
        self.assertTrue(results[0].result.success)
        self.assertEqual(str(results[0].result.files[0].url), found["finalurl"])
        self.node.assert_awaited_once()

    async def test_delayed_visibility_without_album_or_link(self):
        self.config.album = None
        row = self.entry(albumid=None, slug=None, basedomain=None, finalurl=False)
        self.pages = [[], [], [row], [row]]
        results = await self.client.upload(self.folder)
        self.assertTrue(results[0].result.files[0].success)
        self.assertIsNone(results[0].result.files[0].url)
        self.assertTrue(await self.client.verify(results))
        self.assertEqual(self.reads, [("albumid:-", 0)] * 4)
        self.assertEqual(self.posts, ["direct"])

    async def test_old_id_and_wrong_size_do_not_confirm_new_file(self):
        old = self.entry(original="different.jpg")
        renamed = self.entry()
        wrong = self.entry(8, size=4)
        self.pages = [[old], [renamed, wrong], [renamed, wrong, self.entry(9)]]
        results = await self.client.upload(self.folder, recurse=True)
        self.assertEqual(results[0].result.files[0].recovered_id, 9)
        self.pages = [[old, self.entry(9)]]
        self.assertTrue(await self.client.verify(results))
        self.assertEqual(self.posts, ["direct"])

    async def test_read_failure_retries_only_the_listing(self):
        self.pages = [[], 503, [self.entry()]]
        with patch("bunkr.uploader.API_BACKOFF", (0,)), self.assertLogs("bunkr", "WARNING"):
            results = await self.client.upload(self.folder)
        self.assertTrue(results[0].result.success)
        self.assertEqual(self.posts, ["direct"])

    async def test_access_denied_never_resends_the_file(self):
        self.pages = [[], 403]
        with self.assertRaises(UploadSyncError):
            await self.client.upload(self.folder)
        self.assertEqual(len(self.reads), 2)
        self.assertEqual(self.posts, ["direct"])
        self.assertEqual(self.saved, [])

    async def test_partial_final_read_never_replays_and_next_run_resyncs(self):
        self.client.config.concurrent_uploads = 1
        self.client = BunkrUploader(self.config, upload_callback=self.saved.append)
        self.addAsyncCleanup(self.client._api.aclose)
        (self.folder / "z.jpg").write_bytes(b"more")
        page = [self.entry(i, original="other.jpg") for i in range(50)]
        self.pages = [[], page, 503, page, 503]
        with (
            patch("bunkr.uploader.API_BACKOFF", (0,)),
            self.assertLogs("bunkr", "WARNING"),
            self.assertRaisesRegex(UploadSyncError, "sync and resume"),
        ):
            await self.client.upload(self.folder)
        self.assertEqual(self.posts, ["direct", "direct"])
        self.assertEqual(self.saved, [])
        self.pages = [[self.entry()], [self.entry(), self.entry(8, original="z.jpg", size=4)]]
        results = await self.client.upload(self.folder)
        self.assertEqual([r.file.name for r in results], ["z.jpg"])
        self.assertTrue(results[0].result.success)
        self.assertEqual(self.posts, ["direct", "direct", "direct"])

    async def test_simultaneous_timeouts_match_distinct_files(self):
        (self.folder / "second.jpg").write_bytes(b"xyz")
        rows = [self.entry(), self.entry(8, original="second.jpg")]
        self.pages = [[], rows, rows]
        results = await self.client.upload(self.folder)
        self.assertEqual([r.result.files[0].recovered_id for r in results], [7, 8])
        self.assertTrue(await self.client.verify(results))
        self.assertEqual(len(self.reads), 3)
        self.assertEqual(self.posts, ["direct", "direct"])

    async def test_ambiguous_parallel_names_never_claim_one_entry_twice(self):
        nested = self.folder / "nested"
        nested.mkdir()
        (nested / self.path.name).write_bytes(b"xyz")
        self.pages = [[], [self.entry()], [self.entry()]]
        with self.assertRaisesRegex(UploadSyncError, "same name and size"):
            await self.client.upload(self.folder, recurse=True)
        self.assertEqual(self.saved, [])
        self.assertEqual(self.posts, ["direct", "direct"])

    async def test_resume_batch_continues_past_two_uncertain_writes(self):
        # 37 local files, one copy, 12 already present. Both workers lose a reply.
        nested = self.folder / "nested"
        nested.mkdir()
        for index in range(36):
            (nested / f"{index:02}.jpg").write_bytes(index.to_bytes(3, "little"))
        self.path.write_bytes((35).to_bytes(3, "little"))
        self.config.concurrent_uploads = 2
        self.config.retries = 5
        self.client = BunkrUploader(self.config, upload_callback=self.saved.append)
        self.addAsyncCleanup(self.client._api.aclose)
        stored = [self.entry(i + 1, original=f"{i:02}.jpg") for i in range(12)]
        reads = []

        async def list_files(request):
            reads.append(len(self.posts))
            return web.json_response({"files": stored})

        async def save(request):
            part = (await request.post())["files[]"]
            part.file.close()
            self.posts.append(part.filename)
            if part.filename == "12.jpg" and self.posts.count("12.jpg") == 1:
                return web.Response(status=502)
            row = self.entry(len(stored) + 1, original=part.filename)
            stored.append(row)
            if part.filename == "13.jpg":
                return web.Response(status=504)
            return web.json_response(
                {
                    "success": True,
                    "files": [
                        {"name": part.filename, "url": f"https://example.test/f/{row['slug']}"}
                    ],
                }
            )

        app = web.Application()
        app.router.add_post("/api/upload", save)
        app.router.add_get("/api/uploads/{page}", list_files)
        server = await self.enterAsyncContext(TestServer(app, host="127.0.0.1"))
        base = server.make_url("/api/")
        self.node.return_value = NodeResponse(url=str(base))
        self.enterContext(patch("bunkr.api._API_ENTRYPOINT", base))
        with (
            patch("bunkr.uploader._GATEWAY_VISIBILITY_DELAYS", (0, 0, 0, 0)),
            self.assertLogs("bunkr", "INFO") as logs,
            self.assertRaisesRegex(UploadSyncError, "12.jpg"),
        ):
            await self.client.upload(self.folder, recurse=True)
        output = "\n".join(logs.output)
        self.assertIn("Skipped: 13 | To upload: 24 | Local duplicates: 1", output)
        self.assertIn("12.jpg (HTTP 502, 127.0.0.1)", output)
        self.assertIn("13.jpg (HTTP 504, 127.0.0.1)", output)
        self.assertIn("Batch completed | Accepted: 23 | Failed: 0 | Pending: 1", output)
        self.assertIn("Present: 23/23", output)
        self.assertEqual(output.count("success: True, url:"), 23)
        self.assertNotIn("Batch interrupted", output)
        self.assertEqual(reads, [0] + [24] * 6)
        self.assertCountEqual(self.posts, [f"{i:02}.jpg" for i in range(12, 36)])
        self.assertCountEqual(
            [r.file.name for r in self.saved], [f"{i:02}.jpg" for i in range(13, 36)]
        )

        results = await self.client.upload(self.folder, recurse=True)
        self.assertEqual([r.file.name for r in results], ["12.jpg"])
        self.assertTrue(await self.client.verify(results))
        self.assertEqual(await self.client.upload(self.folder, recurse=True), [])
        self.assertEqual(len(stored), 36)
        self.assertEqual(len(self.posts), 25)

    async def test_146_local_files_with_three_delayed_commits_and_resume(self):
        # 140 distinct payloads, five numbered copies and the fixture file.
        for i in range(145):
            (self.folder / f"{i:03}.jpg").write_bytes((i % 140).to_bytes(3, "little"))
        self.path.write_bytes(bytes(3))
        stored = []
        hidden_reads = {}

        async def save(request):
            form = await request.post()
            part = form["files[]"]
            part.file.close()
            row = self.entry(len(stored) + 1, original=part.filename)
            stored.append(row)
            if part.filename in {"001.jpg", "050.jpg", "110.jpg"}:
                hidden_reads[row["id"]] = 2
                return web.Response(status=504)
            return web.json_response(
                {
                    "success": True,
                    "files": [
                        {"name": part.filename, "url": f"https://example.test/f/{row['slug']}"}
                    ],
                }
            )

        async def list_page(request):
            page = int(request.match_info["page"])
            if page == 0:
                for key in hidden_reads:
                    hidden_reads[key] -= 1
            visible = [row for row in stored if hidden_reads.get(row["id"], -1) < 0]
            return web.json_response({"files": visible[page * 50 : (page + 1) * 50]})

        app = web.Application()
        app.router.add_post("/api/upload", save)
        app.router.add_get("/api/uploads/{page}", list_page)
        server = await self.enterAsyncContext(TestServer(app, host="127.0.0.1"))
        base = server.make_url("/api/")
        self.node.return_value = NodeResponse(url=str(base))
        with (
            patch("bunkr.api._API_ENTRYPOINT", base),
            patch("bunkr.uploader._VISIBILITY_DELAYS", (0, 0, 0)),
        ):
            results = await self.client.upload(self.folder)
            self.assertTrue(await self.client.verify(results))
            self.assertEqual(await self.client.upload(self.folder), [])
        self.assertEqual(len(stored), 140)
        self.assertEqual(len({row["original"] for row in stored}), 140)
        self.assertEqual(len(self.saved), 140)
        self.assertEqual(
            {
                r.result.files[0].recovered_id
                for r in results
                if r.result.files[0].recovered_id is not None
            },
            set(hidden_reads),
        )
        self.assertEqual(len(hidden_reads), 3)
        self.assertEqual(len({json.loads(str(r))["file"]["name"] for r in self.saved}), 140)

    async def test_three_negative_reads_then_visible_no_second_post(self):
        row = self.entry()
        self.pages = [[], [], [], [], [row], [row]]
        with patch("bunkr.uploader._VISIBILITY_DELAYS", (0, 0, 0)):
            results = await self.client.upload(self.folder)
        self.assertEqual(self.posts, ["direct"])
        self.assertEqual(len(self.saved), 1)
        self.assertTrue(await self.client.verify(results))
        self.assertFalse(self.pages)

    async def test_lost_or_incomplete_response_after_commit(self):
        for data, posts in ((b"abc", ["direct"]), (b"abcdef", [0, 1, "finish"])):
            for status in ("disconnect", "empty", "malformed", 502, 503, 504):
                with self.subTest(status=status, data=data):
                    self.path.write_bytes(data)
                    self.status = status
                    self.saved.clear()
                    self.posts.clear()
                    row = self.entry(size=len(data))
                    self.pages = [[], [row], [row]]
                    results = await self.client.upload(self.folder)
                    self.assertEqual(self.posts, posts)
                    self.assertEqual(self.saved, results)
                    self.assertEqual(len(results), 1)
                    self.assertEqual(results[0].result.files[0].recovered_id, row["id"])
                    self.assertTrue(await self.client.verify(results))

    async def test_gateway_commit_visible_on_fifth_read_or_still_uncertain(self):
        for status in (502, 503):
            for data in (b"abc", b"abcdef"):
                for visible in (True, False):
                    with self.subTest(status=status, size=len(data), visible=visible):
                        # Independent writes must not inherit another subtest's cooldown.
                        self.client = BunkrUploader(self.config, upload_callback=self.saved.append)
                        self.addAsyncCleanup(self.client._api.aclose)
                        self.path.write_bytes(data)
                        self.status = status
                        self.posts.clear()
                        self.saved.clear()
                        row = self.entry(size=len(data))
                        self.pages = [[]] * 5 + ([[row], [row]] if visible else [[]])
                        with patch("bunkr.uploader._GATEWAY_VISIBILITY_DELAYS", (0, 0, 0, 0)):
                            if visible:
                                results = await self.client.upload(self.folder)
                                self.assertTrue(await self.client.verify(results))
                                self.assertEqual(self.saved, results)
                            else:
                                with self.assertRaisesRegex(UploadSyncError, "No automatic resend"):
                                    await self.client.upload(self.folder)
                                self.assertFalse(self.saved)
                        expected = ["direct"] if len(data) == 3 else [0, 1, "finish"]
                        self.assertEqual(self.posts, expected)
                        self.assertFalse(self.pages)

    async def test_no_resend_with_unidentified_entry_even_after_gateway_error(self):
        self.status = 502
        self.pages = [[], [self.entry(original=None)], [], [], [], []]
        with (
            patch("bunkr.uploader._GATEWAY_VISIBILITY_DELAYS", (0, 0, 0, 0)),
            self.assertRaisesRegex(UploadSyncError, "No automatic resend"),
        ):
            await self.client.upload(self.folder)
        self.assertEqual(self.posts, ["direct"])
        self.assertFalse(self.saved)

    async def test_resume_waits_for_unnamed_candidate_but_ignores_other_sizes(self):
        self.pages = [[self.entry(original=None)]]
        with self.assertRaisesRegex(UploadSyncError, "unnamed destination"):
            await self.client.upload(self.folder)
        self.assertFalse(self.posts)
        self.node.assert_not_awaited()
        other = self.entry(original=None, size=10)
        self.pages = [[other], [other, self.entry(8)]]
        results = await self.client.upload(self.folder)
        self.assertEqual(results[0].result.files[0].recovered_id, 8)
        self.assertEqual(self.posts, ["direct"])

    async def test_finish_disconnect_without_match_does_not_replay(self):
        self.config.retries = 1
        self.status = "disconnect"
        self.path.write_bytes(b"abcdef")
        self.pages = [[]] * 5
        with (
            patch("bunkr.uploader._VISIBILITY_DELAYS", (0, 0, 0)),
            self.assertRaisesRegex(UploadSyncError, "No automatic resend"),
        ):
            await self.client.upload(self.folder)
        self.assertEqual(self.posts, [0, 1, "finish"])
        self.assertFalse(self.saved)

    async def test_literal_and_decoded_names_do_not_claim_same_id(self):
        (self.folder / "sample%20file.jpg").write_bytes(b"xyz")
        self.pages = [[], [self.entry()], [self.entry()]]
        with self.assertRaisesRegex(UploadSyncError, "encoded aliases"):
            await self.client.upload(self.folder)
        self.assertFalse(self.saved)
        self.assertEqual(self.posts, ["direct", "direct"])

    async def test_literal_success_cannot_confirm_another_files_timeout(self):
        (self.folder / "sample%20file.jpg").write_bytes(b"xyz")
        self.pages = [[], [self.entry()], [self.entry()]]
        sent = asyncio.Event()

        async def mixed(request):
            part = (await request.post())["files[]"]
            part.file.close()
            if part.filename == "sample%20file.jpg":
                sent.set()
                return web.json_response(
                    {
                        "success": True,
                        "files": [{"name": part.filename, "url": "https://example.test/f/s7"}],
                    }
                )
            await asyncio.wait_for(sent.wait(), timeout=2)
            return web.Response(status=504)

        app = web.Application()
        app.router.add_post("/api/upload", mixed)
        server = await self.enterAsyncContext(TestServer(app, host="127.0.0.1"))
        self.node.return_value = NodeResponse(url=str(server.make_url("/api/")))
        with (
            self.assertLogs("bunkr", "INFO") as logs,
            self.assertRaisesRegex(UploadSyncError, "encoded aliases"),
        ):
            await self.client.upload(self.folder)
        self.assertIn(
            "Batch completed | Accepted: 1 | Failed: 0 | Pending: 1", " ".join(logs.output)
        )
        self.assertIn("Present: 1/1", " ".join(logs.output))
        self.assertEqual([r.file.name for r in self.saved], ["sample%20file.jpg"])

    async def test_multiple_new_matches_are_ambiguous(self):
        self.pages = [[], [self.entry(), self.entry(8)]]
        with self.assertRaisesRegex(UploadSyncError, "Multiple new matches"):
            await self.client.upload(self.folder)
        self.assertFalse(self.saved)
        self.assertEqual(self.posts, ["direct"])

    async def test_extra_id_detected_at_final_verification(self):
        self.pages = [[], [self.entry()], [self.entry(), self.entry(8)]]
        results = await self.client.upload(self.folder)
        with self.assertLogs("bunkr.verification", "WARNING") as logs:
            self.assertFalse(await self.client.verify(results))
        self.assertIn("Possible duplicates: 1", logs.output[-1])
        self.assertEqual(self.posts, ["direct"])

    async def test_total_recovery_budget_includes_backoff(self):
        self.pages = [[], []]
        with (
            patch("bunkr.uploader._RECOVERY_TIMEOUT", 0.1),
            self.assertRaisesRegex(UploadSyncError, "Verification timed out"),
        ):
            await self.client.upload(self.folder)
        self.assertEqual(self.posts, ["direct"])
        self.assertFalse(self.saved)

    async def test_continuous_slow_listing_is_bounded(self):
        started = asyncio.Event()
        done = asyncio.Event()

        async def slow(request):
            response = web.StreamResponse(headers={"Content-Type": "application/json"})
            await response.prepare(request)
            started.set()
            try:
                for _ in range(100):
                    await response.write(b" ")
                    await asyncio.sleep(0.01)
            except ConnectionError:
                pass
            finally:
                done.set()
            return response

        app = web.Application()
        app.router.add_get("/api/uploads/0", slow)
        server = await self.enterAsyncContext(TestServer(app, host="127.0.0.1"))
        with (
            patch("bunkr.api._API_ENTRYPOINT", server.make_url("/api/")),
            patch("bunkr.api._LIST_PAGE_TIMEOUT", 0.2),
            self.assertRaises(TimeoutError),
        ):
            await self.client._api.list_uploads(None)
        self.assertTrue(started.is_set())
        await asyncio.wait_for(done.wait(), timeout=2)
