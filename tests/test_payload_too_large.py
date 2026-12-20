import asyncio
import tempfile
import unittest
from io import StringIO
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from aiohttp import SocketTimeoutError, web
from aiohttp.test_utils import TestServer
from rich.console import Console

from bunkr import progress
from bunkr.api import BunkrAPI
from bunkr.api.responses import NodeResponse
from bunkr.api.upload import FileUpload
from bunkr.config import Config
from bunkr.uploader import BunkrUploader, _smaller_chunk_size


class PayloadTooLargeTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.enterContext(progress.new_progress())
        self.client = BunkrUploader(Config(token="test", delay=0, chunk_size=8, chunk_retries=5))
        self.addAsyncCleanup(self.client._api.aclose)
        info = SimpleNamespace(chunkSize=SimpleNamespace(max=8))
        self.enterContext(patch.object(BunkrAPI, "check", return_value=info))
        self.requests = []
        self.statuses = {}
        self.first = await self.server()
        self.second = await self.server()
        self.node = self.enterContext(
            patch.object(BunkrAPI, "node", return_value=NodeResponse(url=str(self.second)))
        )

    async def server(self):
        app = web.Application()
        app.router.add_post("/api/upload", self.receive)
        app.router.add_post("/api/upload/finishchunks", self.receive)
        server = await self.enterAsyncContext(TestServer(app, host="127.0.0.1"))
        return server.make_url("/api/")

    async def receive(self, request):
        server = request.url.with_path("/api/")
        if request.path.endswith("/finishchunks"):
            payload = (await request.json())["files"][0]
            row = {
                "server": server,
                "name": payload["original"],
                "uuid": payload["uuid"],
                "kind": "finish",
                "album": payload["albumid"],
            }
        else:
            form = await request.post()
            part = form["files[]"]
            row = {
                "server": server,
                "name": part.filename,
                "data": part.file.read(),
                "kind": "direct",
            }
            if "dzuuid" in form:
                row.update(
                    kind="chunk",
                    uuid=form["dzuuid"],
                    size=int(form["dzchunksize"]),
                    index=int(form["dzchunkindex"]),
                    offset=int(form["dzchunkbyteoffset"]),
                    total=int(form["dztotalchunkcount"]),
                    length=int(form["dztotalfilesize"]),
                )
        self.requests.append(row)
        status = self.statuses.get(len(self.requests), 200)
        if status != 200:
            return web.Response(status=status)
        if row["kind"] == "chunk":
            return web.json_response({"success": True})
        return web.json_response(
            {"success": True, "files": [{"name": row["name"], "url": "https://example.test/f/ok"}]}
        )

    async def send(self, data, name="sample.jpg"):
        path = self.folder / name
        path.write_bytes(data)
        file = FileUpload.create(path)
        file.album_id = "42"
        return await self.client._upload(file, self.first)

    def check_restart(self, rows, data, size, server):
        *chunks, finish = rows
        self.assertEqual(finish["kind"], "finish")
        self.assertEqual(finish["album"], "42")
        self.assertTrue(all(row["server"] == server for row in rows))
        self.assertEqual({row["uuid"] for row in rows}, {finish["uuid"]})
        self.assertEqual(b"".join(row["data"] for row in chunks), data)
        self.assertEqual(len(chunks), (len(data) + size - 1) // size)
        for index, row in enumerate(chunks):
            self.assertEqual(row["index"], index)
            self.assertEqual(row["size"], size)
            self.assertEqual(row["length"], len(data))
            self.assertEqual(row["total"], len(chunks))
            self.assertEqual(row["offset"], index * size)
            self.assertEqual(row["data"], data[index * size : (index + 1) * size])

    def test_reduction_respects_configured_size_and_five_mib_cap(self):
        mib = 1024 * 1024
        self.assertEqual(_smaller_chunk_size(30 * mib, None, 50 * mib), 5 * mib)
        self.assertEqual(_smaller_chunk_size(30 * mib, None, 2 * mib), 2 * mib)

    async def test_direct_rejection_becomes_chunked(self):
        self.statuses = {1: 413}
        with self.assertLogs("bunkr.uploader", "ERROR"):
            result = await self.send(b"abcdefg")
        self.assertTrue(result.success)
        self.assertEqual(self.requests[0]["kind"], "direct")
        self.check_restart(self.requests[1:], b"abcdefg", 3, self.first)
        self.node.assert_not_awaited()

    async def test_lost_ack_never_appends_the_same_chunk_twice_with_or_without_panel(self):
        data = bytes(range(13))
        request = BunkrAPI._request_json

        async def lose_first_ack(api, *args, **kwargs):
            reply = await request(api, *args, **kwargs)
            if len(self.requests) == 1:
                # The local server already stored the bytes. Only the reply was lost.
                raise SocketTimeoutError()
            return reply

        for interactive in (False, True):
            console = Console(
                file=StringIO(), force_terminal=interactive, _environ={"TERM": "xterm"}
            )
            self.requests.clear()
            with (
                self.subTest(panel=interactive),
                patch.object(progress, "CONSOLE", console),
                progress.new_progress(1, "Demo"),
                patch.object(BunkrAPI, "_request_json", lose_first_ack),
                self.assertLogs("bunkr.uploader", "ERROR"),
            ):
                self.assertEqual(progress._progress.get().disable, not interactive)
                self.assertTrue((await self.send(data)).success)
                *chunks, finish = self.requests
                assembled = b"".join(c["data"] for c in chunks if c["uuid"] == finish["uuid"])
                self.assertEqual(assembled, data)
                self.assertNotEqual(chunks[0]["uuid"], finish["uuid"])
                self.check_restart(self.requests[1:], data, 8, self.second)

    async def test_lost_second_chunk_ack_restarts_even_on_same_server(self):
        data = bytes(range(19))
        self.statuses = {2: 503}
        with self.assertLogs("bunkr.uploader", "ERROR"):
            result = await self.send(data)
        self.assertTrue(result.success)
        self.assertNotEqual(self.requests[1]["uuid"], self.requests[2]["uuid"])
        self.check_restart(self.requests[2:], data, 8, self.first)
        self.node.assert_not_awaited()

    async def test_second_chunk_rejection_restarts_with_fresh_uuid(self):
        data = bytes(range(19))
        self.statuses = {2: 413}
        with self.assertLogs("bunkr.uploader", "ERROR"):
            result = await self.send(data)
        self.assertTrue(result.success)
        self.assertEqual(self.requests[1]["index"], 1)
        self.assertNotEqual(self.requests[1]["uuid"], self.requests[2]["uuid"])
        self.check_restart(self.requests[2:], data, 4, self.first)
        self.node.assert_not_awaited()

    async def test_repeated_rejection_reduces_again_and_changes_server(self):
        data = bytes(range(19))
        self.statuses = {1: 413, 2: 413}
        with self.assertLogs("bunkr.uploader", "DEBUG") as logs:
            result = await self.send(data)
        self.assertTrue(result.success)
        self.assertEqual([row["size"] for row in self.requests[:3]], [8, 4, 2])
        self.assertEqual(len({row["uuid"] for row in self.requests}), 3)
        self.assertIn("HTTP 413: switching", "\n".join(logs.output))
        self.check_restart(self.requests[2:], data, 2, self.second)
        self.node.assert_awaited_once()

    async def test_finish_rejection_switches_without_resizing(self):
        self.statuses = {3: 413}
        with self.assertLogs("bunkr.uploader", "ERROR"):
            result = await self.send(b"0123456789")
        self.assertTrue(result.success)
        self.assertEqual(self.requests[2]["kind"], "finish")
        self.assertNotEqual(self.requests[2]["uuid"], self.requests[3]["uuid"])
        self.check_restart(self.requests[3:], b"0123456789", 8, self.second)

    async def test_short_last_chunk_does_not_shrink_the_entire_file(self):
        self.statuses = {2: 413}
        with self.assertLogs("bunkr.uploader", "ERROR"):
            result = await self.send(b"0123456789")
        self.assertTrue(result.success)
        self.check_restart(self.requests[2:], b"0123456789", 8, self.second)

    async def test_single_byte_uses_alternative_server(self):
        self.statuses = {1: 413}
        with self.assertLogs("bunkr.uploader", "ERROR"):
            result = await self.send(b"x")
        self.assertTrue(result.success)
        self.assertEqual([r["server"] for r in self.requests], [self.first, self.second])
        self.assertEqual([r["kind"] for r in self.requests], ["direct", "direct"])

    async def test_last_attempt_does_not_restart_or_retry_finish(self):
        self.client.config.retries = 1
        self.statuses = {3: 413}
        with self.assertLogs("bunkr.uploader", "ERROR"):
            result = await self.send(b"0123456789")
        self.assertFalse(result.success)
        self.assertEqual([r["kind"] for r in self.requests], ["chunk", "chunk", "finish"])
        self.node.assert_not_awaited()

    async def test_502_after_413_keeps_reduced_size_on_alternative_server(self):
        self.statuses = {1: 413, 3: 502}
        data = bytes(range(19))
        with self.assertLogs("bunkr.uploader", "DEBUG") as logs:
            result = await self.send(data)
        self.assertTrue(result.success)
        self.assertIn("HTTP 502: switching", "\n".join(logs.output))
        self.assertEqual([r["size"] for r in self.requests[:3]], [8, 4, 4])
        self.check_restart(self.requests[3:], data, 4, self.second)
        self.node.assert_awaited_once()

    async def test_no_available_node_during_chunk_restart_defers_with_reduced_size(self):
        data = bytes(range(19))
        path = self.folder / "sample.jpg"
        path.write_bytes(data)
        file = FileUpload.create(path)
        for _ in range(3):
            self.client._record_failure(self.second, "Timeout")
        self.statuses = {1: 413, 3: 502}
        third = await self.server()
        self.node.side_effect = [
            NodeResponse(url=str(s))
            for s in (self.first, self.second, self.second, self.second, third)
        ]
        with (
            patch.object(BunkrUploader, "_prepare_uploads", return_value=(file,)),
            patch.object(BunkrUploader, "_get_album_id", return_value=42),
            patch.object(BunkrAPI, "list_uploads", return_value=[]),
            self.assertLogs("bunkr", "INFO") as logs,
        ):
            results = await self.client.upload(path, album="Photos")
        self.assertTrue(results[0].result.success)
        self.assertIn("Deferring sample.jpg", "\n".join(logs.output))
        self.assertEqual([r["server"] for r in self.requests[:3]], [self.first] * 3)
        self.assertNotEqual(self.requests[2]["uuid"], self.requests[3]["uuid"])
        self.check_restart(self.requests[3:], data, 4, third)

    async def test_exhaustion_never_retries_an_identical_chunk_or_starts_cooldown(self):
        self.statuses = {1: 413, 2: 413, 3: 413}
        with self.assertLogs("bunkr.uploader", "ERROR"):
            result = await self.send(bytes(range(19)))
        self.assertFalse(result.success)
        self.assertEqual([row["size"] for row in self.requests], [8, 4, 2])
        self.node.assert_awaited_once()
        self.assertFalse(self.client._cooldowns)
        self.assertFalse(self.client._failures)

    async def test_parallel_uploads_keep_independent_chunk_sizes(self):
        self.statuses = {1: 413}
        data = bytes(range(19))
        with self.assertLogs("bunkr.uploader", "ERROR"):
            results = await asyncio.gather(self.send(data, "one.jpg"), self.send(data, "two.jpg"))
        self.assertTrue(all(result.success for result in results))
        rejected = self.requests[0]["name"]
        restarted = [r for r in self.requests[1:] if r["name"] == rejected]
        other = [r for r in self.requests if r["name"] != rejected]
        self.check_restart(restarted, data, 4, self.first)
        self.check_restart(other, data, 8, self.first)
        self.assertEqual(self.client._api.chunk_size, 8)
