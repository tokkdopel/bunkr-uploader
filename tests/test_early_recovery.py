import asyncio
import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from bunkr.api import BunkrAPI
from bunkr.api.errors import FileUploadError, UploadSyncError
from bunkr.api.responses import FileResponse, ListedUpload, NodeResponse, UploadResponse
from bunkr.config import Config
from bunkr.uploader import BunkrUploader


class EarlyRecoveryTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        (self.folder / "a.jpg").write_bytes(b"abc")
        (self.folder / "b.jpg").write_bytes(b"xyz")
        self.saved = []
        self.confirmed = asyncio.Event()
        self.release = asyncio.Event()
        self.stopped = asyncio.Event()
        self.calls = []
        self.rows = []
        self.slow_timeout = False
        self.first = NodeResponse(url="https://first.example/api/")
        self.second = NodeResponse(url="https://second.example/api/")
        self.client = BunkrUploader(Config(token="test", delay=0, retries=3), self.save)
        self.addAsyncCleanup(self.client._api.aclose)
        info = SimpleNamespace(
            chunkSize=SimpleNamespace(max=4),
            maxSize=1024,
            stripTags=SimpleNamespace(blacklistExtensions=set()),
        )
        self.enterContext(patch.object(BunkrAPI, "check", return_value=info))
        self.node = self.enterContext(
            patch.object(BunkrAPI, "node", side_effect=[self.first, self.first, self.second])
        )
        self.listing = self.enterContext(
            patch.object(BunkrAPI, "list_uploads", side_effect=lambda _: self.rows.copy())
        )
        self.enterContext(patch.object(BunkrUploader, "_direct_upload", side_effect=self.send))
        self.enterContext(patch("bunkr.uploader._VISIBILITY_DELAYS", (0, 0, 0)))
        self.enterContext(patch("bunkr.uploader._RECHECK_DELAY", 0))
        self.enterContext(patch("bunkr.uploader._RECOVERY_BATCH_WINDOW", 0))

    def save(self, result):
        self.saved.append(json.loads(str(result)))
        if result.file.name == "a.jpg":
            self.confirmed.set()

    def row(self, name):
        return ListedUpload(id=ord(name[0]), albumid=None, size=3, original=name, slug=name[0])

    async def send(self, file, server):
        self.calls.append((file.name, server.host))
        if file.name == "b.jpg":
            try:
                await self.release.wait()
            finally:
                self.stopped.set()
            if self.slow_timeout:
                self.rows.append(self.row(file.name))
                raise FileUploadError(file) from TimeoutError()
        elif server == self.first.url:
            raise FileUploadError(file) from TimeoutError()
        self.rows.append(self.row(file.name))
        response = FileResponse(name=file.name, url=f"https://example.test/f/{file.name[0]}")
        return UploadResponse(files=[response])

    def start_batch(self):
        task = asyncio.create_task(self.client.upload(self.folder))

        async def cleanup():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

        self.addAsyncCleanup(cleanup)
        return task

    async def test_last_check_confirms_without_resending_while_sibling_is_busy(self):
        def listing(_):
            if self.listing.await_count == 6:
                self.rows.append(self.row("a.jpg"))
            return self.rows.copy()

        self.listing.side_effect = listing
        batch = self.start_batch()
        await asyncio.wait_for(self.confirmed.wait(), 3)
        self.assertFalse(self.stopped.is_set())
        self.assertEqual(len(self.calls), 2)
        self.assertEqual(len(self.saved), 1)
        self.assertEqual(self.saved[0]["file"]["name"], "a.jpg")
        self.release.set()
        results = await batch
        self.assertEqual(results[0].result.files[0].recovered_id, ord("a"))
        self.assertTrue(await self.client.verify(results))
        self.assertEqual(self.listing.await_count, 7)
        self.assertEqual([record["file"]["name"] for record in self.saved], ["a.jpg", "b.jpg"])
        self.assertEqual(self.client.summary.pending, 0)

    async def test_retry_uses_idle_slot_and_late_timeout_gets_its_own_check(self):
        self.slow_timeout = True
        batch = self.start_batch()
        await asyncio.wait_for(self.confirmed.wait(), 3)
        self.assertFalse(self.stopped.is_set())
        self.assertEqual(self.calls[-1], ("a.jpg", "second.example"))
        self.release.set()
        results = await batch
        self.assertEqual([r.file.name for r in results], ["a.jpg", "b.jpg"])
        self.assertTrue(await self.client.verify(results))
        self.assertEqual(self.node.await_count, 3)
        self.assertEqual(self.listing.await_count, 8)
        self.assertEqual(len(self.calls), 3)
        self.assertEqual(len(self.saved), 2)
        self.assertEqual(self.client.summary.uploaded, 2)

    async def test_deferred_files_share_one_idle_slot_and_keep_first_attempt(self):
        (self.folder / "c.jpg").write_bytes(b"123")
        self.client.config.retries = 1
        for _ in range(3):
            self.client._record_failure(self.first.url, "HTTP 502")
        # Defer a and c around the long upload of b. Each deferred file
        # needs its own fresh check while b occupies one of the two slots.
        self.node.side_effect = (
            [self.first] * 3
            + [self.second]
            + [self.first] * 3
            + [
                self.second,
                self.second,
            ]
        )
        checked = []

        def listing(_):
            checked.append([row.original for row in self.rows])
            if len(checked) == 3:
                self.release.set()
            return self.rows.copy()

        self.listing.side_effect = listing
        results = await asyncio.wait_for(self.client.upload(self.folder), 3)
        self.assertEqual(checked, [[], [], ["a.jpg"]])
        self.assertEqual([result.file.name for result in results], ["a.jpg", "b.jpg", "c.jpg"])
        self.assertEqual(
            self.calls, [(name, "second.example") for name in ("b.jpg", "a.jpg", "c.jpg")]
        )
        self.assertEqual(self.client.summary.pending, 0)
        self.assertTrue(await self.client.verify(results))

    async def test_cancel_during_listing_stops_both_operations(self):
        checking = asyncio.Event()
        cancelled = asyncio.Event()

        async def listing(_):
            if not self.calls:
                return []
            checking.set()
            try:
                await self.release.wait()
            finally:
                cancelled.set()

        self.listing.side_effect = listing
        batch = self.start_batch()
        await asyncio.wait_for(checking.wait(), 3)
        batch.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await batch
        self.assertTrue(cancelled.is_set())
        self.assertTrue(self.stopped.is_set())
        self.assertEqual(len(self.calls), 2)
        self.assertFalse(self.saved)

    async def test_single_attempt_cannot_be_reopened_after_queue_drains(self):
        self.client.config.retries = 1

        def listing(_):
            if self.listing.await_count == 5:
                self.release.set()
            return self.rows.copy()

        self.listing.side_effect = listing
        with self.assertRaisesRegex(UploadSyncError, "Could not confirm a.jpg"):
            await asyncio.wait_for(self.client.upload(self.folder), 3)
        self.assertEqual(self.node.await_count, 2)
        self.assertEqual(len(self.calls), 2)
        self.assertEqual(self.listing.await_count, 6)
        self.assertEqual(self.client.summary.pending, 1)
        self.assertEqual(len(self.saved), 1)

    async def test_transiently_incomplete_preflight_resumes_after_fresh_read(self):
        known = self.row("known.jpg")

        def listing(_):
            if self.listing.await_count == 6:
                self.release.set()
                return []
            if self.listing.await_count == 7:
                self.assertEqual(len(self.calls), 2)
            return [known, *self.rows]

        self.listing.side_effect = listing
        results = await asyncio.wait_for(self.client.upload(self.folder), 3)
        self.assertEqual(self.listing.await_count, 7)
        self.assertEqual(self.node.await_count, 3)
        self.assertEqual(self.calls[-1], ("a.jpg", "second.example"))
        self.assertEqual(len(self.calls), 3)
        self.assertEqual(self.client.summary.pending, 0)
        self.assertTrue(await self.client.verify(results))

    async def test_refresh_preflight_if_sibling_finishes_during_read(self):
        async def listing(_):
            snapshot = self.rows.copy()
            if self.listing.await_count == 6:
                self.release.set()
                await self.stopped.wait()
            return snapshot

        self.listing.side_effect = listing
        with patch("bunkr.uploader._RECOVERY_BATCH_WINDOW", 0.1):
            results = await asyncio.wait_for(self.client.upload(self.folder), 3)
        self.assertEqual(self.listing.await_count, 7)
        self.assertEqual(self.calls[-1], ("a.jpg", "second.example"))
        self.assertEqual(len(self.saved), 2)
        self.assertTrue(await self.client.verify(results))

    async def test_preflight_refresh_is_bounded_when_acceptance_stays_missing(self):
        async def listing(_):
            if self.listing.await_count == 6:
                self.release.set()
                await self.stopped.wait()
            return [] if self.listing.await_count <= 7 else self.rows.copy()

        self.listing.side_effect = listing
        with self.assertRaisesRegex(UploadSyncError, "Could not confirm a.jpg"):
            await asyncio.wait_for(self.client.upload(self.folder), 3)
        self.assertEqual(self.listing.await_count, 8)  # Includes partial verification.
        self.assertEqual(len(self.calls), 2)
        self.assertEqual(self.client.summary.verification.present, 1)

    async def test_failed_preflight_stops_later_writes_but_allows_confirmation(self):
        self.slow_timeout = True

        def listing(_):
            if self.listing.await_count == 6:
                self.release.set()
                raise TimeoutError
            return self.rows.copy()

        self.listing.side_effect = listing
        with self.assertRaisesRegex(UploadSyncError, "Could not confirm a.jpg"):
            await asyncio.wait_for(self.client.upload(self.folder), 3)
        self.assertEqual(self.node.await_count, 3)
        self.assertEqual(len(self.calls), 2)
        self.assertEqual(self.saved[0]["file"]["name"], "b.jpg")
        self.assertEqual(self.client.summary.verification.present, 1)

    async def test_incomplete_preflight_blocks_unconfirmed_sibling_retry(self):
        self.slow_timeout = True
        self.node.side_effect = [self.first, self.first, self.second, self.second]
        known = self.row("known.jpg")

        def listing(_):
            if self.listing.await_count >= 6:
                self.release.set()
                return []
            return [known]

        self.listing.side_effect = listing
        with self.assertRaisesRegex(UploadSyncError, "Could not confirm a.jpg"):
            await asyncio.wait_for(self.client.upload(self.folder), 3)
        self.assertEqual(self.node.await_count, 4)
        self.assertEqual(len(self.calls), 2)
        self.assertEqual(self.client.summary.pending, 2)

    async def test_exhausted_file_does_not_block_later_retry(self):
        self.node.side_effect = [self.first, self.first, self.second, self.second]

        async def send(file, server):
            if file.name == "a.jpg" or server == self.first.url:
                self.calls.append((file.name, server.host))
                if file.name == "b.jpg":
                    await self.release.wait()
                raise FileUploadError(file) from TimeoutError()
            return await self.send(file, server)

        def listing(_):
            # Finish b's first attempt after a's last visibility check.
            if self.listing.await_count == 10:
                self.release.set()
            return self.rows.copy()

        self.listing.side_effect = listing
        with (
            patch("bunkr.uploader._RECOVERY_BATCH_WINDOW", 0.1),
            patch.object(BunkrUploader, "_direct_upload", side_effect=send),
            self.assertRaisesRegex(UploadSyncError, "Could not confirm a.jpg"),
        ):
            await asyncio.wait_for(self.client.upload(self.folder), 3)
        self.assertEqual(len(self.calls), 4)
        self.assertEqual(self.calls[-1], ("b.jpg", "second.example"))
        self.assertEqual(len(self.saved), 1)
        self.assertEqual(self.client.summary.pending, 1)
        self.assertEqual(self.client.summary.verification.present, 1)
