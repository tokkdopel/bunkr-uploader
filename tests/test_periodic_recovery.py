import asyncio
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from bunkr import uploader
from bunkr.api import BunkrAPI
from bunkr.api.errors import FileUploadError, UploadSyncError
from bunkr.api.responses import FileResponse, ListedUpload, NodeResponse, UploadResponse
from bunkr.config import Config
from bunkr.uploader import BunkrUploader

INTERVAL = 0.02
WATCHDOG = 3


class PeriodicRecoveryTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.names = [f"{letter}.jpg" for letter in "abcdefghijkl"]
        for name in self.names:
            (self.folder / name).write_bytes(name[:1].encode() * 3)

        self.first = NodeResponse(url="https://first.example/api/")
        self.second = NodeResponse(url="https://second.example/api/")
        self.uncertain = {"a.jpg"}
        self.visible = set()
        self.lose_retry = False
        self.fail_listing = False
        self.rows = []
        self.writes = {}
        self.saved = []
        self.saved_events = {name: asyncio.Event() for name in self.names}
        self.active = 0
        self.peak = 0
        self.readers = 0
        self.checks = []
        self.permits = asyncio.Semaphore(0)
        self.busy = asyncio.Event()
        self.checked = asyncio.Event()
        self.confirmed = asyncio.Event()
        self.retried = asyncio.Event()
        self.allow_retry = asyncio.Event()
        self.allow_retry.set()
        self.allow_listing = asyncio.Event()
        self.allow_listing.set()

        info = SimpleNamespace(
            chunkSize=SimpleNamespace(max=4),
            maxSize=1024,
            stripTags=SimpleNamespace(blacklistExtensions=set()),
        )
        self.enterContext(patch.object(BunkrAPI, "check", return_value=info))
        self.node = self.enterContext(patch.object(BunkrAPI, "node", side_effect=self.lookup))
        self.listing = self.enterContext(
            patch.object(BunkrAPI, "list_uploads", side_effect=self.list_uploads)
        )
        self.enterContext(patch.object(BunkrUploader, "_direct_upload", side_effect=self.send))
        self.enterContext(patch.object(uploader, "_VISIBILITY_DELAYS", (0, 0, 0)))
        self.enterContext(patch.object(uploader, "_RECHECK_DELAY", 0))
        self.enterContext(patch.object(uploader, "_RECOVERY_BATCH_WINDOW", 0))
        self.enterContext(patch.object(uploader, "API_BACKOFF", ()))

    def lookup(self):
        return self.second if len(self.writes.get("a.jpg", ())) == 1 else self.first

    def publish(self, name):
        self.rows.append(
            ListedUpload(id=ord(name[0]), albumid=None, size=3, original=name, slug=name[0])
        )

    def save(self, result):
        self.saved.append(result.file.name)
        self.saved_events[result.file.name].set()
        if self.uncertain.issubset(self.saved):
            self.confirmed.set()

    async def list_uploads(self, album_id):
        if not self.writes:
            return []
        self.checks.append((self.active, len(self.writes)))
        self.checked.set()
        self.readers += 1
        try:
            await self.allow_listing.wait()
            if self.fail_listing:
                self.fail_listing = False
                raise TimeoutError
            return self.rows.copy()
        finally:
            self.readers -= 1

    async def send(self, file, server):
        name = file.name
        attempts = self.writes.setdefault(name, [])
        attempts.append(server.host)
        self.active += 1
        self.peak = max(self.peak, self.active)
        try:
            if name in self.uncertain:
                if len(attempts) > 1:
                    self.retried.set()
                    await self.allow_retry.wait()
                    await asyncio.sleep(0)
                if len(attempts) == 1 or self.lose_retry:
                    if name in self.visible:
                        self.publish(name)
                    raise FileUploadError(file) from TimeoutError()
            else:
                if self.active == self.limit:
                    self.busy.set()
                await self.permits.acquire()

            self.publish(name)
            response = FileResponse(name=name, url=f"https://example.test/f/{name[0]}")
            return UploadResponse(files=[response])
        finally:
            self.active -= 1

    async def start(self, limit, *, retries=3, interval=INTERVAL):
        self.limit = limit
        self.enterContext(patch.object(uploader, "_PENDING_CHECK_INTERVAL", interval, create=True))
        config = Config(token="test", delay=0, retries=retries, concurrent_uploads=limit)
        self.client = BunkrUploader(config, self.save)
        self.addAsyncCleanup(self.client._api.aclose)
        self.batch = asyncio.create_task(self.client.upload(self.folder))

        async def cleanup():
            self.batch.cancel()
            await asyncio.wait_for(asyncio.gather(self.batch, return_exceptions=True), WATCHDOG)

        self.addAsyncCleanup(cleanup)
        await asyncio.wait_for(self.busy.wait(), WATCHDOG)

    async def finish(self):
        for _ in self.names:
            self.permits.release()
        return await asyncio.wait_for(self.batch, WATCHDOG)

    async def wait_for_retry(self):
        await asyncio.wait_for(self.checked.wait(), WATCHDOG)
        # A regular worker may acquire the next slot before recovery does.
        async with asyncio.timeout(WATCHDOG):
            while not self.retried.is_set():
                self.permits.release()
                try:
                    await asyncio.wait_for(self.retried.wait(), 0.1)
                except TimeoutError:
                    continue
        self.assertLess(len(self.writes), len(self.names))
        self.assertEqual(self.writes["a.jpg"], ["first.example", "second.example"])

    def test_default_interval_is_one_minute(self):
        self.assertEqual(uploader._PENDING_CHECK_INTERVAL, 60.0)

    async def test_single_slot_checks_new_pending_files_while_queue_is_busy(self):
        self.visible.add("a.jpg")
        await self.start(1)
        await asyncio.wait_for(self.confirmed.wait(), WATCHDOG)
        self.assertEqual(self.checks, [(1, 2)])
        self.assertEqual(self.saved, ["a.jpg"])
        self.assertEqual(self.active, 1)

        # A later timeout must also get a check while first attempts remain queued.
        self.uncertain.add("c.jpg")
        self.visible.add("c.jpg")
        self.confirmed.clear()
        self.permits.release()
        await asyncio.wait_for(self.confirmed.wait(), WATCHDOG)
        self.assertEqual(self.checks[-1], (1, 4))
        self.assertEqual(self.active, 1)

        results = await self.finish()
        self.assertEqual([result.file.name for result in results], self.names)
        self.assertEqual(results[0].result.files[0].recovered_id, ord("a"))
        self.assertCountEqual(self.saved, self.names)
        self.assertEqual(self.node.await_count, len(self.names))
        self.assertEqual(self.client.summary.uploaded, len(self.names))
        self.assertEqual(self.client.summary.pending, 0)
        self.assertEqual(self.peak, 1)

    async def test_three_slots_share_one_check_for_two_pending_files(self):
        self.uncertain.add("b.jpg")
        self.visible.update(self.uncertain)
        await self.start(3)
        await asyncio.wait_for(self.confirmed.wait(), WATCHDOG)
        await asyncio.sleep(3 * INTERVAL)
        self.assertEqual(self.checks, [(3, 5)])
        self.assertCountEqual(self.saved, self.uncertain)
        await self.finish()
        self.assertEqual(self.listing.await_count, 2)
        self.assertEqual(self.node.await_count, len(self.names))
        self.assertCountEqual(self.saved, self.names)

    async def test_alternate_retry_uses_a_slot_before_backlog_drains(self):
        await self.start(2)
        await self.wait_for_retry()
        results = await self.finish()
        self.assertEqual(self.peak, 2)
        self.assertEqual(self.node.await_count, len(self.names) + 1)
        self.assertCountEqual(self.saved, self.names)
        self.assertTrue(await self.client.verify(results))

    async def test_stale_preflight_releases_unsent_files_for_next_periodic_check(self):
        stale = asyncio.Event()
        refreshed = asyncio.Event()

        async def listing(album_id):
            rows = await self.list_uploads(album_id)
            if rows and not stale.is_set():
                stale.set()
                return []
            if stale.is_set():
                refreshed.set()
            return rows

        self.listing.side_effect = listing
        await self.start(1)
        await asyncio.wait_for(self.checked.wait(), WATCHDOG)
        self.permits.release()
        await asyncio.wait_for(stale.wait(), WATCHDOG)
        self.assertFalse(self.retried.is_set())
        await asyncio.wait_for(refreshed.wait(), WATCHDOG)
        await self.wait_for_retry()
        results = await self.finish()
        self.assertEqual(self.writes["a.jpg"], ["first.example", "second.example"])
        self.assertCountEqual(self.saved, self.names)
        self.assertTrue(await self.client.verify(results))

    async def test_late_commit_while_slot_is_busy_prevents_resend(self):
        await self.start(1)
        await asyncio.wait_for(self.checked.wait(), WATCHDOG)
        await asyncio.sleep(3 * INTERVAL)
        self.assertFalse(self.retried.is_set())
        self.publish("a.jpg")
        # A second read must resolve it even if the only worker stays busy.
        await asyncio.wait_for(self.confirmed.wait(), WATCHDOG)
        self.assertEqual(self.active, 1)
        results = await self.finish()
        self.assertEqual(self.writes["a.jpg"], ["first.example"])
        self.assertEqual(results[0].result.files[0].recovered_id, ord("a"))
        self.assertCountEqual(self.saved, self.names)
        self.assertEqual(self.peak, 1)

    async def test_final_read_confirms_exhausted_write_after_last_tick(self):
        await self.start(1, retries=1, interval=0.15)
        await asyncio.wait_for(self.checked.wait(), WATCHDOG)
        self.publish("a.jpg")
        results = await self.finish()
        self.assertEqual(results[0].result.files[0].recovered_id, ord("a"))
        self.assertEqual(self.writes["a.jpg"], ["first.example"])
        self.assertCountEqual(self.saved, self.names)

    async def test_deferred_file_remains_eligible_when_a_node_returns(self):
        self.uncertain.clear()
        no_node = asyncio.Event()
        available = False
        first_lookup = True

        async def select(*, recovery=False, **kwargs):
            nonlocal first_lookup
            if first_lookup:
                first_lookup = False
                return None
            if recovery:
                if not available:
                    no_node.set()
                    return None
                return self.second.url
            return self.first.url

        self.enterContext(patch.object(BunkrUploader, "_request_upload_server", side_effect=select))
        await self.start(1)
        await asyncio.wait_for(self.checked.wait(), WATCHDOG)
        self.permits.release()
        await asyncio.wait_for(no_node.wait(), WATCHDOG)
        self.assertNotIn("a.jpg", self.writes)
        available = True
        await self.finish()
        self.assertEqual(self.writes["a.jpg"], ["second.example"])
        self.assertCountEqual(self.saved, self.names)

    async def test_slow_retry_does_not_block_new_confirmations(self):
        self.allow_retry.clear()
        await self.start(2)
        await self.wait_for_retry()
        # Hold the retry open while the other slot creates a new uncertain write.
        next_file = next(name for name in self.names if name not in self.writes)
        self.uncertain.add(next_file)
        self.visible.add(next_file)
        self.permits.release()
        await asyncio.wait_for(self.saved_events[next_file].wait(), WATCHDOG)
        self.assertNotIn("a.jpg", self.saved)
        self.assertEqual(len(self.writes[next_file]), 1)
        self.allow_retry.set()
        await self.finish()
        self.assertEqual(self.peak, 2)
        self.assertCountEqual(self.saved, self.names)

    async def test_healthy_queue_has_no_periodic_lookups(self):
        self.uncertain.clear()
        await self.start(2)
        await asyncio.sleep(3 * INTERVAL)
        self.assertEqual(self.listing.await_count, 1)
        self.assertEqual(self.node.await_count, 2)
        await self.finish()
        self.assertEqual(self.listing.await_count, 1)
        self.assertEqual(self.node.await_count, len(self.names))

    async def test_last_transfer_does_not_suspend_checks_when_the_only_slot_is_busy(self):
        self.uncertain = {self.names[-2]}
        self.visible.update(self.uncertain)
        await self.start(1)
        for _ in self.names[:-2]:
            self.permits.release()
        await asyncio.wait_for(self.confirmed.wait(), WATCHDOG)
        self.assertEqual(self.checks, [(1, len(self.names))])
        self.assertEqual(self.active, 1)
        await self.finish()
        self.assertCountEqual(self.saved, self.names)

    async def test_drain_cancels_timer_and_checks_immediately(self):
        self.visible.add("a.jpg")
        before = asyncio.all_tasks()
        await self.start(1, interval=30.0)
        results = await self.finish()
        await asyncio.sleep(0)
        self.assertFalse(asyncio.all_tasks() - before)
        self.assertEqual(results[0].result.files[0].recovered_id, ord("a"))
        self.assertEqual(self.listing.await_count, 2)

    async def test_single_attempt_stays_exhausted_after_periodic_check(self):
        await self.start(2, retries=1)
        await asyncio.wait_for(self.checked.wait(), WATCHDOG)
        with self.assertRaises(UploadSyncError):
            await self.finish()
        self.assertEqual(self.writes["a.jpg"], ["first.example"])
        self.assertEqual(self.client.summary.pending, 1)
        self.assertCountEqual(self.saved, self.names[1:])

    async def test_lost_retry_response_never_causes_a_third_write(self):
        self.lose_retry = True
        await self.start(2, retries=3)
        await self.wait_for_retry()
        await asyncio.sleep(3 * INTERVAL)
        with self.assertRaises(UploadSyncError):
            await self.finish()
        self.assertEqual(self.writes["a.jpg"], ["first.example", "second.example"])
        self.assertEqual(self.client.summary.pending, 1)
        self.assertCountEqual(self.saved, self.names[1:])

    async def test_cancellation_stops_slow_listing_and_active_uploads(self):
        self.allow_listing.clear()
        await self.start(2)
        await asyncio.wait_for(self.checked.wait(), WATCHDOG)
        await asyncio.sleep(3 * INTERVAL)
        self.assertEqual(self.readers, 1)
        self.assertEqual(len(self.checks), 1)
        self.batch.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await asyncio.wait_for(self.batch, WATCHDOG)
        self.assertEqual(self.readers, 0)
        self.assertEqual(self.active, 0)
        self.assertFalse(self.retried.is_set())
        self.assertFalse(self.saved)

    async def test_failed_periodic_listing_cannot_authorize_a_retry(self):
        self.fail_listing = True
        await self.start(2)
        await asyncio.wait_for(self.checked.wait(), WATCHDOG)
        with self.assertRaises(UploadSyncError):
            await self.finish()
        self.assertEqual(self.writes["a.jpg"], ["first.example"])
        self.assertNotIn("a.jpg", self.saved)
        self.assertEqual(self.active, 0)
