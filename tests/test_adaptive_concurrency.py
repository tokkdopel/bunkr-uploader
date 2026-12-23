import asyncio
import json
import tempfile
import unittest
from collections import Counter
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from bunkr import uploader
from bunkr.__main__ import app
from bunkr.api import BunkrAPI
from bunkr.api.errors import FileUploadError
from bunkr.api.responses import FileResponse, ListedUpload, NodeResponse, UploadResponse
from bunkr.concurrency import AdaptiveConcurrency
from bunkr.uploader import BunkrUploader


class AdaptivePolicyTests(unittest.TestCase):
    def setUp(self):
        self.policy = AdaptiveConcurrency(0)
        self.now = 0

    def wave(self, seconds, *, chunked=False, remaining=20):
        start = self.now
        self.now += seconds
        for _ in range(self.policy.limit):
            self.policy.accepted(100, start, self.now, chunked=chunked)
        self.policy.adjust(self.now, remaining)
        return self.policy.limit

    def test_short_samples_and_short_queues_keep_two_slots(self):
        for _ in range(10):
            self.assertEqual(self.wave(1), 2)
        self.assertEqual(self.wave(10, remaining=5), 2)

    def test_keep_three_only_with_sustained_aggregate_gain(self):
        self.assertEqual(self.wave(10), 2)
        self.assertEqual(self.wave(10), 3)
        # Each file takes longer, but all three together beat the baseline.
        self.assertEqual(self.wave(12), 3)
        self.assertEqual(self.wave(12), 3)
        self.assertEqual(self.wave(15), 3)
        self.assertEqual(self.wave(15), 2)

    def test_large_files_can_be_faster_one_at_a_time(self):
        self.assertEqual(self.wave(20, chunked=True), 2)
        self.assertEqual(self.wave(20, chunked=True), 1)
        self.assertEqual(self.wave(8, chunked=True), 1)
        self.assertEqual(self.wave(8, chunked=True), 1)
        self.assertEqual(self.wave(8), 1)
        self.assertEqual(self.wave(8), 2)

    def test_fast_rollback_and_no_repeated_probe_until_rate_changes(self):
        self.wave(10)
        self.assertEqual(self.wave(10), 3)
        self.assertEqual(self.wave(20), 2)
        for _ in range(18):
            self.assertEqual(self.wave(10), 2)
        self.assertEqual(self.wave(16), 2)
        self.assertEqual(self.wave(16), 3)

    def test_late_completions_from_old_limit_do_not_skew_trial(self):
        self.wave(10)
        self.wave(10)
        for _ in range(8):
            self.policy.accepted(1, 0, 45, chunked=True)
        self.assertIsNone(self.policy.adjust(45, 20))
        self.assertEqual(self.policy.limit, 3)

    def test_single_bad_host_or_gateway_errors_do_not_cut_parallelism(self):
        for t, host in enumerate(("a", "b", "a", "b")):
            self.policy.failure(host, t, timeout=False)
            self.policy.failure("bad", t, timeout=True)
            self.assertIsNone(self.policy.adjust(t, 20))
        self.policy.failure("other", 70, timeout=True)
        self.assertIsNone(self.policy.adjust(70, 20))
        self.assertEqual(self.policy.limit, 2)

    def test_cross_host_timeouts_reduce_one_step_then_recover(self):
        self.policy.failure("a", 5, timeout=True)
        self.policy.failure("b", 55, timeout=True)
        self.assertIsNotNone(self.policy.adjust(55, 20))
        self.assertEqual(self.policy.limit, 1)
        self.now = 55
        self.assertEqual(self.wave(10), 1)
        self.assertEqual(self.wave(10), 2)
        self.assertEqual(self.wave(10), 2)
        self.assertEqual(self.wave(10), 2)


class AdaptiveUploadTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        for i in range(24):
            (self.folder / f"{i:02}.jpg").write_bytes(i.to_bytes(4, "little"))
        self.now = 0
        self.active = self.peak = 0
        self.started = asyncio.Queue()
        self.permits = asyncio.Semaphore(0)
        self.rows = []
        self.saved = []
        self.attempts = Counter()
        self.timeouts = set()
        self.info = SimpleNamespace(
            maxSize=1024,
            stripTags=SimpleNamespace(blacklistExtensions=[]),
            chunkSize=SimpleNamespace(max=10),
        )
        self.enterContext(patch.object(uploader, "monotonic", side_effect=lambda: self.now))
        self.enterContext(patch.object(uploader, "_VISIBILITY_DELAYS", (0,)))
        self.enterContext(patch.object(uploader, "_RECHECK_DELAY", 0))
        self.enterContext(patch.object(BunkrAPI, "check", return_value=self.info))
        self.enterContext(
            patch.object(BunkrAPI, "list_uploads", side_effect=lambda _: self.rows.copy())
        )
        nodes = [NodeResponse(url=f"https://node{i}.example/api/") for i in range(60)]
        self.enterContext(patch.object(BunkrAPI, "node", side_effect=nodes))
        for method in ("_direct_upload", "_chunked_upload"):
            self.enterContext(patch.object(BunkrUploader, method, side_effect=self.send))
        self.notes = self.enterContext(patch.object(uploader.progress, "note"))

    async def send(self, file, server, chunk_size=None):
        self.active += 1
        self.peak = max(self.peak, self.active)
        index = int(file.path.stem)
        self.attempts[index] += 1
        self.started.put_nowait(index)
        try:
            await self.permits.acquire()
            # Keep simultaneously admitted tasks visible even when all permits
            # are granted at once to drain the remaining queue.
            await asyncio.sleep(0)
            if index in self.timeouts and self.attempts[index] == 1:
                raise FileUploadError(file) from TimeoutError()
            self.rows.append(
                ListedUpload(
                    id=index + 1, albumid=None, original=file.name, size=file.size, slug=f"f{index}"
                )
            )
            return UploadResponse(
                files=[FileResponse(name=file.name, url=f"https://example.org/f/f{index}")]
            )
        finally:
            self.active -= 1

    def start(self, *args):
        _, bound, _ = app.parse_args(
            ["upload", "-t", "test", "--delay", "0", *args, str(self.folder)],
            exit_on_error=False,
            print_error=False,
        )
        self.client = BunkrUploader(
            bound.arguments["config"], lambda r: self.saved.append(json.loads(str(r)))
        )
        self.addAsyncCleanup(self.client._api.aclose)
        self.batch = asyncio.create_task(self.client.upload(self.folder))
        self.addAsyncCleanup(self.stop)

    async def stop(self):
        self.batch.cancel()
        await asyncio.gather(self.batch, return_exceptions=True)

    async def wait_for_starts(self, count):
        async with asyncio.timeout(3):
            return [await self.started.get() for _ in range(count)]

    def release(self, count, seconds=10):
        self.now += seconds
        for _ in range(count):
            self.permits.release()

    async def finish(self):
        self.release(60, 0)
        results = await asyncio.wait_for(self.batch, 3)
        self.assertTrue(await self.client.verify(results))
        self.assertEqual([int(r.file.path.stem) for r in results], list(range(24)))
        self.assertEqual(len(self.saved), 24)
        self.assertEqual(len({r["result"]["files"][0]["url"] for r in self.saved}), 24)
        self.assertEqual(self.client.summary.pending, 0)
        self.assertEqual(self.client.summary.verification.present, 24)
        self.assertEqual(self.active, 0)

    async def test_default_grows_then_shrinks_without_cancelling_a_transfer(self):
        self.start()
        self.assertEqual(await self.wait_for_starts(2), [0, 1])
        self.release(2)
        self.assertEqual(await self.wait_for_starts(2), [2, 3])
        self.release(2)
        self.assertEqual(await self.wait_for_starts(3), [4, 5, 6])
        self.release(2, 25)
        await self.wait_for_starts(2)
        # The last slow transfer finishes. Retire its slot and leave the other two alone.
        changed = asyncio.Event()
        self.notes.side_effect = lambda label, detail: (
            changed.set() if label == "Parallel" else None
        )
        self.release(1, 1)
        await asyncio.wait_for(changed.wait(), 3)
        self.assertEqual(self.client._adaptive.limit, 2)
        self.assertEqual(self.active, 2)
        self.assertEqual(self.peak, 3)
        await self.finish()
        self.assertEqual(sum(self.attempts.values()), 24)
        self.assertEqual(self.client.config.concurrent_uploads, 2)

    async def check_manual(self, option, value):
        self.start(option, str(value))
        for _ in range(3):
            await self.wait_for_starts(value)
            self.release(value)
        await self.finish()
        self.assertEqual(self.peak, value)
        self.assertIsNone(self.client._adaptive)
        self.notes.assert_not_called()

    async def test_explicit_two_is_fixed(self):
        await self.check_manual("-c", 2)

    async def test_long_option_is_fixed(self):
        await self.check_manual("--concurrent-uploads", 2)

    async def test_manual_sequential_upload(self):
        await self.check_manual("-c", 1)

    async def test_manual_can_exceed_auto_maximum(self):
        await self.check_manual("-c", 5)

    async def test_chunked_trial_runs_one_file_at_a_time(self):
        self.info.chunkSize.max = 3
        self.start()
        for _ in range(2):
            await self.wait_for_starts(2)
            self.release(2, 20)
        await self.wait_for_starts(1)
        self.assertEqual(self.client._adaptive.limit, 1)
        for _ in range(3):
            self.release(1, 8)
            await self.wait_for_starts(1)
            self.assertEqual(self.active, 1)
        await self.finish()

    async def test_timeouts_on_distinct_hosts_reduce_both_dispatch_and_recovery(self):
        self.timeouts.update((0, 1))
        self.start()
        await self.wait_for_starts(2)
        self.release(2)
        await self.wait_for_starts(1)
        self.assertEqual(self.client._adaptive.limit, 1)
        self.peak = self.active
        await self.finish()
        self.assertEqual(self.peak, 1)
        self.assertEqual(self.attempts[0], 2)
        self.assertEqual(self.attempts[1], 2)
        self.assertEqual(sum(self.attempts.values()), 26)

    async def test_ready_retries_share_the_reduced_limit_with_first_attempts(self):
        self.enterContext(patch.object(uploader, "_PENDING_CHECK_INTERVAL", 0))
        retry_ready = asyncio.Event()

        def activity(label, detail):
            if label == "Round 2" and "Selecting upload servers" in detail:
                retry_ready.set()

        self.notes.side_effect = activity
        self.timeouts.update((4, 5))
        self.start()
        for _ in range(2):
            await self.wait_for_starts(2)
            self.release(2)
        self.assertEqual(await self.wait_for_starts(3), [4, 5, 6])
        self.release(2)
        await asyncio.wait_for(retry_ready.wait(), 3)
        self.assertEqual(self.client._adaptive.limit, 2)
        self.assertEqual(self.peak, 3)
        self.peak = self.active
        await self.finish()
        self.assertEqual(self.peak, 2)
        self.assertEqual(self.attempts[4], 2)
        self.assertEqual(self.attempts[5], 2)
        self.assertEqual(sum(self.attempts.values()), 26)

    async def test_cancelled_batch_does_not_change_next_batch_limit(self):
        self.start()
        for _ in range(2):
            await self.wait_for_starts(2)
            self.release(2)
        await self.wait_for_starts(3)
        await self.stop()
        self.assertTrue(self.batch.cancelled())
        self.assertEqual(self.active, 0)
        self.rows.clear()
        self.saved.clear()
        self.batch = asyncio.create_task(self.client.upload(self.folder))
        await self.wait_for_starts(2)
        self.assertEqual(self.client._adaptive.limit, 2)
        self.assertEqual(self.active, 2)
        await self.finish()
