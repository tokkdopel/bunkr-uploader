import tempfile
import unittest
from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

from pydantic import ByteSize
from yarl import URL

from bunkr import progress
from bunkr.__main__ import _upload
from bunkr.api import BunkrAPI
from bunkr.api.errors import UploadSyncError
from bunkr.api.responses import FileResponse, ListedUpload, UploadResponse
from bunkr.config import Config
from bunkr.uploader import BunkrUploader


class RejectedFileTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.config = Config(token="test", album="Demo", delay=0)
        self.info = SimpleNamespace(
            maxSize=ByteSize(4), stripTags=SimpleNamespace(blacklistExtensions=[])
        )
        self.saved = Mock()
        self.enterContext(
            patch("bunkr.__main__.setup_logger", return_value=nullcontext(self.saved))
        )
        self.enterContext(patch.object(BunkrAPI, "connect"))
        self.enterContext(patch.object(BunkrAPI, "check", return_value=self.info))
        self.album = self.enterContext(
            patch.object(BunkrUploader, "_get_album_id", return_value=42)
        )
        self.listing = self.enterContext(patch.object(BunkrAPI, "list_uploads", return_value=[]))
        self.node = self.enterContext(
            patch.object(
                BunkrUploader,
                "_request_upload_server",
                return_value=URL("https://node.example/api/"),
            )
        )
        self.send = self.enterContext(patch.object(BunkrUploader, "_upload"))

    async def test_three_large_files_use_reported_limit_and_verify_only_eligible_files(self):
        self.info.maxSize = ByteSize(2_000_000_000)
        sizes = {"large.mp4": 2_145_085_418, "a.mp4": 1_456_739_844, "b.mp4": 1_889_654_322}
        for name in sizes:
            (self.root / name).touch()
        stat = Path.stat

        def simulated_stat(path, *args, **kwargs):
            if path.parent == self.root and path.name in sizes:
                return SimpleNamespace(st_size=sizes[path.name])
            return stat(path, *args, **kwargs)

        def accept(file, server):
            return UploadResponse(
                files=[FileResponse(name=file.name, url=f"https://example.test/f/{file.name}")]
            )

        self.send.side_effect = accept
        self.listing.side_effect = [
            [],
            [
                ListedUpload(id=i, albumid=42, original=name, slug=name, size=sizes[name])
                for i, name in enumerate(("a.mp4", "b.mp4"), 1)
            ],
        ]
        with (
            patch("bunkr.uploader._get_files", return_value=list(self.root.iterdir())),
            patch.object(Path, "stat", simulated_stat),
            patch.object(progress, "new_progress", wraps=progress.new_progress) as panel,
            self.assertLogs("bunkr", "INFO") as logs,
        ):
            await _upload(self.root, True, self.config)
        panel.assert_called_once_with(2, "Demo", 0, rejected=1)
        self.assertEqual({c.args[0].name for c in self.send.await_args_list}, {"a.mp4", "b.mp4"})
        self.assertEqual(self.saved.call_count, 2)
        self.assertIn("Skipped: 0 | To upload: 2 | Rejected: 1", "\n".join(logs.output))
        self.assertIn("Present: 2/2 | Missing: 0", logs.output[-3])
        self.assertIn("Rejected: 1 | File size limit: 2,000,000,000 B", logs.output[-2])
        self.assertIn("Too large: large.mp4 (2,145,085,418 B)", logs.output[-1])

    async def test_repeating_batch_by_id_skips_existing_files_and_reports_oversized_file(self):
        for name, data in (("a.mp4", b"ab"), ("b.mp4", b"abc"), ("large.mp4", b"abcde")):
            (self.root / name).write_bytes(data)
        self.listing.return_value = [
            ListedUpload(id=1, albumid=51, original="a.mp4", size=2),
            ListedUpload(id=2, albumid=51, original="b.mp4", size=3),
        ]
        config = Config(token="test", album_id=51)
        with (
            patch.object(
                BunkrUploader, "_find_album", return_value=SimpleNamespace(id=51, name="Demo")
            ) as lookup,
            self.assertLogs("bunkr", "INFO") as logs,
        ):
            await _upload(self.root, True, config)
        lookup.assert_awaited_once_with(51)
        self.album.assert_not_awaited()
        self.listing.assert_awaited_once_with("51")
        self.node.assert_not_awaited()
        self.send.assert_not_awaited()
        self.saved.assert_not_called()
        self.assertIn("Sync album 51 | Skipped: 2 | To upload: 0 | Rejected: 1", logs.output[0])
        self.assertIn("Too large: large.mp4 (5 B)", logs.output[-1])

    async def test_all_rejected_lists_relative_names_without_creating_album(self):
        for folder in ("a", "b"):
            (self.root / folder).mkdir()
            (self.root / folder / "clip.mp4").write_bytes(b"abcde")
        with self.assertLogs("bunkr", "WARNING") as logs:
            await _upload(self.root, True, self.config)
        self.assertIn("Rejected: 2 | File size limit: 4 B", logs.output[0])
        for i, folder in enumerate(("a", "b"), 1):
            self.assertIn(str(Path(folder) / "clip.mp4"), logs.output[i])
        self.album.assert_not_awaited()
        self.listing.assert_not_awaited()
        self.node.assert_not_awaited()
        self.saved.assert_not_called()

    async def test_exact_limit_can_be_skipped_and_rejected_count_resets(self):
        (self.root / "ok.jpg").write_bytes(b"abcd")
        large = self.root / "large.jpg"
        large.write_bytes(b"abcde")
        self.listing.return_value = [ListedUpload(id=1, albumid=42, original="ok.jpg", size=4)]
        client = BunkrUploader(self.config)
        with self.assertLogs("bunkr", "INFO") as logs:
            self.assertEqual(await client.upload(self.root), [])
            client.log_rejections()
        self.assertIn("Skipped: 1 | To upload: 0 | Rejected: 1", logs.output[0])
        self.assertIn("Too large: large.jpg", logs.output[-1])
        with self.assertLogs("bunkr", "INFO") as logs:
            self.assertEqual(await client.upload(self.root / "ok.jpg"), [])
            client.log_rejections()
        self.assertNotIn("Rejected", "\n".join(logs.output))
        self.node.assert_not_awaited()

    async def test_single_oversized_file(self):
        file = self.root / "single.mp4"
        file.write_bytes(b"abcde")
        with self.assertLogs("bunkr", "WARNING") as logs:
            await _upload(file, False, self.config)
        self.assertIn("Too large: single.mp4 (5 B)", logs.output[-1])
        self.node.assert_not_awaited()

    async def test_sync_error_still_reports_rejections_once(self):
        (self.root / "large.jpg").write_bytes(b"abcde")
        (self.root / "small.jpg").write_bytes(b"a")
        self.album.side_effect = UploadSyncError("Album unavailable")
        with self.assertLogs("bunkr", "WARNING") as logs, self.assertRaises(SystemExit):
            await _upload(self.root, False, self.config)
        self.assertEqual("\n".join(logs.output).count("Too large: large.jpg"), 1)
        self.node.assert_not_awaited()
