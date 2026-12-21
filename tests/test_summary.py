import tempfile
import unittest
from contextlib import nullcontext
from io import StringIO
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from pydantic import ByteSize
from rich.cells import cell_len
from rich.console import Console
from yarl import URL

from bunkr.__main__ import _upload
from bunkr.api import BunkrAPI
from bunkr.api.errors import UploadSyncError
from bunkr.api.responses import FileResponse, ListedUpload, UploadResponse
from bunkr.config import Config
from bunkr.summary import UploadSummary
from bunkr.uploader import BunkrUploader
from bunkr.verification import Verification


def terminal(width=100):
    return Console(
        file=StringIO(),
        width=width,
        force_terminal=True,
        color_system=None,
        _environ={"TERM": "xterm"},
    )


class SummaryPanelTests(unittest.TestCase):
    def test_verified_throughput_includes_wait_time(self):
        summary = UploadSummary(
            album="Trip",
            album_id="42",
            total=3,
            uploaded=2,
            rejected=1,
            verification=Verification(2, 3_346_394_166),
        )
        console = terminal()
        console.print(summary.panel(console.width, 659))
        output = console.file.getvalue()
        self.assertIn("#42  Trip", output)
        self.assertRegex(output, r"Verified +2/2")
        self.assertRegex(output, r"Total size +3\.35 GB")
        self.assertRegex(output, r"Average speed +5\.08 MB/s")
        self.assertRegex(output, r"Elapsed time +00:10:59")

    def test_narrow_console_keeps_id_and_treats_album_name_as_text(self):
        summary = UploadSummary(
            album="[blue]海\n" * 20,
            album_id="123456",
            total=2,
            uploaded=2,
            verification=Verification(1, 1_000, mismatches=1, extra=1),
        )
        for width in (32, 50, 120):
            with self.subTest(width=width):
                console = terminal(width)
                console.print(summary.panel(width, 90_061))
                output = console.file.getvalue()
                self.assertIn("#123456", output)
                self.assertIn("25:01:01", output)
                self.assertIn("Size mismatch", output)
                self.assertIn("Possible duplicates" if width >= 50 else "Extra IDs", output)
                self.assertTrue(all(cell_len(line) <= width for line in output.splitlines()))
                if width >= 50:
                    self.assertIn("[blue]海", output)

    def test_zero_duration_does_not_invent_a_speed(self):
        summary = UploadSummary(total=1, uploaded=1, verification=Verification(1, 1234))
        console = terminal()
        console.print(summary.panel(console.width, 0))
        self.assertRegex(console.file.getvalue(), r"Average speed +N/A")


class SummaryCliTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.saved = []
        self.console = terminal()
        self.enterContext(patch("bunkr.__main__.CONSOLE", self.console))
        self.enterContext(patch("bunkr.__main__.monotonic", side_effect=[10, 15]))
        self.enterContext(
            patch("bunkr.__main__.setup_logger", return_value=nullcontext(self.saved.append))
        )
        self.enterContext(
            patch("bunkr.progress.CONSOLE", Console(file=StringIO(), force_terminal=False))
        )
        self.enterContext(patch("bunkr.verification.asyncio.sleep"))
        self.enterContext(patch.object(BunkrAPI, "connect"))
        info = SimpleNamespace(
            stripTags=SimpleNamespace(blacklistExtensions=[".blocked"]), maxSize=ByteSize(10)
        )
        self.enterContext(patch.object(BunkrAPI, "check", return_value=info))
        self.enterContext(patch.object(BunkrUploader, "_get_album_id", return_value=42))
        self.enterContext(
            patch.object(
                BunkrUploader,
                "_request_upload_server",
                return_value=URL("https://node.example/api/"),
            )
        )
        self.listing = self.enterContext(patch.object(BunkrAPI, "list_uploads"))
        self.send = self.enterContext(patch.object(BunkrUploader, "_upload"))
        self.send.side_effect = self.accept

    @staticmethod
    def accept(file, server):
        return UploadResponse(
            files=[FileResponse(name=file.name, url=f"https://example.test/f/{file.name}")]
        )

    @staticmethod
    def entry(index, name, size):
        return ListedUpload(id=index, albumid=42, slug=name, original=name, size=size)

    async def run_cli(self, *, error=False):
        config = Config(token="test", album="Demo", concurrent_uploads=1, delay=0)
        with self.assertLogs("bunkr", "INFO"):
            if error:
                with self.assertRaises(SystemExit) as caught:
                    await _upload(self.folder, True, config)
                self.assertEqual(caught.exception.code, 1)
            else:
                await _upload(self.folder, True, config)
        output = self.console.file.getvalue()
        self.assertEqual(output.count("Upload Summary"), 1)
        return output

    async def test_mixed_batch_counts_skipped_copies_only_once(self):
        (self.folder / "old.jpg").write_bytes(b"a")
        (self.folder / "a.jpg").write_bytes(b"bb")
        (self.folder / "copy.jpg").write_bytes(b"bb")
        (self.folder / "large.jpg").write_bytes(b"x" * 11)
        old = self.entry(1, "old.jpg", 1)
        self.listing.side_effect = [[old], [old, self.entry(2, "a.jpg", 2)]]
        output = await self.run_cli()
        self.assertRegex(output, r"Total files +4\b")
        self.assertRegex(output, r"Uploaded +1\b")
        self.assertRegex(output, r"Skipped +2\b")
        self.assertRegex(output, r"Rejected +1\b")
        self.assertRegex(output, r"Failed +0\b")
        self.assertRegex(output, r"Total size +2 bytes")
        self.assertRegex(output, r"Verified +1/1")
        self.assertNotIn("Pending", output)
        self.assertEqual(len(self.saved), 1)
        self.assertEqual(self.listing.await_count, 2)

    async def test_no_uploads_does_not_claim_verification_or_write_results(self):
        (self.folder / "old.jpg").write_bytes(b"a")
        (self.folder / "large.jpg").write_bytes(b"x" * 11)
        self.listing.return_value = [self.entry(1, "old.jpg", 1)]
        output = await self.run_cli()
        self.assertRegex(output, r"Skipped +1\b")
        self.assertRegex(output, r"Rejected +1\b")
        self.assertRegex(output, r"Verified +N/A")
        self.assertRegex(output, r"Average speed +N/A")
        self.send.assert_not_awaited()
        self.assertFalse(self.saved)

    async def test_only_ineligible_files_never_start_sync(self):
        (self.folder / "large.jpg").write_bytes(b"x" * 11)
        (self.folder / "invalid.blocked").write_bytes(b"a")
        output = await self.run_cli()
        self.assertRegex(output, r"Total files +2\b")
        self.assertRegex(output, r"Rejected +1\b")
        self.assertRegex(output, r"Failed +1\b")
        self.assertNotIn("Pending", output)
        self.listing.assert_not_awaited()
        self.send.assert_not_awaited()

    async def test_missing_and_wrong_size_are_not_verified_bytes(self):
        for name, size in (("a.jpg", 10), ("b.jpg", 8), ("c.jpg", 6)):
            (self.folder / name).write_bytes(b"x" * size)
        remote = [self.entry(1, "a.jpg", 10), self.entry(2, "b.jpg", 9)]
        self.listing.side_effect = [[], remote, remote]
        output = await self.run_cli(error=True)
        self.assertRegex(output, r"Uploaded +3\b")
        self.assertRegex(output, r"Verified +1/3")
        self.assertRegex(output, r"Missing +1\b")
        self.assertRegex(output, r"Size mismatch +1\b")
        self.assertRegex(output, r"Verified size +10 bytes")
        self.assertRegex(output, r"Average speed +2\.00 B/s")
        self.assertEqual(self.listing.await_count, 3)

    async def test_incomplete_check_does_not_claim_absence(self):
        (self.folder / "a.jpg").write_bytes(b"a")
        self.listing.side_effect = [[], [], TimeoutError()]
        output = await self.run_cli(error=True)
        self.assertRegex(output, r"Uploaded +1\b")
        self.assertRegex(output, r"Verified +Incomplete")
        self.assertRegex(output, r"Total size +Unknown")
        self.assertNotIn("Missing", output)
        self.assertRegex(output, r"Average speed +N/A")

    async def test_interrupted_batch_keeps_verified_and_pending_counts(self):
        for name, size in (("a.jpg", 1), ("b.jpg", 2), ("c.jpg", 3)):
            (self.folder / name).write_bytes(b"x" * size)
        self.send.side_effect = [
            UploadResponse(files=[FileResponse(name="a.jpg", url="https://example.test/f/a.jpg")]),
            UploadSyncError("Check unavailable"),
        ]
        self.listing.side_effect = [[], [self.entry(1, "a.jpg", 1)]]
        output = await self.run_cli(error=True)
        self.assertRegex(output, r"Total files +3\b")
        self.assertRegex(output, r"Pending +2\b")
        self.assertRegex(output, r"Failed +0\b")
        self.assertRegex(output, r"Verified +1/1")
        self.assertEqual(len(self.saved), 1)
        self.assertEqual(self.listing.await_count, 2)
