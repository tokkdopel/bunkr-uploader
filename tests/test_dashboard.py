import asyncio
import json
import os
import tempfile
import unittest
from io import StringIO
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from aiohttp import ClientResponseError
from rich.console import Console
from yarl import URL

from bunkr import progress
from bunkr.__main__ import _upload
from bunkr.api import BunkrAPI
from bunkr.api.errors import FileUploadError
from bunkr.api.responses import FileResponse, ListedUpload, UploadResponse
from bunkr.api.upload import FileUpload
from bunkr.config import Config
from bunkr.uploader import BunkrUploader


def terminal(width=110, height=25, interactive=True, *, legacy=False):
    return Console(
        file=StringIO(),
        width=width,
        height=height,
        force_terminal=interactive,
        color_system=None,
        legacy_windows=legacy,
        _environ={"TERM": "xterm"},
    )


def frame(display):
    # Render one frame without the Live handler appending another refresh.
    console = terminal(
        display.console.width,
        display.console.height,
        interactive=False,
        legacy=display.console.legacy_windows,
    )
    with console.capture() as capture:
        console.print(display.get_renderable())
    return capture.get()


class DashboardTests(unittest.TestCase):
    def test_windows_terminal_redraws_from_home_and_restores_on_cancel(self):
        console = terminal()
        with (
            patch.dict(os.environ, WT_SESSION="example"),
            patch.object(progress, "CONSOLE", console),
        ):
            display = progress.UploadProgress(332, "Demo", 87)
            display.live.auto_refresh = False
            for index in range(80):
                display.pending[index] = f"pending-{index}.jpg"
            with self.assertRaises(asyncio.CancelledError), display:
                display.add_task("active.mp4", total=100, completed=40, server="first.example")
                for width, height in [(120, 29), (211, 54), (120, 29)]:
                    console.width, console.height = width, height
                    display.refresh()
                    screen = console.file.getvalue().rsplit("\x1b[H", 1)[-1]
                    self.assertEqual(screen.count("BUNKR"), 1)
                    self.assertEqual(len(screen.splitlines()), height)
                    self.assertIn("active.mp4", screen)
                    self.assertIn("Pending 80", screen)
                raise asyncio.CancelledError
        output = console.file.getvalue()
        self.assertEqual(output.count("\x1b[?1049h"), 1)
        self.assertEqual(output.count("\x1b[?1049l"), 1)
        self.assertFalse(console.is_alt_screen)

    def test_rejections_fit_both_panel_sizes_and_do_not_advance_the_batch(self):
        for width, height, count, label in [
            (120, 30, 1, "Rejected"),
            (80, 20, 1, "Rejected"),
            (80, 20, 1234, "Rej"),
            (60, 12, 1, "Rejected"),
            (36, 9, 1, "Rej"),
            (32, 6, 1, "Rejected"),
        ]:
            with (
                self.subTest(width=width, count=count),
                patch.object(progress, "CONSOLE", terminal(width, height)),
                progress.new_progress(2, "Demo", 0, rejected=count),
            ):
                screen = frame(progress._progress.get())
                self.assertIn(f"{label} {count}", screen)
                self.assertIn("0/2", screen)
                self.assertLessEqual(len(screen.splitlines()), height)

    def test_countdown_updates_without_sleep_and_clears_on_next_phase(self):
        console = terminal(width=32, height=6)
        with (
            patch.object(progress, "CONSOLE", console),
            patch.object(progress, "monotonic", return_value=20.0) as clock,
            progress.new_progress(33, "Demo"),
        ):
            display = progress._progress.get()
            progress.phase("Checking", "Next destination check", delay=8)
            self.assertIn("Next destination check in 8s", frame(display))
            clock.return_value = 26.4
            self.assertIn("Next destination check in 2s", frame(display))
            console.width = 25
            self.assertIn("2s  Next", frame(display))
            console.width = 32
            clock.return_value = 28.2
            self.assertIn("Next destination check now", frame(display))
            progress.phase("Round 2", "Selecting upload servers")
            screen = frame(display)
            self.assertIn("Selecting upload servers", screen)
            self.assertNotIn("Next destination check", screen)

    def test_waiting_for_server_and_bounded_activity(self):
        console = terminal()
        file = FileUpload.create(Path("video[1].mp4"), 100)
        with patch.object(progress, "CONSOLE", console), progress.new_progress(2, "Demo [01]", 4):
            display = progress._progress.get()
            with progress.new_upload(file.name, 100, "first.example") as hook:
                hook.advance(100)
                screen = frame(display)
                self.assertIn("video[1].mp4", screen)
                self.assertIn("first.example", screen)
                self.assertIn("Waiting", screen)
                self.assertIn("Accepted 0", screen)
                self.assertIn("Skipped 4", screen)
            progress.pending(file, deferred=True)
            progress.phase("Round 2")
            file.uuid = "new-attempt"
            progress.pending(file, deferred=False)
            self.assertIn("Pending 1", frame(display))
            progress.resolved(file, True)
            progress.resolved(file, True)
            progress.note("Switch", "first.example -> second.example")
            progress.note("Cooldown", "first.example")
            screen = frame(display)
            self.assertIn("Round 2", screen)
            self.assertIn("1/2", screen)
            self.assertIn("Pending 0", screen)
            self.assertIn("Accepted 1", screen)
            self.assertIn("Deferred", screen)
            for i in range(15):
                progress.note("Accepted", f"photo-{i}.jpg")
            history = frame(display)
            self.assertIn("photo-14.jpg", history)
            self.assertNotIn("Deferred", history)
            self.assertNotIn("photo-0.jpg", history)
            self.assertIn("Switch", screen)
            self.assertNotIn("Waiting", screen)
        self.assertIsNone(progress._progress.get())

    def test_large_panels_share_the_screen_and_stay_in_place_during_recovery(self):
        console = terminal(120, 30)
        file = FileUpload.create(Path("pending.jpg"), 100)
        with patch.object(progress, "CONSOLE", console), progress.new_progress(33, "Demo"):
            display = progress._progress.get()
            progress.pending(file, deferred=False)
            progress.note("Pending", "pending.jpg  /  HTTP 502 on first.test")
            progress.note("Switch", "first.example -> second.example  /  HTTP 502")
            with (
                progress.new_upload("first.mp4", 100, "first.test") as first,
                progress.new_upload("second.mp4", 100, "second.test") as second,
            ):
                first.advance(25)
                second.advance(50)
                progress.phase("Round 2", "Retrying 2 pending files")
                for width, height in [(120, 30), (80, 20), (100, 40)]:
                    console.width, console.height = width, height
                    screen = frame(display)
                    self.assertEqual(len(screen.splitlines()), height - 2)
                    self.assertRegex(screen, "Active transfers.*Recent activity")
                    self.assertIn("first.example", screen)
                    self.assertIn("second.example", screen)
                    self.assertIn("first.mp4", screen)
                    self.assertIn("25.00%", screen)
                    self.assertIn("second.mp4", screen)
                    self.assertIn("50.00%", screen)
                    self.assertIn("Retrying 2 pending files", screen)
            progress.phase("Checking", "Next destination check", delay=8)
            checking = frame(display)
            self.assertEqual(len(checking.splitlines()), len(screen.splitlines()))
            self.assertIn("Next destination check in 8s", checking)
            self.assertIn("pending.jpg", checking)
            self.assertTrue(any("pending.jpg" in row[:56] for row in checking.splitlines()))
            self.assertNotIn("first.mp4", checking)
            console.width = 79
            self.assertNotIn("Recent activity", frame(display))
            self.assertIn("Next destination check", frame(display))

    def test_resize_and_cancel_restore_the_terminal(self):
        console = terminal()
        with patch.object(progress, "CONSOLE", console), self.assertRaises(asyncio.CancelledError):
            with progress.new_progress(40, "album[red]" * 30, 10):
                display = progress._progress.get()
                for i in range(20):
                    display.add_task(f"海 [blue] {i}" + "x" * 200, total=100, server="n51.scdn.st")
                progress.note("Retry", "long\nname\t[bold]" * 20)
                for width, height in [(110, 25), (80, 18), (55, 14), (40, 12), (36, 9), (32, 6)]:
                    console.width = width
                    console.height = height
                    with self.subTest(width=width):
                        screen = frame(display)
                        self.assertLessEqual(len(screen.splitlines()), height)
                        self.assertIn("海", screen)
                        if width >= 80:
                            self.assertIn("hidden", screen)
                            self.assertIn("[blue]", screen)
                raise asyncio.CancelledError
        self.assertIsNone(progress._progress.get())
        self.assertFalse(display.live.is_started)

    def test_small_legacy_console_shows_recovery_without_transfers(self):
        console = Console(
            file=StringIO(),
            width=32,
            height=6,
            force_terminal=True,
            legacy_windows=True,
            _environ={"TERM": "xterm"},
            color_system=None,
        )
        file = FileUpload.create(Path("test.jpg"), 100)
        with patch.object(progress, "CONSOLE", console), progress.new_progress(2):
            display = progress._progress.get()
            progress.pending(file, deferred=True)
            progress.phase("Checking")
            self.assertIn("Checking  1 pending", frame(display))
            progress.phase("Round 2")
            self.assertIn("Round 2", frame(display))
            progress.resolved(file, True)
        self.assertIn("Recovered 1", console.file.getvalue())


class DashboardIntegrationTests(unittest.IsolatedAsyncioTestCase):
    async def run_batch(self, *, interactive, count=3, fail=False, defer=False, gateway=False):
        folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        console = terminal(interactive=interactive)
        files = tuple(FileUpload.create(Path(f"photo-{i}.jpg"), 10) for i in range(count))
        rows = []

        async def send(api, upload, server, *, on_progress):
            on_progress(upload.size)
            progress._progress.get().refresh()
            if gateway and upload in files[-3:] and server == first:
                raise FileUploadError(upload) from ClientResponseError(None, (), status=502)
            if fail and upload is files[-1]:
                return UploadResponse(success=False)
            rows.append(
                ListedUpload(
                    id=len(rows) + 1, albumid=42, size=10, slug=upload.name, original=upload.name
                )
            )
            return UploadResponse(
                files=[FileResponse(name=upload.name, url=f"https://example.test/f/{upload.name}")]
            )

        first = URL("https://first.example/api/")
        servers = [first] * count
        if defer:
            servers[-1] = None
            servers.append(URL("https://second.example/api/"))
        if gateway:
            servers.extend(URL(f"https://n{i}.example/api/") for i in (38, 51, 45))
        with (
            patch.object(Path, "cwd", return_value=folder),
            patch("bunkr.__main__.cache_directory", return_value=folder / "cooldown"),
            patch("bunkr.logger.CONSOLE", console),
            patch("bunkr.__main__.CONSOLE", console),
            patch.object(progress, "CONSOLE", console),
            patch.object(BunkrAPI, "connect"),
            patch.object(
                BunkrAPI, "check", return_value=SimpleNamespace(chunkSize=SimpleNamespace(max=100))
            ),
            patch.object(BunkrUploader, "_prepare_uploads", return_value=files),
            patch.object(BunkrUploader, "_get_album_id", return_value=42),
            patch.object(
                BunkrUploader,
                "_request_upload_server",
                side_effect=servers,
            ),
            patch.object(BunkrAPI, "upload", send),
            patch.object(BunkrAPI, "list_uploads", side_effect=lambda _: rows.copy()),
        ):
            config = Config(token="test", album="Demo", delay=3, retries=5)
            if fail:
                with self.assertRaises(SystemExit) as raised:
                    await _upload(folder, False, config)
                self.assertEqual(raised.exception.code, 1)
            else:
                await _upload(folder, False, config)
        logs = folder / "bunkr_uploader_logs"
        (details,) = logs.glob("*.log")
        (results,) = logs.glob("*.results.jsonl")
        records = [json.loads(line) for line in results.read_text(encoding="utf8").splitlines()]
        self.assertEqual(len(records), count)
        self.assertEqual(len({r["file"]["name"] for r in records}), count)
        self.assertIn("server =", details.read_text(encoding="utf8"))
        self.assertIn("https://example.test/f/photo-0.jpg", details.read_text(encoding="utf8"))
        return console.file.getvalue()

    async def test_three_gateway_failures_show_checks_before_two_retry_groups(self):
        waits = []

        async def observe_sleep(seconds):
            screen = frame(progress._progress.get())
            waits.append((seconds, screen))

        with patch("bunkr.uploader.asyncio.sleep", observe_sleep):
            output = await self.run_batch(interactive=True, count=33, gateway=True)
        self.assertEqual([delay for delay, _ in waits], [3, 3, 4, 8, 8])
        for delay, screen in waits:
            self.assertIn("30/33", screen)
            self.assertIn("Pending 3", screen)
            self.assertNotIn("Upload Summary", screen)
            self.assertIn(f"in {delay:g}s", screen)
            self.assertNotIn("Retrying", screen)
        self.assertIn("Next destination check", waits[0][1])
        self.assertIn("Pre-upload check", waits[-1][1])
        self.assertIn("Retrying 2 pending files", output)
        self.assertIn("Retrying 1 pending file", output)
        self.assertIn("Recovered 3", output)
        self.assertIn("Present: 33/33", output)
        self.assertEqual(output.count("Upload Summary"), 1)
        summary = output.split("Upload Summary")[-1]
        self.assertRegex(summary, r"Uploaded +33\b")
        self.assertRegex(summary, r"Verified +33/33")
        self.assertRegex(summary, r"Total size +330 bytes")
        self.assertNotIn("Pending", summary)

    async def test_interactive_batch_keeps_links_in_logs(self):
        output = await self.run_batch(interactive=True)
        self.assertIn("BUNKR", output)
        self.assertIn("first.example", output)
        self.assertIn("Present: 3/3", output)
        self.assertIn(".results.jsonl", output)
        self.assertLess(output.index("Present: 3/3"), output.index("Upload Summary"))
        self.assertLess(output.index("Upload Summary"), output.index(".results.jsonl"))
        self.assertNotIn("server =", output)
        self.assertNotIn("success: True", output)

    async def test_deferred_file_keeps_first_round_totals_and_one_result(self):
        output = await self.run_batch(interactive=True, defer=True)
        self.assertIn("Round 2", output)
        self.assertIn("second.example", output)
        self.assertRegex(output, r"Accepted 2 +Pending 1")
        self.assertIn("Recovered 1", output)
        self.assertIn("Present: 3/3", output)

    async def test_failure_is_visible_and_sets_error_exit(self):
        output = await self.run_batch(interactive=True, fail=True)
        self.assertIn("photo-2.jpg: success: False", output)
        self.assertIn("Present: 2/2", output)
        summary = output.split("Upload Summary")[-1]
        self.assertRegex(summary, r"Failed +1\b")
        self.assertRegex(summary, r"Verified +2/2")
        self.assertRegex(summary, r"Total size +20 bytes")

    async def test_single_file_keeps_link(self):
        output = await self.run_batch(interactive=True, count=1)
        self.assertIn("https://example.test/f/photo-0.jpg", output)
        self.assertRegex(output, r"Verified +1/1")

    async def test_redirected_batch_keeps_plain_details(self):
        output = await self.run_batch(interactive=False)
        self.assertNotIn("BUNKR", output)
        self.assertNotIn("Upload Summary", output)
        self.assertNotIn("\x1b", output)
        self.assertEqual(output.count("server ="), 3)
        self.assertEqual(output.count("success: True"), 3)
