import tempfile
import unittest
from io import StringIO
from pathlib import Path
from unittest.mock import AsyncMock, patch

from rich.console import Console
from rich.progress import Progress
from yarl import URL

from bunkr import progress
from bunkr.api import BunkrAPI
from bunkr.api.upload import FileUpload


class ProgressTests(unittest.TestCase):
    def test_speed_is_hidden_for_short_writes_and_while_waiting_for_confirmation(self):
        clock = 0.0
        uploads = Progress(get_time=lambda: clock)
        task_id = uploads.add_task("photo.jpg", total=1000)
        status = progress.UploadSpeedColumn()
        task = uploads.tasks[0]
        clock = 0.001
        uploads.advance(task_id, 250)
        self.assertEqual(status.render(task).plain, "?")
        clock = 1.0
        uploads.advance(task_id, 250)
        self.assertIn("/s", status.render(task).plain)
        uploads.advance(task_id, 500)
        self.assertEqual(status.render(task).plain, "?")

    @patch.dict("os.environ", TERM="xterm")
    def test_only_active_files_render_during_upload(self):
        output = StringIO()
        console = Console(file=output, force_terminal=True, color_system=None, width=80)
        with patch.object(progress, "CONSOLE", console), progress.new_progress():
            with progress.new_upload("photo[1].jpg", 100) as hook:
                hook.advance(25)
                progress._progress.get().refresh()
                screen = output.getvalue()
                self.assertNotIn("Files processed", screen)
                self.assertIn("photo[1].jpg", screen)
                self.assertIn("25.00%", screen)

    def test_redirected_output_has_no_progress_bars(self):
        output = StringIO()
        console = Console(file=output, force_terminal=False)
        with patch.object(progress, "CONSOLE", console), progress.new_progress():
            with progress.new_upload("photo.jpg", 100) as hook:
                hook.advance(25)
                console.print("status")
        self.assertEqual(output.getvalue().strip(), "status")


class UploadProgressTests(unittest.IsolatedAsyncioTestCase):
    async def test_direct_upload_reports_only_file_bytes_as_they_are_written(self):
        data = b"x" * (128 * 1024 + 1)
        updates = []
        writer = AsyncMock()

        async def send(_api, _url, *, form, headers):
            body = form()
            await body.write(writer)
            return {
                "success": True,
                "files": [{"name": "sample.jpg", "url": "https://example.test/f/ok"}],
            }

        with tempfile.TemporaryDirectory() as tmp, patch.object(BunkrAPI, "_request_json", send):
            path = Path(tmp) / "photo.jpg"
            path.write_bytes(data)
            await BunkrAPI().upload(
                FileUpload.create(path),
                URL("https://example.test/api/"),
                on_progress=updates.append,
            )
        self.assertGreater(len(updates), 1)
        self.assertEqual(sum(updates), len(data))
        self.assertIn(data, b"".join(call.args[0] for call in writer.write.await_args_list))
