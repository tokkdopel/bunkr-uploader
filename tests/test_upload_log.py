import asyncio
import logging
import tempfile
import unittest
from io import StringIO
from pathlib import Path
from unittest.mock import patch

from rich.console import Console

from bunkr.logger import UPLOAD_DETAIL, setup_logger


class UploadLogTests(unittest.IsolatedAsyncioTestCase):
    async def test_interrupted_batch_drains_slow_writes_before_exit(self):
        real_thread = asyncio.to_thread

        async def slow_write(fn, *args):
            await asyncio.sleep(0.02)
            return await real_thread(fn, *args)

        for error in (SystemExit(1), asyncio.CancelledError()):
            with (
                self.subTest(error=type(error).__name__),
                tempfile.TemporaryDirectory() as tmp,
                patch.object(Path, "cwd", return_value=Path(tmp)),
                patch("bunkr.logger.asyncio.to_thread", slow_write),
            ):
                with self.assertRaises(type(error)) as caught:
                    async with setup_logger() as write_result:
                        write_result('{"id":1}')
                        write_result('{"id":2}')
                        raise error
                self.assertIs(caught.exception, error)
                (log,) = (Path(tmp) / "bunkr_uploader_logs").glob("*.results.jsonl")
                self.assertEqual(
                    log.read_text(encoding="utf8").splitlines(), ['{"id":1}', '{"id":2}']
                )

    @patch.dict("os.environ", TERM="xterm")
    async def test_interactive_console_keeps_failures_and_saves_retry_details(self):
        output = StringIO()
        console = Console(file=output, force_terminal=True, color_system=None)
        logger = logging.Logger("test")
        with (
            tempfile.TemporaryDirectory() as tmp,
            patch.object(Path, "cwd", return_value=Path(tmp)),
            patch("bunkr.logger.CONSOLE", console),
            patch("bunkr.logger.logging.getLogger", return_value=logger),
        ):
            async with setup_logger() as write_result:
                logger.info("server = %r", "example.test")
                logger.info("sample.jpg: success: True, url: https://example.test/f/sample")
                logger.error("Retrying HTTP 502", extra=UPLOAD_DETAIL)
                logger.error("Upload failed for sample.jpg")
                write_result('{"success": false}')
            (log,) = (Path(tmp) / "bunkr_uploader_logs").glob("*.log")
            details = log.read_text(encoding="utf8")
            self.assertIn("server =", details)
            self.assertIn("Retrying HTTP 502", details)
            self.assertIn("server =", output.getvalue())
            self.assertIn("https://example.test/f/sample", output.getvalue())
            self.assertNotIn("Retrying HTTP 502", output.getvalue())
            self.assertIn("Upload failed for sample.jpg", output.getvalue())
            self.assertNotIn(".results.jsonl", output.getvalue())
            self.assertFalse(logger.handlers)

    async def test_concurrent_results_are_written_once(self):
        asyncio.get_running_loop().set_debug(False)
        records = [f'{{"id":{i}}}' for i in range(100)]
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            with (
                patch.object(Path, "cwd", return_value=folder),
                patch("bunkr.logger.logging.getLogger", return_value=logging.Logger("test")),
            ):
                async with setup_logger() as write_result:
                    for record in records:
                        write_result(record)

            (log,) = (folder / "bunkr_uploader_logs").glob("*.results.jsonl")
            self.assertCountEqual(log.read_text(encoding="utf-8").splitlines(), records)
