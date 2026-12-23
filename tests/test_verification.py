import tempfile
import unittest
from contextlib import nullcontext
from pathlib import Path
from unittest.mock import AsyncMock, call, patch

from bunkr.__main__ import _upload
from bunkr.api import BunkrAPI
from bunkr.api.responses import FileResponse, ListedUpload, UploadResponse
from bunkr.api.upload import FileUpload
from bunkr.config import Config
from bunkr.uploader import BunkrUploader, FileUploadResult, _get_files
from bunkr.verification import check_uploads, missing_uploads, verify_uploads


def accepted(index):
    upload = FileUpload.create(Path(f"photo ({index}).jpg"), 100)
    upload.album_id = "42"
    response = FileResponse(name=f"stored{index}.jpg", url=f"https://example.test/f/{index}")
    return FileUploadResult(upload, UploadResponse(files=[response]))


def listed(index):
    return ListedUpload(id=index, albumid=42, slug=str(index), size=100)


class VerificationTests(unittest.IsolatedAsyncioTestCase):
    async def test_existing_file_confirmed_by_returned_url_despite_renaming(self):
        api = AsyncMock(spec=BunkrAPI)
        existing = listed(1)
        existing.original = "previous.jpeg"
        unrelated = listed(3)
        unrelated.original = accepted(2).file.name
        api.list_uploads.return_value = [existing, listed(2), unrelated]
        report = await check_uploads(api, [accepted(1), accepted(2)], initial_ids={1, 3})
        self.assertTrue(report.ok)
        self.assertEqual((report.present, report.reused, report.verified_bytes), (2, 1, 200))
        api.list_uploads.assert_awaited_once_with("42")

    def test_existing_file_needs_unique_returned_link_in_same_album(self):
        item = accepted(1)
        row = listed(1)
        row.original = item.file.name
        for changes in ({"slug": None}, {"slug": "other"}, {"albumid": 43}):
            with self.subTest(changes=changes):
                other = row.model_copy(update=changes)
                self.assertEqual(missing_uploads([item], [other], initial_ids={1}), [item])
        collision = row.model_copy(update={"id": 2})
        self.assertEqual(missing_uploads([item], [row, collision], initial_ids={1}), [item])
        another = accepted(1)
        self.assertEqual(missing_uploads([item, another], [row], initial_ids={1}), [another])
        for link in ("https://example.test/f/nested/1", "http://example.test/f/1", None):
            item.result.files[0] = FileResponse(name="same.jpg", url=link)
            self.assertEqual(missing_uploads([item], [row], initial_ids={1}), [item])
        item.result.files[0] = FileResponse(name="same.jpg", url=None, recovered_id=1)
        self.assertEqual(missing_uploads([item], [row], initial_ids={1}), [item])

    @patch("bunkr.verification.asyncio.sleep")
    async def test_reused_url_with_wrong_size_blocks_retry_and_verification(self, _sleep):
        item = accepted(1)
        row = listed(1)
        row.size += 1
        api = AsyncMock(spec=BunkrAPI)
        api.list_uploads.return_value = [row]
        self.assertEqual(missing_uploads([item], [row], initial_ids={1}), [item])
        report = await check_uploads(api, [item], initial_ids={1})
        self.assertFalse(report.ok)
        self.assertEqual((report.reused, report.mismatches, report.verified_bytes), (0, 1, 0))

    @patch("bunkr.verification.asyncio.sleep")
    async def test_cli_verifies_after_printing_links_and_exits_on_missing(self, _sleep):
        item = accepted(1)
        with (
            patch("bunkr.__main__.setup_logger", return_value=nullcontext(None)),
            patch.object(BunkrAPI, "connect"),
            patch.object(BunkrUploader, "upload", return_value=[item]),
            patch.object(BunkrAPI, "list_uploads", return_value=[]) as listing,
            self.assertLogs("bunkr", "INFO") as logs,
            self.assertRaises(SystemExit) as exit_status,
        ):
            await _upload(Path(), False, Config(token="test", album="example"))
        self.assertEqual(exit_status.exception.code, 1)
        listing.assert_awaited_with("42")
        self.assertIn("success: True, url: https://example.test/f/1", logs.output[0])
        self.assertIn("Present: 0/1 | Missing: 1", logs.output[-1])

    @patch("bunkr.verification.asyncio.sleep")
    async def test_cli_reports_wrong_size_separately_and_exits_without_resending(self, sleep):
        results = [accepted(i) for i in range(11)]
        remote = [listed(i) for i in range(11)]
        results[-1].file.size = 147_060_912
        remote[-1].size = 242_060_912
        with (
            patch("bunkr.__main__.setup_logger", return_value=nullcontext(None)),
            patch.object(BunkrAPI, "connect"),
            patch.object(BunkrUploader, "upload", return_value=results) as send,
            patch.object(BunkrAPI, "list_uploads", return_value=remote) as listing,
            self.assertLogs("bunkr", "INFO") as logs,
            self.assertRaises(SystemExit) as exit_status,
        ):
            await _upload(Path(), False, Config(token="test", album="example"))
        self.assertEqual(exit_status.exception.code, 1)
        send.assert_awaited_once()
        sleep.assert_awaited_once_with(1)
        self.assertEqual(listing.await_args_list, [call("42")] * 2)
        self.assertIn("Size mismatch in album 42: photo (10).jpg", logs.output[-2])
        self.assertIn("Local: 147060912 bytes | Remote: 242060912 bytes", logs.output[-2])
        self.assertIn("Present: 10/11 | Missing: 0 | Size mismatch: 1", logs.output[-1])
        self.assertNotIn("Missing from", "\n".join(logs.output))
        self.assertEqual(missing_uploads(results, remote), [results[-1]])

    @patch("bunkr.verification.asyncio.sleep")
    async def test_recovered_id_size_mismatch_and_missing_slug_count_separately(self, _sleep):
        recovered, absent = accepted(1), accepted(2)
        recovered.result.files[0] = FileResponse(name="stored1.jpg", url=None, recovered_id=1)
        row = listed(1)
        row.slug = None
        row.size = 50
        other = listed(3)
        other.original = absent.file.name
        other.size = 50
        api = AsyncMock(spec=BunkrAPI)
        api.list_uploads.return_value = [row, other]
        with self.assertLogs("bunkr.verification", "INFO") as logs:
            self.assertFalse(await verify_uploads(api, [recovered, absent], initial_ids=set()))
        self.assertIn("Missing from album 42: photo (2).jpg", logs.output[0])
        self.assertIn("Size mismatch in album 42: photo (1).jpg", logs.output[1])
        self.assertIn("Present: 0/2 | Missing: 1 | Size mismatch: 1", logs.output[-1])

    @patch("bunkr.verification.asyncio.sleep")
    async def test_transient_size_difference_clears_on_second_listing(self, sleep):
        row = listed(1)
        row.size = 0
        api = AsyncMock(spec=BunkrAPI)
        api.list_uploads.side_effect = [[row], [listed(1)]]
        with self.assertLogs("bunkr.verification", "INFO") as logs:
            self.assertTrue(await verify_uploads(api, [accepted(1)]))
        sleep.assert_awaited_once_with(1)
        self.assertEqual(len(logs.output), 1)
        self.assertTrue(logs.output[0].endswith("Present: 1/1 | Missing: 0"))

    @patch("bunkr.verification.asyncio.sleep")
    async def test_name_fallback_cannot_hide_recovered_id_size_mismatch(self, _sleep):
        first, recovered = accepted(1), accepted(2)
        recovered.result.files[0] = FileResponse(name="stored2.jpg", url=None, recovered_id=2)
        recovered.file.size = 200
        row = listed(2)
        row.slug = None
        row.original = first.file.name
        api = AsyncMock(spec=BunkrAPI)
        api.list_uploads.return_value = [row]
        with self.assertLogs("bunkr.verification", "INFO") as logs:
            self.assertFalse(await verify_uploads(api, [first, recovered], initial_ids=set()))
        self.assertIn("Missing from album 42: photo (1).jpg", logs.output[0])
        self.assertIn("Size mismatch in album 42: photo (2).jpg", logs.output[1])
        self.assertIn("Present: 0/2 | Missing: 1 | Size mismatch: 1", logs.output[-1])

    async def test_multiple_pages_with_correct_filter(self):
        results = [accepted(i) for i in range(56)]
        rows = [listed(i).model_dump() for i in range(56)]
        request = AsyncMock(side_effect=[{"files": rows[:50]}, rows[50:]])
        with patch.object(BunkrAPI, "_request_json", request):
            self.assertTrue(await verify_uploads(BunkrAPI(), results))
        self.assertEqual(
            request.await_args_list,
            [call(f"uploads/{i}", headers={"Filters": "albumid:42"}) for i in range(2)],
        )

    @patch("bunkr.verification.asyncio.sleep")
    async def test_missing_eight_are_named_without_reuploading(self, sleep):
        results = [accepted(i) for i in range(56)]
        remote = [listed(i) for i in range(48)]
        api = AsyncMock(spec=BunkrAPI)
        api.list_uploads.return_value = remote
        with self.assertLogs("bunkr.verification", "INFO") as logs:
            self.assertFalse(await verify_uploads(api, results))
        self.assertEqual(api.list_uploads.await_count, 2)
        sleep.assert_awaited_once()
        api.upload.assert_not_called()
        self.assertEqual(len(logs.output), 9)
        for i, line in enumerate(logs.output[:-1], 48):
            self.assertIn(f"photo ({i}).jpg", line)
        self.assertIn("Present: 48/56 | Missing: 8", logs.output[-1])
        self.assertTrue(all(item.result.success for item in results))

    @patch("bunkr.verification.asyncio.sleep")
    async def test_eventual_visibility_and_failed_upload(self, _sleep):
        api = AsyncMock(spec=BunkrAPI)
        api.list_uploads.side_effect = [[], [listed(1)]]
        failed = accepted(2)
        failed.result.success = False
        self.assertTrue(await verify_uploads(api, [failed]))
        api.list_uploads.assert_not_awaited()
        with self.assertLogs("bunkr.verification", "INFO") as logs:
            self.assertTrue(await verify_uploads(api, [accepted(1), failed]))
        self.assertIn("Present: 1/1 | Missing: 0", logs.output[-1])

    async def test_unassigned_upload(self):
        item = accepted(1)
        item.file.album_id = None
        row = listed(1).model_dump()
        row["albumid"] = None
        with patch.object(BunkrAPI, "_request_json", return_value={"files": [row]}) as request:
            self.assertTrue(await verify_uploads(BunkrAPI(), [item]))
        request.assert_awaited_once_with("uploads/0", headers={"Filters": "albumid:-"})

    @patch("bunkr.verification.asyncio.sleep")
    async def test_incomplete_list_is_not_reported_as_missing(self, _sleep):
        page = [listed(i).model_dump() for i in range(50)]
        for last_page in (TimeoutError(), page, {"success": False}, [{"id": 1}]):
            with (
                self.subTest(last_page=type(last_page)),
                patch.object(BunkrAPI, "_request_json", side_effect=[page, last_page] * 2),
                self.assertLogs("bunkr.verification", "WARNING") as logs,
            ):
                self.assertFalse(await verify_uploads(BunkrAPI(), [accepted(51)]))
                self.assertEqual(len(logs.output), 1)
                self.assertIn("Verification incomplete", logs.output[0])

    async def test_unexpected_album_is_rejected(self):
        with patch.object(BunkrAPI, "_request_json", return_value=[listed(1).model_dump()]):
            with self.assertRaises(ValueError):
                await BunkrAPI().list_uploads("123")

    def test_match_decoded_name_and_size_without_reusing_entries(self):
        file = listed(1)
        file.slug = None
        file.original = "photo%20%281%29.jpg"
        a, b = accepted(1), accepted(1)
        self.assertEqual(missing_uploads([a, b], [file]), [b])
        file.size += 1
        self.assertEqual(missing_uploads([a], [file]), [a])
        file.size -= 1
        file.slug = "other"
        self.assertEqual(missing_uploads([a], [file]), [a])

    def test_directory_scan_excludes_rob_log(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            photo = folder / "test.jpg"
            photo.touch()
            (folder / "uploaded_bunkr.log").touch()
            self.assertEqual(_get_files(folder, recurse=False), [photo])
