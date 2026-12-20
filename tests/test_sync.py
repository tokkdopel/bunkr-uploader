import hashlib
import tempfile
import unittest
from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, call, patch

from pydantic import ByteSize

from bunkr.__main__ import _upload
from bunkr.api import BunkrAPI
from bunkr.api.errors import UploadSyncError
from bunkr.api.responses import FileResponse, ListedUpload, UploadResponse
from bunkr.api.upload import FileUpload
from bunkr.config import Config
from bunkr.uploader import BunkrUploader
from bunkr.verification import deduplicate_uploads, pending_uploads


def entry(index, name, size=12, album=42):
    return ListedUpload(id=index, albumid=album, original=name, size=size, slug=f"file{index}")


class SyncTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.config = Config(token="test", album="Photos", delay=0)
        self.saved = []
        self.client = BunkrUploader(self.config, upload_callback=self.saved.append)
        self.folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.files = []
        for i in range(3):
            path = self.folder / f"photo {i}.jpg"
            path.write_bytes(bytes([i]) * 12)
            self.files.append(FileUpload.create(path))
        self.enterContext(patch.object(BunkrUploader, "_get_album_id", return_value=42))
        self.prepare = self.enterContext(
            patch.object(BunkrUploader, "_prepare_uploads", return_value=tuple(self.files))
        )
        self.node = self.enterContext(patch.object(BunkrUploader, "_request_upload_server"))
        self.send = self.enterContext(
            patch.object(
                BunkrUploader,
                "_upload",
                return_value=UploadResponse(
                    files=[FileResponse(name="stored.jpg", url="https://example.test/f/file2")]
                ),
            )
        )

    async def test_resume_uses_remote_pages_and_verifies_only_new_uploads(self):
        remote = [entry(0, "photo%200.jpg"), *(entry(i, f"extra{i}.jpg") for i in range(3, 52))]
        more = [entry(1, "photo 1.jpg")]
        pages = [remote, more, remote, [*more, entry(2, "photo 2.jpg")]]
        request = AsyncMock(
            side_effect=[{"files": [f.model_dump() for f in page]} for page in pages]
        )
        with (
            patch.object(BunkrAPI, "_request_json", request),
            self.assertLogs("bunkr", "INFO") as logs,
        ):
            results = await self.client.upload(Path())
            self.assertTrue(await self.client.verify(results))
        self.assertEqual([r.file for r in results], self.files[2:])
        self.assertEqual(self.saved, results)
        self.node.assert_awaited_once()
        self.send.assert_awaited_once_with(self.files[2], self.node.return_value)
        self.assertEqual(
            request.await_args_list,
            [call(f"uploads/{page}", headers={"Filters": "albumid:42"}) for page in (0, 1, 0, 1)],
        )
        self.assertIn("Skipped: 2 | To upload: 1", "\n".join(logs.output))
        self.assertIn("Present: 1/1", logs.output[-1])

    async def test_all_present_then_remote_deletion(self):
        remote = [entry(i, file.name) for i, file in enumerate(self.files)]
        with patch.object(BunkrAPI, "list_uploads", side_effect=[remote, remote[:2]]) as listing:
            with self.assertLogs("bunkr", "INFO") as logs:
                self.assertEqual(await self.client.upload(Path()), [])
            self.assertIn("Skipped: 3 | To upload: 0", logs.output[-1])
            self.node.assert_not_awaited()
            self.send.assert_not_awaited()
            self.assertEqual(self.saved, [])
            results = await self.client.upload(Path())
        self.assertEqual(listing.await_count, 2)
        self.assertEqual([r.file for r in results], self.files[2:])

    async def test_changed_size_or_different_name_is_uploaded(self):
        remote = [entry(1, "photo 0.jpg", size=11), entry(2, "other.jpg")]
        remote.append(ListedUpload(id=3, albumid=42, name="photo 1.jpg", size=12))
        with patch.object(BunkrAPI, "list_uploads", return_value=remote):
            results = await self.client.upload(Path())
        self.assertEqual([r.file for r in results], [self.files[0], self.files[2]])

    async def test_unassigned_does_not_consult_other_albums(self):
        self.config.album = None
        rows = [entry(1, self.files[0].name, album=None).model_dump()]
        with patch.object(BunkrAPI, "_request_json", return_value=rows) as request:
            results = await self.client.upload(Path())
        request.assert_awaited_once_with("uploads/0", headers={"Filters": "albumid:-"})
        self.assertEqual([r.file for r in results], self.files[1:])

    async def test_partial_homonyms_stop_before_writing_in_either_order(self):
        nested = self.folder / "nested" / self.files[0].name
        nested.parent.mkdir()
        nested.write_bytes(b"y" * 12)
        self.files[1] = FileUpload.create(nested)
        with patch.object(BunkrAPI, "list_uploads", return_value=[entry(1, "photo 0.jpg")]):
            for order in (self.files, self.files[::-1]):
                self.prepare.return_value = tuple(order)
                with self.assertRaisesRegex(UploadSyncError, "same name and size"):
                    await self.client.upload(Path(), recurse=True)
        self.node.assert_not_awaited()
        self.send.assert_not_awaited()

    async def test_identical_homonyms_resume_and_send_only_other_file(self):
        nested = self.folder / "nested" / self.files[0].name
        nested.parent.mkdir()
        nested.write_bytes(self.files[0].path.read_bytes())
        self.files[1] = FileUpload.create(nested)
        self.prepare.return_value = tuple(self.files)
        with patch.object(BunkrAPI, "list_uploads", return_value=[entry(1, "photo 0.jpg")]):
            results = await self.client.upload(Path(), recurse=True)
        self.assertEqual([r.file for r in results], [self.files[2]])

    async def test_partial_homonyms_with_unreadable_copy_stop(self):
        self.files[1] = FileUpload.create(self.folder / "missing" / self.files[0].name, 12)
        self.prepare.return_value = tuple(self.files)
        with (
            patch.object(BunkrAPI, "list_uploads", return_value=[entry(1, "photo 0.jpg")]),
            self.assertLogs("bunkr.verification", "WARNING"),
            self.assertRaisesRegex(UploadSyncError, "same name and size"),
        ):
            await self.client.upload(Path(), recurse=True)
        self.send.assert_not_awaited()

    async def test_ambiguous_encoded_name_on_resume_does_not_choose_a_copy(self):
        literal = self.folder / "photo%200.jpg"
        literal.write_bytes(b"x" * 12)
        self.prepare.return_value = (self.files[0], FileUpload.create(literal))
        with (
            patch.object(BunkrAPI, "list_uploads", return_value=[entry(1, literal.name)]),
            self.assertRaisesRegex(UploadSyncError, "same name and size"),
        ):
            await self.client.upload(Path())
        self.node.assert_not_awaited()
        self.send.assert_not_awaited()

    async def test_duplicate_sent_once_then_skipped_on_resume(self):
        first, copy, distinct = self.files
        copy.path.write_bytes(first.path.read_bytes())
        remote = [entry(0, first.name), entry(2, distinct.name)]
        with (
            patch.object(BunkrAPI, "list_uploads", side_effect=[[], remote, remote]),
            self.assertLogs("bunkr", "INFO") as logs,
        ):
            self.send.side_effect = [
                UploadResponse(
                    files=[FileResponse(name=f.name, url=f"https://example.test/f/file{i}")]
                )
                for i, f in ((0, first), (2, distinct))
            ]
            results = await self.client.upload(self.folder)
            self.assertTrue(await self.client.verify(results))
            self.assertEqual(await self.client.upload(self.folder), [])
        self.assertEqual([r.file for r in results], [first, distinct])
        self.assertCountEqual(self.saved, results)
        self.assertEqual(self.node.await_count, 2)
        self.assertEqual(self.send.await_count, 2)
        self.assertIn("Skipped: 1 | To upload: 2 | Local duplicates: 1", logs.output[0])
        self.assertIn("Present: 2/2 | Missing: 0", logs.output[-2])
        self.assertIn("Skipped: 3 | To upload: 0 | Local duplicates: 1", logs.output[-1])

    async def test_existing_copy_takes_priority_over_earlier_pending_name(self):
        first, distinct, last = self.files
        last.path.write_bytes(first.path.read_bytes())
        with patch.object(BunkrAPI, "list_uploads", return_value=[entry(2, last.name)]):
            results = await self.client.upload(self.folder)
        self.assertEqual([r.file for r in results], [distinct])
        self.node.assert_awaited_once()

    async def test_failed_second_page_never_starts_uploads(self):
        page = {"files": [entry(i, f"other{i}.jpg").model_dump() for i in range(50)]}
        with (
            patch("bunkr.__main__.setup_logger", return_value=nullcontext(self.saved.append)),
            patch.object(BunkrAPI, "connect"),
            patch.object(BunkrAPI, "_request_json", side_effect=[page, TimeoutError()] * 2),
            self.assertLogs("bunkr", "ERROR") as logs,
            self.assertRaises(SystemExit) as exit_status,
        ):
            await _upload(Path(), False, self.config)
        self.assertEqual(exit_status.exception.code, 1)
        self.assertIn("No files sent", logs.output[-1])
        self.node.assert_not_awaited()
        self.send.assert_not_awaited()
        self.assertEqual(self.saved, [])

    async def test_transient_listing_failure_retries_read(self):
        with patch.object(BunkrAPI, "list_uploads", side_effect=[TimeoutError(), []]) as listing:
            results = await self.client.upload(Path())
        self.assertEqual(listing.await_count, 2)
        self.assertEqual([r.file for r in results], self.files)


class SyncFileTests(unittest.IsolatedAsyncioTestCase):
    def test_only_hash_repeated_sizes_with_pending_files(self):
        with tempfile.TemporaryDirectory() as folder:
            files = []
            for i, data in enumerate((b"", b"", b"a", b"bc", b"de")):
                path = Path(folder) / str(i)
                path.write_bytes(data)
                files.append(FileUpload.create(path))
            with patch("hashlib.file_digest", wraps=hashlib.file_digest) as digest:
                pending = deduplicate_uploads(tuple(files), files[:3])
                self.assertEqual(pending, [files[0], files[2]])
                self.assertEqual(digest.call_count, 2)

    def test_read_failure_keeps_candidate_in_queue(self):
        with tempfile.TemporaryDirectory() as folder:
            first = Path(folder) / "first.jpg"
            first.write_bytes(b"abc")
            files = (FileUpload.create(first), FileUpload.create(Path(folder) / "missing.jpg", 3))
            with self.assertLogs("bunkr.verification", "WARNING"):
                self.assertEqual(deduplicate_uploads(files, list(files)), list(files))

    def test_matching_prefers_literal_names_and_handles_truncated_names(self):
        literal = FileUpload.create(Path("photo%201.jpg"), 12)
        spaced = FileUpload.create(Path("photo 1.jpg"), 12)
        long_name = FileUpload.create(Path("x" * 245 + ".jpg"), 12)
        remote = [entry(1, literal.name), entry(2, long_name.upload_name)]
        self.assertEqual(pending_uploads((spaced, literal, long_name), remote), [spaced])

    async def test_resume_after_moving_directory_without_local_history(self):
        info = SimpleNamespace(
            stripTags=SimpleNamespace(blacklistExtensions=[]), maxSize=ByteSize(1024)
        )
        remote = [entry(1, "done.jpg"), entry(2, "remote only.jpg")]
        with (
            tempfile.TemporaryDirectory() as tmp,
            patch.object(BunkrAPI, "check", return_value=info),
            patch.object(BunkrUploader, "_get_album_id", return_value=42),
            patch.object(BunkrAPI, "list_uploads", return_value=remote),
            patch.object(BunkrUploader, "_request_upload_server") as node,
            patch.object(BunkrUploader, "_upload", return_value=UploadResponse()) as send,
        ):
            folder = Path(tmp) / "source"
            logs = folder / "bunkr_uploader_logs"
            logs.mkdir(parents=True)
            (logs / "old.log").write_text("old run")
            (logs / "old.results.jsonl").write_text("invalid JSON")
            (folder / "uploaded_bunkr.log").write_text("new.jpg\n")
            for name in ("done.jpg", "new.jpg"):
                (folder / name).write_bytes(name[0].encode() * 12)
            client = BunkrUploader(Config(token="test", album="Photos"))
            results = await client.upload(folder, recurse=True)
            self.assertEqual([r.file.name for r in results], ["new.jpg"])
            self.assertFalse((folder / "remote only.jpg").exists())

            remote.append(entry(3, "new.jpg"))
            moved = Path(tmp) / "moved"
            moved.mkdir()
            for name in ("done.jpg", "new.jpg"):
                (folder / name).rename(moved / name)
            self.assertEqual(await client.upload(moved, recurse=True), [])
            node.assert_awaited_once()
            send.assert_awaited_once()
