import tempfile
import unittest
from contextlib import chdir
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import call, patch

from cyclopts.exceptions import ValidationError
from pydantic import ByteSize
from yarl import URL

from bunkr import progress
from bunkr.__main__ import app
from bunkr.api import BunkrAPI
from bunkr.api.errors import UploadSyncError
from bunkr.uploader import BunkrUploader


def parse(*args):
    _, bound, _ = app.parse_args(
        ["upload", "-t", "test", *args], exit_on_error=False, print_error=False
    )
    return bound.arguments


class AutoAlbumTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.folder = Path(self.enterContext(tempfile.TemporaryDirectory())) / "São Paulo 2026"
        self.folder.mkdir()
        info = SimpleNamespace(
            maxSize=ByteSize(100),
            stripTags=SimpleNamespace(blacklistExtensions=[]),
            chunkSize=SimpleNamespace(max=10),
        )
        self.enterContext(patch.object(BunkrAPI, "check", return_value=info))
        self.request = self.enterContext(patch.object(BunkrAPI, "_request_json"))
        self.node = self.enterContext(
            patch.object(
                BunkrUploader,
                "_request_upload_server",
                return_value=URL("https://node.example/api/"),
            )
        )

    def test_explicit_selectors_conflict_in_either_order(self):
        for option in ("-n", "--album", "-a", "--album-id"):
            for options in (("--auto-album", option, "42"), (option, "42", "--auto-album")):
                with (
                    self.subTest(options=options),
                    self.assertRaisesRegex(ValidationError, "auto.album"),
                ):
                    parse(*options, ".")

    async def test_recursive_upload_creates_one_private_album_and_verifies_it(self):
        (self.folder / "one.jpg").write_bytes(b"a")
        sub = self.folder / "nested"
        sub.mkdir()
        (sub / "two.jpg").write_bytes(b"bc")
        args = parse("--auto-album", "--no-public", "--recurse", "-c", "1", str(self.folder))
        client = BunkrUploader(args["config"])
        self.request.side_effect = [
            {"albums": []},
            {"success": True, "id": 42},
            [],
            {"files": [{"name": "two.jpg", "url": "https://example.test/f/two"}]},
            {"files": [{"name": "one.jpg", "url": "https://example.test/f/one"}]},
            [
                {"id": 1, "albumid": 42, "original": "one.jpg", "size": 1, "slug": "one"},
                {"id": 2, "albumid": 42, "original": "two.jpg", "size": 2, "slug": "two"},
            ],
        ]
        with patch.object(progress, "new_progress", wraps=progress.new_progress) as panel:
            results = await client.upload(args["path"], recurse=args["recurse"])
            self.assertTrue(await client.verify(results))
        self.assertEqual([r.file.album_id for r in results], ["42", "42"])
        panel.assert_called_once_with(2, self.folder.name, 0, rejected=0)
        self.assertEqual((client.summary.album, client.summary.album_id), (self.folder.name, "42"))
        listing = call("uploads/0", headers={"Filters": "albumid:42"})
        calls = self.request.await_args_list
        self.assertEqual(calls[0], call("albums/0"))
        self.assertEqual(
            calls[1],
            call(
                "albums",
                name=self.folder.name,
                description=self.folder.name,
                public=False,
                download=False,
            ),
        )
        self.assertEqual(calls[2], listing)
        self.assertEqual(calls[5:], [listing])

    async def test_current_folder_reuses_existing_album_and_skips_existing_files(self):
        (self.folder / "photo.jpg").write_bytes(b"abc")
        args = parse("--auto-album", ".")
        client = BunkrUploader(args["config"])
        self.request.return_value = [{"id": 1, "albumid": 7, "original": "photo.jpg", "size": 3}]

        async def albums(_api):
            yield [SimpleNamespace(name=self.folder.name.upper(), id=7)]

        with chdir(self.folder), patch.object(BunkrAPI, "iter_albums", albums):
            self.assertEqual(await client.upload(args["path"]), [])
        self.request.assert_awaited_once_with("uploads/0", headers={"Filters": "albumid:7"})
        self.assertEqual(client.summary.skipped, 1)
        self.node.assert_not_awaited()

    async def test_invalid_paths_and_name_override_never_select_a_destination(self):
        client = BunkrUploader(parse("--auto-album", ".")["config"])
        file = self.folder / "one.jpg"
        file.touch()
        for path in (file, self.folder / "missing", Path(self.folder.anchor)):
            with self.subTest(path=path), self.assertRaisesRegex(UploadSyncError, "--auto-album"):
                await client.upload(path)
        with self.assertRaisesRegex(UploadSyncError, "--auto-album"):
            await client.upload(self.folder, album="Other")
        self.request.assert_not_awaited()
        self.node.assert_not_awaited()

    async def test_empty_folder_does_not_create_an_album(self):
        client = BunkrUploader(parse("--auto-album", ".")["config"])
        with self.assertLogs("bunkr", "ERROR"):
            self.assertEqual(await client.upload(self.folder), [])
        self.request.assert_not_awaited()

    async def test_no_selector_keeps_folder_uploads_unassigned(self):
        (self.folder / "photo.jpg").write_bytes(b"abc")
        self.request.return_value = [{"id": 1, "albumid": None, "original": "photo.jpg", "size": 3}]
        client = BunkrUploader(parse(".")["config"])
        self.assertEqual(await client.upload(self.folder), [])
        self.request.assert_awaited_once_with("uploads/0", headers={"Filters": "albumid:-"})
        self.node.assert_not_awaited()
