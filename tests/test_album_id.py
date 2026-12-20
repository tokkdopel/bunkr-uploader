import tempfile
import unittest
from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import call, patch

from cyclopts.exceptions import ValidationError
from pydantic import ByteSize
from yarl import URL

from bunkr import progress
from bunkr.__main__ import _upload, app
from bunkr.api import BunkrAPI
from bunkr.api.errors import UploadSyncError
from bunkr.uploader import BunkrUploader


def config_for(*options):
    _, args, _ = app.parse_args(
        ["upload", "-t", "test", *options, "."], exit_on_error=False, print_error=False
    )
    return args.arguments["config"]


def album(index, name="Trip"):
    return {
        "descriptionHtml": "",
        "download": False,
        "editedAt": 0,
        "enabled": 1,
        "id": index,
        "identifier": f"album{index}",
        "name": name,
        "public": False,
        "size": 0,
        "timestamp": 0,
        "uploads": 0,
        "zipGeneratedAt": 0,
        "zipSize": None,
    }


class AlbumIdTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.path = Path(self.enterContext(tempfile.TemporaryDirectory())) / "demo.jpg"
        self.path.write_bytes(b"abc")
        self.info = SimpleNamespace(
            maxSize=ByteSize(100),
            stripTags=SimpleNamespace(blacklistExtensions=[]),
            chunkSize=SimpleNamespace(max=10),
        )
        self.enterContext(patch.object(BunkrAPI, "check", return_value=self.info))
        self.request = self.enterContext(patch.object(BunkrAPI, "_request_json"))
        self.server = self.enterContext(
            patch.object(
                BunkrUploader,
                "_request_upload_server",
                return_value=URL("https://node.example/api/"),
            )
        )

    def test_selector_validation(self):
        for options in (
            ["-a", "0"],
            ["-a", "-1"],
            ["--album-id", "1.0"],
            ["--album-id", "invalid"],
            ["-n", "Trip", "-a", "51"],
            ["--album-id", "51", "--album", "Trip"],
        ):
            with self.subTest(options=options), self.assertRaisesRegex(ValidationError, "album_id"):
                config_for(*options)

    async def test_no_selector_still_syncs_only_unassigned_files(self):
        self.request.return_value = [{"id": 1, "albumid": None, "original": "demo.jpg", "size": 3}]
        self.assertEqual(await BunkrUploader(config_for()).upload(self.path), [])
        self.request.assert_awaited_once_with("uploads/0", headers={"Filters": "albumid:-"})
        self.server.assert_not_awaited()

    async def test_second_page_same_name_sync_send_and_verify_by_id(self):
        first = [album(i) for i in range(1, 51)]
        remote = {"id": 1, "albumid": 51, "original": "demo.jpg", "size": 3, "slug": "demo"}
        self.request.side_effect = [
            {"albums": first},
            {"albums": [album(51)]},
            [],
            {
                "success": True,
                "files": [{"name": "demo.jpg", "url": "https://example.test/f/demo"}],
            },
            [remote],
        ]
        client = BunkrUploader(config_for("-a", "51", "--no-public", "-c", "2"))
        with patch.object(progress, "new_progress", wraps=progress.new_progress) as panel:
            results = await client.upload(self.path)
            self.assertTrue(await client.verify(results))
        panel.assert_called_once_with(1, "Trip", 0, rejected=0)
        self.assertEqual(results[0].file.album_id, "51")
        calls = self.request.await_args_list
        self.assertEqual(calls[:2], [call("albums/0"), call("albums/1")])
        listing = call("uploads/0", headers={"Filters": "albumid:51"})
        self.assertEqual(calls[2], listing)
        self.assertEqual(calls[3].kwargs["headers"], {"albumid": "51"})
        self.assertEqual(calls[4:], [listing])

    async def test_chunk_completion_uses_selected_id(self):
        self.info.chunkSize.max = 2
        self.request.side_effect = [
            {"albums": [album(51, "Renamed")]},
            [],
            {"success": True},
            {"success": True},
            {
                "success": True,
                "files": [{"name": "demo.jpg", "url": "https://example.test/f/demo"}],
            },
        ]
        client = BunkrUploader(config_for("--album-id", "51", "--public"))
        results = await client.upload(self.path)
        self.assertTrue(results[0].result.success)
        finish = self.request.await_args_list[-1]
        self.assertEqual(finish.args[0].name, "finishchunks")
        self.assertEqual(finish.kwargs["files"][0]["albumid"], "51")

    async def test_existing_file_is_skipped_after_rename(self):
        self.request.side_effect = [
            {"albums": [album(51, "Renamed")]},
            [{"id": 1, "albumid": 51, "original": "demo.jpg", "size": 3}],
        ]
        client = BunkrUploader(config_for("--album-id", "51"))
        self.assertEqual(await client.upload(self.path.parent, recurse=True), [])
        self.server.assert_not_awaited()
        self.assertEqual(
            self.request.await_args_list[-1], call("uploads/0", headers={"Filters": "albumid:51"})
        )

    async def test_missing_id_stops_before_sync_or_creation_even_with_numeric_name(self):
        self.request.return_value = {"albums": [album(2, "51")]}
        with (
            patch("bunkr.__main__.setup_logger", return_value=nullcontext(None)),
            patch.object(BunkrAPI, "connect"),
            self.assertLogs("bunkr", "ERROR") as logs,
            self.assertRaises(SystemExit) as status,
        ):
            await _upload(self.path, False, config_for("-a", "51"))
        self.assertEqual(status.exception.code, 1)
        self.assertIn("Album ID 51 not found in your account", logs.output[-1])
        self.request.assert_awaited_once_with("albums/0")
        self.server.assert_not_awaited()

    async def test_invalid_listing_cannot_fall_back_to_another_destination(self):
        self.request.return_value = {"success": False}
        with self.assertRaisesRegex(UploadSyncError, "Invalid album listing"):
            await BunkrUploader(config_for("-a", "51")).upload(self.path)
        self.request.assert_awaited_once_with("albums/0")
        self.server.assert_not_awaited()

    async def test_numeric_album_name_still_selects_by_name(self):
        self.request.return_value = {"albums": [album(51), album(2, "51")]}
        client = BunkrUploader(config_for("-n", "51"))
        self.assertEqual(await client._get_album_id(client.config.album), 2)

    async def test_explicit_name_cannot_override_configured_id(self):
        with self.assertRaisesRegex(UploadSyncError, "name or ID"):
            await BunkrUploader(config_for("-a", "51")).upload(self.path, album="Trip")
        self.request.assert_not_awaited()
