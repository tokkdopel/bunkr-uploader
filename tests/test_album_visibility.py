import unittest
from unittest.mock import call, patch

from bunkr.__main__ import app
from bunkr.api import BunkrAPI
from bunkr.uploader import BunkrUploader


class AlbumVisibilityTests(unittest.IsolatedAsyncioTestCase):
    async def resolve_album(self, *options):
        _, args, _ = app.parse_args(["upload", "-t", "test", "-n", "Demo", *options, "."])
        config = args.arguments["config"]
        return await BunkrUploader(config)._get_album_id(config.album)

    async def test_new_album_uses_cli_visibility(self):
        for options, public in [(("--no-public",), False), (("--public",), True), ((), True)]:
            with self.subTest(options=options), patch.object(BunkrAPI, "_request_json") as request:
                request.side_effect = [{"albums": []}, {"success": True, "id": 8}]
                self.assertEqual(await self.resolve_album(*options), 8)
                self.assertEqual(
                    request.await_args_list,
                    [
                        call("albums/0"),
                        call(
                            "albums",
                            name="Demo",
                            description="Demo",
                            public=public,
                            download=public,
                        ),
                    ],
                )

    async def test_existing_album_on_second_page_keeps_its_settings(self):
        album = {
            "descriptionHtml": "",
            "download": True,
            "editedAt": 0,
            "enabled": 1,
            "id": 51,
            "identifier": "example",
            "name": "demo",
            "public": False,
            "size": 0,
            "timestamp": 0,
            "uploads": 0,
            "zipGeneratedAt": 0,
            "zipSize": None,
        }
        first_page = [dict(album, id=i, name=f"other-{i}") for i in range(1, 51)]
        for options in [("--no-public",), ("--public",), ()]:
            with self.subTest(options=options), patch.object(BunkrAPI, "_request_json") as request:
                request.side_effect = [{"albums": first_page}, {"albums": [album]}]
                self.assertEqual(await self.resolve_album(*options), 51)
                self.assertEqual(request.await_args_list, [call("albums/0"), call("albums/1")])

    async def test_direct_api_creation_keeps_its_defaults(self):
        with patch.object(BunkrAPI, "_request_json", return_value={"id": 8}) as request:
            await BunkrAPI("test").create_album("Demo")
        request.assert_awaited_once_with(
            "albums", name="Demo", description="", public=True, download=True
        )
