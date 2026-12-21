import logging
from pathlib import Path
from time import monotonic
from typing import Annotated

from cyclopts import App, Parameter
from rich.traceback import install

from bunkr import __package_name__, __version__
from bunkr.api import BunkrAPI
from bunkr.api.errors import NodeUnavailableError, UploadSyncError
from bunkr.config import Config
from bunkr.cooldown import cache_directory
from bunkr.logger import CONSOLE, setup_logger
from bunkr.uploader import BunkrUploader, log_results

logger = logging.getLogger(__name__)


install(width=200)


async def _upload(path: Path, recurse: bool, config: Config) -> None:
    started = monotonic()
    async with setup_logger() as json_logger:
        logger.debug(f'Uploading "{path}"')
        logger.debug("Using params: %s", config.model_dump_json(exclude={"token"}))
        try:
            async with BunkrUploader(
                config, upload_callback=json_logger, cooldown_dir=cache_directory()
            ) as client:
                try:
                    results = await client.upload(path, recurse=recurse)
                    log_results(results)
                    verified = await client.verify(results)
                finally:
                    client.log_rejections()
                    if CONSOLE.is_interactive and client.summary.total:
                        CONSOLE.print(client.summary.panel(CONSOLE.width, monotonic() - started))
        except (UploadSyncError, NodeUnavailableError) as exc:
            logger.error("%s", exc)
            raise SystemExit(1) from None
        except TimeoutError:
            logger.error("Bunkr API timed out. Run the same command again to sync and resume.")
            raise SystemExit(1) from None

    if not verified or any(not result.result.success for result in results):
        raise SystemExit(1)


app = App(
    name=__package_name__,
    help="Upload files to bunkr.cr",
    version=__version__,
    default_parameter=Parameter(negative_iterable=[]),
)


@app.command()
async def upload(
    path: Annotated[Path, Parameter(help="File or directory to look for files in to upload")],
    /,
    *,
    recurse: Annotated[
        bool, Parameter(help="Read files in PATH recursely", negative_bool=[])
    ] = False,
    config: Annotated[Config, Parameter(name="*")],
) -> None:
    """Upload a file or files to bunkr"""
    await _upload(path, recurse, config)


@app.command()
async def album(url_or_slug: str, /) -> None:
    """Get all files of a public album as a json response"""
    async with BunkrAPI() as api:
        album = await api.public_album(url_or_slug)
        CONSOLE.print(str(album))


if __name__ == "__main__":
    app()
