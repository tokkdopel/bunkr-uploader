from __future__ import annotations

import asyncio
import contextlib
import datetime
import logging
from pathlib import Path
from typing import TYPE_CHECKING

from rich.console import Console
from rich.logging import RichHandler
from rich.text import Text
from rich.theme import Theme

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Callable


CONSOLE = Console(
    theme=Theme(
        {
            "logging.level.warning": "yellow",
            "logging.level.debug": "blue",
            "logging.level.info": "white",
            "logging.level.error": "red",
        }
    )
)
_ROTATE: bool = True
UPLOAD_DETAIL = {"upload_detail": True}


def utc_now() -> datetime.datetime:
    return datetime.datetime.now(datetime.UTC).replace(microsecond=0)


class NoTracebackFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        record.message = record.getMessage()
        if self.usesTime():
            record.asctime = self.formatTime(record, self.datefmt)
        return self.formatMessage(record)


@contextlib.asynccontextmanager
async def setup_logger() -> AsyncGenerator[Callable[[object], None]]:
    logger = logging.getLogger("bunkr")
    logger.setLevel(logging.DEBUG)
    console_handler = RichHandler(
        show_time=False,
        rich_tracebacks=False,
        tracebacks_show_locals=False,
        show_path=False,
        level=logging.INFO,
        console=CONSOLE,
    )
    console_handler.setFormatter(NoTracebackFormatter())
    if CONSOLE.is_interactive:
        console_handler.addFilter(lambda record: not getattr(record, "upload_detail", False))

    log_folder = Path.cwd() / "bunkr_uploader_logs"
    log_folder.mkdir(exist_ok=True)

    if _ROTATE:
        now = utc_now().replace(tzinfo=None).isoformat().replace(":", "").replace(" ", "_")
        name = f"{now}.log"
    else:
        name = "bunkr.log"

    log_file_path = log_folder / name
    jsonl_path = log_file_path.with_suffix(".results.jsonl")
    with log_file_path.open("w", encoding="utf8") as file_out, contextlib.ExitStack() as cleanup:
        file_handler = RichHandler(
            show_time=True,
            rich_tracebacks=True,
            tracebacks_show_locals=True,
            level=logging.DEBUG,
            console=Console(file=file_out, width=500),
        )
        for handler in (console_handler, file_handler):
            logger.addHandler(handler)
            cleanup.callback(logger.removeHandler, handler)
        async with asyncio.TaskGroup() as tg:
            queue: asyncio.Queue[object] = asyncio.Queue()
            stop = object()

            def append_result(result: object) -> None:
                with jsonl_path.open("a", encoding="utf8") as file_io:
                    file_io.write(f"{result!s}\n")

            async def save_results() -> int:
                # A single writer keeps concurrent Windows appends in order.
                count = 0
                while (result := await queue.get()) is not stop:
                    await asyncio.to_thread(append_result, result)
                    count += 1
                return count

            writer = tg.create_task(save_results())
            try:
                yield queue.put_nowait
            finally:
                # Drain accepted records before TaskGroup sees a CLI error or cancellation.
                queue.put_nowait(stop)
                count = await writer
                if CONSOLE.is_interactive and count > 1:
                    with contextlib.suppress(OSError):
                        path = Path(log_folder.name) / jsonl_path.name
                        CONSOLE.print(Text.assemble(("Results  ", "cyan"), str(path)))
