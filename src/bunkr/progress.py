import contextlib
import dataclasses
import os
from collections.abc import Callable, Generator
from contextvars import ContextVar
from itertools import islice
from math import ceil
from threading import Lock
from time import monotonic
from typing import TYPE_CHECKING, Self

from rich import filesize
from rich.console import Group
from rich.live import Live
from rich.panel import Panel
from rich.progress import (
    DownloadColumn,
    Progress,
    ProgressColumn,
    Task,
    TimeRemainingColumn,
)
from rich.progress_bar import ProgressBar
from rich.rule import Rule
from rich.table import Table
from rich.text import Text

from bunkr.logger import CONSOLE

if TYPE_CHECKING:
    from bunkr.api.upload import FileUpload

_progress: ContextVar["UploadProgress | None"] = ContextVar("_progress", default=None)


class UploadSpeedColumn(ProgressColumn):
    def render(self, task: Task) -> Text:
        # A small file can fit in the socket buffer before the server responds.
        elapsed = task.elapsed or 0
        if task.finished or elapsed < 0.5 or not task.completed:
            return Text("?", style="progress.data.speed")
        return Text(f"{filesize.decimal(task.completed / elapsed)}/s", style="progress.data.speed")


def _line(value: str, style: str = "") -> Text:
    return Text(
        " ".join(value.replace("\t", " ").splitlines()), style, no_wrap=True, overflow="ellipsis"
    )


def _pair(left, right) -> Table:
    row = Table.grid(expand=True, padding=(0, 1))
    row.add_column(ratio=1, no_wrap=True)
    row.add_column(justify="right", no_wrap=True)
    row.add_row(left, right)
    return row


@dataclasses.dataclass(frozen=True, slots=True)
class _Event:
    elapsed: int
    label: str
    detail: str
    style: str

    def compact(self) -> Text:
        line = _line(f"{self.label:<10}", self.style)
        line.append(_line(self.detail))
        return line


class UploadProgress(Progress):
    """One live display per batch, including destination checks and retries."""

    def __init__(self, total: int, album: str, skipped: int, rejected: int = 0):
        self.total = total
        self.album = album
        self.skipped = skipped
        self.rejected = rejected
        self.phase = "Uploading"
        self.detail = ""
        self.deadline: float | None = None
        self.started = monotonic()
        self.status_lock = Lock()
        self.completed: set[int] = set()
        self.failed = 0
        self.recovered = 0
        self.pending: dict[int, str] = {}
        self.events: tuple[_Event, ...] = ()
        self.speed = UploadSpeedColumn()
        self.amount = DownloadColumn()
        self.eta = TimeRemainingColumn()
        super().__init__(console=CONSOLE, disable=not CONSOLE.is_interactive, transient=True)
        if total and not self.disable and not CONSOLE.legacy_windows and os.getenv("WT_SESSION"):
            # Windows Terminal reflows the old lines on resize. Redraw from
            # home in a temporary buffer rather than moving up by the old height.
            self.live = Live(console=CONSOLE, screen=True, get_renderable=self.get_renderable)

    def note(self, label: str, detail: str, style: str = "yellow") -> None:
        event = _Event(int(monotonic() - self.started), label, detail, style)
        with self.status_lock:
            self.events = (*self.events[-11:], event)

    def _transfer_block(self, task: Task) -> Group:
        name = _pair(_line(task.description, "bold"), _line(task.fields.get("server", ""), "cyan"))
        bar = _pair(
            ProgressBar(total=100, completed=task.percentage, complete_style="cyan"),
            _line(f"{task.percentage:.2f}%", "bold cyan"),
        )
        if task.finished:
            status = _line("Waiting for server", "yellow")
        else:
            status = self.speed.render(task)
            if task.time_remaining is not None:
                status.append("   ETA ", "bright_black")
                status.append(self.eta.render(task))
        return Group(name, bar, _pair(self.amount.render(task), status))

    def _active_panel(
        self,
        tasks: list[Task],
        detail: str,
        pending_names: tuple[str, ...],
        pending_count: int,
        height: int,
    ) -> Panel:
        padding = int(height >= 13)
        space = height - 2 - 2 * padding
        lines = []
        if detail:
            lines.extend([_line(detail, "bold yellow"), Text()])
            space -= 2
        # Three lines per file, separated by a blank line.
        visible = tasks[: (space + 1) // 4]
        for index, task in enumerate(visible):
            if index:
                lines.append(Text())
            lines.append(self._transfer_block(task))
        remaining = space - max(0, len(visible) * 4 - 1)
        if pending_names and remaining >= 3 and not (detail and tasks):
            if tasks:
                lines.append(Text())
                remaining -= 1
            lines.append(
                Rule(
                    _line(f"Pending  {pending_count}", "yellow"), align="left", style="bright_black"
                )
            )
            for name in pending_names[: remaining - 1]:
                lines.append(_line(f"  {name}"))
        if not lines:
            lines.append(_line("No active transfers", "bright_black"))
        hidden = f"  ({len(tasks) - len(visible)} hidden)" if len(tasks) > len(visible) else ""
        return Panel(
            Group(*lines),
            title=_line(f"Active transfers  {len(tasks)}{hidden}", "bold cyan"),
            height=height,
            padding=(padding, 2),
            border_style="cyan",
        )

    @staticmethod
    def _activity_panel(events: tuple[_Event, ...], height: int) -> Panel:
        lines = []
        for event in reversed(events[-((height - 4) // 2) :]):
            stamp = f"{event.elapsed // 60:02d}:{event.elapsed % 60:02d}"
            name, _, context = event.detail.partition("  /  ")
            line = _line(f"{stamp}  ", "bright_black")
            if event.label == "Switch" and " -> " in name:
                name, target = name.split(" -> ", 1)
                context = f"-> {target}  /  {context}" if context else f"-> {target}"
                line.append("Switch ", event.style)
            else:
                line.append(f"{event.label:<10}", event.style)
            line.append(_line(name))
            lines.extend([line, _line(f"       {context}", "yellow") if context else Text()])
        return Panel(
            Group(*lines) if lines else _line("Waiting for activity...", "bright_black"),
            title=_line("Recent activity", "bold yellow"),
            height=height,
            padding=(1, 1),
            border_style="yellow",
        )

    def _transfers(self, tasks: list[Task], width: int) -> Table:
        table = Table.grid(expand=True, padding=(0, 1))
        table.add_column(ratio=3, no_wrap=True)
        if width >= 55:
            table.add_column(style="cyan", no_wrap=True, max_width=19)
        if width >= 42:
            table.add_column(ratio=2)
        table.add_column(justify="right", no_wrap=True)
        if width >= 86:
            table.add_column(justify="right", no_wrap=True)
        if width >= 66:
            table.add_column(justify="right", no_wrap=True)
        if width >= 102:
            table.add_column(justify="right", no_wrap=True)
        for task in tasks:
            row = [_line(task.description)]
            if width >= 55:
                row.append(_line(task.fields.get("server", "")))
            if width >= 42:
                row.append(ProgressBar(total=100, completed=task.percentage, complete_style="cyan"))
            waiting = task.finished
            row.append(
                _line("Waiting" if waiting and width < 66 else f"{task.percentage:.2f}%", "cyan")
            )
            if width >= 86:
                row.append(self.amount.render(task))
            if width >= 66:
                row.append(_line("Waiting", "yellow") if waiting else self.speed.render(task))
            if width >= 102:
                row.append(Text() if waiting else self.eta.render(task))
            table.add_row(*row)
        return table

    def get_renderables(self):
        tasks = self.tasks
        width, height = CONSOLE.size
        expanded = width >= 80 and height >= 20
        with self.status_lock:
            done, failed, pending_count = len(self.completed), self.failed, len(self.pending)
            events = self.events
            pending_names = tuple(islice(self.pending.values(), height)) if expanded else ()
            label, detail, deadline = self.phase, self.detail, self.deadline
        now = monotonic()
        if deadline is not None:
            remaining = ceil(deadline - now)
            when = f"{remaining}s" if remaining > 0 else "now"
            message = f"{detail} in {when}" if remaining > 0 else f"{detail} now"
            detail = message if len(message) <= width - 4 else f"{when}  {detail}"
        if not self.total or width < 36 or height < 9:
            if self.total:
                if detail and height < 2:
                    yield _line(detail, "bold yellow")
                    return
                yield _line(f"{label}  {pending_count} pending  {done}/{self.total}", "cyan")
                if detail:
                    yield _line(detail, "bold yellow")
            available = height - int(bool(self.total)) - int(bool(detail))
            if self.rejected and available > 0:
                yield _line(f"Rejected {self.rejected}", "yellow")
                available -= 1
            if tasks and available > 0:
                yield self._transfers(tasks[:available], width)
            return
        elapsed = int(now - self.started)
        header = Table.grid(expand=True, padding=(0, 1))
        header.add_column(no_wrap=True)
        header.add_column(ratio=1)
        header.add_column(no_wrap=True)
        header.add_row(
            _line(label, "bold cyan"),
            ProgressBar(total=self.total, completed=done, complete_style="green"),
            _line(f"{done}/{self.total}  {done / self.total:.0%}", "bold"),
        )
        stats = [
            ("Accepted", "OK", done - failed, "green"),
            ("Pending", "Wait", pending_count, "yellow"),
            ("Failed", "Fail", failed, "red"),
            ("Skipped", "Skip", self.skipped, "bright_black"),
            ("Rejected", "Rej", self.rejected, "yellow"),
        ]
        title = _line("BUNKR", "bold cyan")
        title.append(_line(f"  /  {self.album}", "bold white"))
        title.truncate(width - 6, overflow="ellipsis")
        if expanded:
            clock = f"Elapsed  {elapsed // 60:02d}:{elapsed % 60:02d}"
            column_width = (width - 6 - len(clock)) // len(stats)
            summary = Table.grid(expand=True)
            for _ in stats:
                summary.add_column(ratio=1, no_wrap=True)
            summary.add_column(justify="right", no_wrap=True)
            summary.add_row(
                *(
                    Text.assemble(
                        (name if len(f"{name} {count}") < column_width else short, style),
                        (f" {count}", "bold"),
                    )
                    for name, short, count, style in stats
                ),
                _line(clock, "cyan"),
            )
            yield Panel(
                Group(header, Text(), summary), title=title, padding=(1, 2), border_style="blue"
            )
            # Leave two lines for the prompt and keep recovery in the same footprint.
            lower_height = height - 9
            columns = Table.grid(expand=True, padding=(0, 1))
            columns.add_column(ratio=3)
            columns.add_column(ratio=2)
            columns.add_row(
                self._active_panel(tasks, detail, pending_names, pending_count, lower_height),
                self._activity_panel(events, lower_height),
            )
            yield columns
            return

        counts = Text()
        compact = len("  ".join(f"{name} {count}" for name, _, count, _ in stats)) > width - 4
        tiny = len(" ".join(f"{short} {count}" for _, short, count, _ in stats)) > width - 4
        for name, short, count, style in stats:
            if counts:
                counts.append(" " if compact else "  ")
            caption = short if compact else name
            if tiny:
                caption = short[:2]
            counts.append(f"{caption} ", style)
            counts.append(str(count))
        content = [header, counts]
        if detail:
            content.append(_line(detail, "bold yellow"))
        limit = max(1, min(6, height - 12))
        if tasks:
            more = f"  ({len(tasks) - limit} hidden)" if len(tasks) > limit else ""
            content.extend(
                [
                    Rule(
                        _line(f"Transfers  {len(tasks)}{more}", "bold cyan"),
                        align="left",
                        style="bright_black",
                    ),
                    self._transfers(tasks[:limit], width - 4),
                ]
            )
        if events and height >= 14:
            content.extend(
                [
                    Rule(_line("Activity", "bold cyan"), align="left", style="bright_black"),
                    *(event.compact() for event in events[-3:]),
                ]
            )
        yield Panel(
            Group(*content),
            title=title,
            title_align="left",
            subtitle=f" {elapsed // 60:02d}:{elapsed % 60:02d} elapsed ",
            subtitle_align="right",
            border_style="bright_black",
        )


def phase(label: str, detail: str = "", *, delay: float | None = None) -> None:
    if (display := _progress.get()) is not None:
        with display.status_lock:
            display.phase = label
            display.detail = detail
            display.deadline = None if delay is None else monotonic() + delay


def note(label: str, detail: str) -> None:
    if (display := _progress.get()) is not None:
        display.note(label, detail)


def pending(file: "FileUpload", *, deferred: bool) -> None:
    if (display := _progress.get()) is not None and not display.disable:
        with display.status_lock:
            if id(file) in display.completed:
                return
            display.pending[id(file)] = file.name
        if deferred:
            display.note("Deferred", f"{file.name}  /  servers on cooldown")


def resolved(file: "FileUpload", success: bool) -> None:
    if (display := _progress.get()) is not None and not display.disable:
        # The batch keeps its FileUpload objects alive even when a retry changes the UUID.
        with display.status_lock:
            if id(file) in display.completed:
                return
            if success and id(file) in display.pending:
                display.recovered += 1
            display.pending.pop(id(file), None)
            display.completed.add(id(file))
            if not success:
                display.failed += 1
        display.note("Accepted" if success else "Failed", file.name, "green" if success else "red")


@contextlib.contextmanager
def new_progress(
    total: int = 0, album: str = "", skipped: int = 0, *, rejected: int = 0
) -> Generator[None]:
    uploads = UploadProgress(total, album, skipped, rejected)
    token = _progress.set(uploads)
    try:
        with uploads:
            yield
        if uploads.recovered:
            CONSOLE.print(_line(f"Recovered {uploads.recovered} pending upload(s).", "green"))
    finally:
        _progress.reset(token)


def verifying(has_accepted: bool):
    if has_accepted and CONSOLE.is_interactive:
        return CONSOLE.status("Verifying uploads...", spinner="line", spinner_style="cyan")
    return contextlib.nullcontext()


@dataclasses.dataclass(slots=True)
class ProgressHook:
    advance: Callable[[int], None]
    done: Callable[[], None]

    _done: bool = dataclasses.field(init=False, default=False)

    def __enter__(self) -> Self:
        if self._done:
            raise RuntimeError
        return self

    def __exit__(self, *_) -> None:
        if self._done:
            raise RuntimeError
        self.done()
        self._done = True


def new_upload(file_name: str, file_size: int, server: str = "") -> ProgressHook:
    progress = _progress.get()
    if progress is None:
        raise RuntimeError("Upload started outside the progress context")
    task_id = progress.add_task(file_name, total=file_size, server=server)

    def advance(amount: int = 1) -> None:
        progress.advance(task_id, amount)

    def on_exit() -> None:
        progress.remove_task(task_id)

    return ProgressHook(advance, on_exit)
