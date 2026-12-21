from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

from rich import filesize
from rich.console import Group
from rich.panel import Panel
from rich.rule import Rule
from rich.table import Table
from rich.text import Text

if TYPE_CHECKING:
    from bunkr.verification import Verification


@dataclass(slots=True)
class UploadSummary:
    """Counts for one batch, independent of the live display and retry attempts."""

    album: str | None = None
    album_id: str | None = None
    total: int = 0
    uploaded: int = 0
    skipped: int = 0
    rejected: int = 0
    failed: int = 0
    verification: Verification | None = None

    @property
    def pending(self) -> int:
        return self.total - self.skipped - self.rejected - self.uploaded - self.failed

    def panel(self, width: int, elapsed: float) -> Panel:
        width = min(50, width)
        padding = 2 if width >= 40 else 1
        inner = width - 2 * (padding + 1)
        counts = Table.grid(expand=True, padding=(0, 1))
        counts.add_column(no_wrap=True)
        counts.add_column(ratio=1, justify="right", no_wrap=True)

        def row(label: str, value: object, style: str = "") -> None:
            counts.add_row(Text(label, style=style), Text(str(value), style="bold"))

        name = " ".join((self.album or "").split())
        if self.album_id:
            name = f"#{self.album_id}  {name}".rstrip()
        row("Album", name or "Unassigned", "cyan")
        row("Total files", self.total)
        row("Uploaded", self.uploaded, "green")
        row("Skipped", self.skipped, "bright_black")
        row("Rejected", self.rejected, "yellow" if self.rejected else "")
        row("Failed", self.failed, "red" if self.failed else "")
        if self.pending:
            row("Pending", self.pending, "yellow")

        check = self.verification
        if not self.uploaded:
            row("Verified", "N/A")
        elif check is None:
            row("Verified", "Incomplete", "yellow")
        else:
            row("Verified", f"{check.present}/{self.uploaded}", "green" if check.ok else "yellow")
            if check.missing:
                row("Missing", check.missing, "red")
            if check.mismatches:
                row("Size mismatch", check.mismatches, "red")
            if check.extra:
                row("Possible duplicates" if inner >= 36 else "Extra IDs", check.extra, "yellow")

        # Count confirmed bytes once, including all waits and retries in the elapsed time.
        size = check.verified_bytes if check else 0
        amount = filesize.decimal(size, precision=2) if check or not self.uploaded else "Unknown"
        speed = "N/A"
        if size and elapsed > 0:
            rate = size / elapsed
            speed = f"{rate:.2f} B/s" if rate < 1000 else filesize.decimal(rate, precision=2) + "/s"
        hours, remainder = divmod(int(elapsed), 3600)
        minutes, seconds = divmod(remainder, 60)
        metrics = Table.grid(expand=True, padding=(0, 1))
        metrics.add_column(ratio=1, no_wrap=True)
        metrics.add_column(justify="right", no_wrap=True, style="bold cyan")
        metrics.add_row(
            "Verified size" if check and (check.missing or check.mismatches) else "Total size",
            amount,
        )
        metrics.add_row("Average speed" if inner >= 27 else "Avg speed", speed)
        metrics.add_row("Elapsed time", f"{hours:02d}:{minutes:02d}:{seconds:02d}")
        return Panel(
            Group(counts, Rule(style="bright_black"), metrics),
            title="Upload Summary",
            title_align="center",
            border_style="blue",
            padding=(0, padding),
            width=width,
        )
