from time import monotonic
from typing import Self

import psutil
from rich.console import Console
from rich.live import Live
from rich.table import Table


def bytes_label(size: float) -> str:
    for unit in ("B", "KiB", "MiB", "GiB", "TiB"):
        if abs(size) < 1024 or unit == "TiB":
            return f"{size:,.1f} {unit}"
        size /= 1024
    raise AssertionError


class Dashboard:
    def __init__(self, console: Console, cache_limit: int) -> None:
        self.live = (
            Live(console=console, auto_refresh=False, transient=True)
            if console.is_terminal
            else None
        )
        self.cache_limit = cache_limit
        self.last_update = 0.0

    def __enter__(self) -> Self:
        if self.live:
            psutil.cpu_percent()
            self.live.start()
        return self

    def __exit__(self, *_: object) -> None:
        if self.live:
            self.live.stop()

    def update(self, m: dict) -> None:
        now = monotonic()
        if self.live is None or now - self.last_update < 0.25:
            return
        self.last_update = now
        table = Table(title="Python Ecosystem Analyzer", show_header=False)
        rows = m["rows"]
        eta_seconds = m["eta_seconds"]
        eta = f"{eta_seconds:,.0f}s" if eta_seconds is not None else "—"
        parse_success = m["parse_success_rate"]
        table.add_row(
            "Shards",
            f"{m['completed']}/{m['total']} · failed {m['failed']} · ETA {eta}",
        )
        table.add_row(
            "Downloaded",
            f"{bytes_label(m['download_bytes'])} · {bytes_label(m['download_bytes_per_second'])}/s · retries {m['retries']}",
        )
        table.add_row(
            "Files",
            f"{rows:,} · {m['rows_per_second']:,.0f}/s overall · {m['partial_rows']:,} partial · {m['failed_rows']:,} failed",
        )
        success = f"{parse_success:.1%}" if rows else "—"
        table.add_row(
            "Parser",
            f"{m['parse_rows_per_second']:,.0f} files/s · {bytes_label(m['parse_bytes_per_second'])}/s · success {success}",
        )
        table.add_row(
            "Read / write",
            f"{bytes_label(m['read_bytes_per_second'])}/s · {bytes_label(m['write_bytes_per_second'])}/s",
        )
        table.add_row("Output", bytes_label(m["output_bytes"]))
        table.add_row(
            "Host CPU / RAM",
            f"{psutil.cpu_percent():.0f}% / {bytes_label(psutil.virtual_memory().used)}",
        )
        table.add_row(
            "Source buffer",
            f"{bytes_label(m['cache_bytes'])} written · {bytes_label(m['cache_reserved_bytes'])} reserved / {bytes_label(self.cache_limit)}",
        )
        table.add_row(
            "Queues",
            f"{m['download_queue']} prefetched · {m['inflight_batches']} batches · {m['active_workers']}/{m['workers']} active workers",
        )
        self.live.update(table, refresh=True)
