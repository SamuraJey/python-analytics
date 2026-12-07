from __future__ import annotations

from dataclasses import dataclass, field
from threading import Lock
from time import monotonic


@dataclass(slots=True)
class RunStats:
    completed: int = 0
    failed: int = 0
    rows: int = 0
    failed_rows: int = 0
    source_bytes: int = 0
    output_bytes: int = 0
    blocked: int = 0
    total: int = 0
    workers: int = 0
    active_workers: int = 0
    cache_bytes: int = 0
    cache_reserved_bytes: int = 0
    download_queue: int = 0
    inflight_batches: int = 0
    inflight_bytes: int = 0
    peak_inflight_bytes: int = 0
    stopped: bool = False
    blocked_reason: str | None = None
    read_seconds: float = 0.0
    parse_seconds: float = 0.0
    write_seconds: float = 0.0
    partial_rows: int = 0
    _live_rows: int = 0
    _live_failed: int = 0
    _live_partial: int = 0
    _live_bytes: int = 0
    _parsing_since: float | None = None
    _started: float = field(default_factory=monotonic)
    _finished: float | None = None
    _lock: Lock = field(default_factory=Lock, repr=False)
    _download_bytes: int = 0
    _download_seconds: float = 0.0
    _downloading_since: float = 0.0
    _download_active: int = 0
    _retries: int = 0

    @property
    def elapsed(self) -> float:
        return (
            self._finished if self._finished is not None else monotonic()
        ) - self._started

    def download_started(self) -> None:
        with self._lock:
            if not self._download_active:
                self._downloading_since = monotonic()
            self._download_active += 1

    def download_finished(self, size: int) -> None:
        with self._lock:
            self._download_bytes += size
            self._download_active -= 1
            if not self._download_active:
                self._download_seconds += monotonic() - self._downloading_since

    def retry(self) -> None:
        with self._lock:
            self._retries += 1

    @property
    def metrics(self) -> dict[str, int | float | None]:
        return self.snapshot()

    def snapshot(self) -> dict[str, int | float | None]:
        elapsed = self.elapsed
        with self._lock:
            bytes_downloaded, download_seconds, retries = (
                self._download_bytes,
                self._download_seconds,
                self._retries,
            )
            if self._download_active:
                download_seconds += monotonic() - self._downloading_since
        parse_seconds = self.parse_seconds
        if self._parsing_since is not None:
            parse_seconds += monotonic() - self._parsing_since
        rows = self.rows + self._live_rows
        failed_rows = self.failed_rows + self._live_failed
        partial_rows = self.partial_rows + self._live_partial
        source_bytes = self.source_bytes + self._live_bytes
        done = self.completed + self.failed
        return {
            "completed": self.completed,
            "failed": self.failed,
            "blocked": self.blocked,
            "total": self.total,
            "rows": rows,
            "failed_rows": failed_rows,
            "partial_rows": partial_rows,
            "source_bytes": source_bytes,
            "output_bytes": self.output_bytes,
            "elapsed": elapsed,
            "download_bytes": bytes_downloaded,
            "download_seconds": download_seconds,
            "download_bytes_per_second": _rate(bytes_downloaded, download_seconds),
            "retries": retries,
            "cache_bytes": self.cache_bytes,
            "cache_reserved_bytes": self.cache_reserved_bytes,
            "download_queue": self.download_queue,
            "inflight_batches": self.inflight_batches,
            "inflight_bytes": self.inflight_bytes,
            "peak_inflight_bytes": self.peak_inflight_bytes,
            "active_workers": self.active_workers,
            "workers": self.workers,
            "read_seconds": self.read_seconds,
            "parse_seconds": parse_seconds,
            "write_seconds": self.write_seconds,
            "rows_per_second": _rate(rows, elapsed),
            "source_bytes_per_second": _rate(source_bytes, elapsed),
            "read_bytes_per_second": _rate(source_bytes, self.read_seconds),
            "write_bytes_per_second": _rate(self.output_bytes, self.write_seconds),
            "parse_rows_per_second": _rate(rows, parse_seconds),
            "parse_bytes_per_second": _rate(source_bytes, parse_seconds),
            "parse_success_rate": _rate(rows - failed_rows - partial_rows, rows),
            "eta_seconds": elapsed * (self.total - done) / done
            if done and not self.blocked
            else None,
        }


def _rate(amount: int, seconds: float) -> float:
    return amount / seconds if seconds else 0.0
