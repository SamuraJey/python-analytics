from __future__ import annotations

from collections import deque
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING

from analyzer.dataset.downloader import (
    InvalidCachedSource,
    cache_witness,
    download,
    validate_cached_shard,
)
from analyzer.pipeline.buffer import DiskBuffer
from analyzer.storage.recovery import part_path, remove_owned
from analyzer.storage.state import (
    cache_path,
    ensure_directory,
    shard_from_row,
    sync_directory,
)

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping

    from analyzer.config import Config
    from analyzer.dataset.downloader import DownloadReceipt
    from analyzer.models import Shard
    from analyzer.pipeline.metrics import RunStats
    from analyzer.storage.state import State


HEARTBEAT = 0.25


@dataclass(slots=True)
class Input:
    key: str
    shard: Shard
    path: Path
    managed: bool
    future: Future[DownloadReceipt] | None = None


class Prefetch:
    def __init__(
        self,
        config: Config,
        state: State,
        stats: RunStats,
        rows: list[dict],
        selected: list[dict],
        input_paths: Mapping[str, Path] | None,
        *,
        automatic: bool = False,
        stop: Callable[[], bool] | None = None,
    ) -> None:
        self._config = config
        self._state = state
        self._stats = stats
        self._automatic = automatic
        self._stop = stop
        self._limit = config.download.prefetch_shards
        directory = config.storage.cache_dir.resolve()
        self.buffer = DiskBuffer(
            directory, config.download.max_cache_bytes, config.storage.min_free_bytes
        )
        self.remaining = deque(selected)
        self._input_paths = input_paths
        self._queued: list[Input] = []
        self._cached: dict[str, Path] = {}
        self._threads: ThreadPoolExecutor | None = None
        if input_paths is None:
            ensure_directory(directory)
            for row in rows:
                if row["status"] == "DOWNLOADED":
                    key, path = row["artifact_key"], Path(row["cache_path"])
                    self._cached[key] = path
                    self.buffer.track(path, row["size_bytes"])
            # Evict unrelated versions or later tasks before early selected tasks.
            priority = {
                row["artifact_key"]: index for index, row in enumerate(selected)
            }
            self._eviction = deque(
                sorted(
                    self._cached,
                    key=lambda k: priority.get(k, len(selected)),
                    reverse=True,
                )
            )
            while self.buffer.reserved_bytes > self.buffer.capacity:
                self._evict_one()

    def _evict_one(self) -> bool:
        for key in self._eviction:
            path = self._cached.pop(key, None)
            if path is not None:
                remove_owned(path)
                self.buffer.release(path)
                # Selected records are immutable snapshots; fill checks the live
                # cache map before deciding whether to download again.
                self._state.reset(key, "PENDING")
                return True
        return False

    @property
    def queued(self) -> int:
        return len(self._queued)

    def _stopping(self) -> bool:
        return self._stop is not None and self._stop()

    def fill(self) -> None:
        while self.remaining and self.queued < self._limit:
            if self._stopping():
                return
            row = self.remaining[0]
            key = row["artifact_key"]
            shard = shard_from_row(row)
            needs_download = False
            if self._input_paths is not None:
                job = Input(key, shard, self._input_paths[shard.shard_id], False)
            elif (cached := self._cached.pop(key, None)) is not None:
                job = Input(key, shard, cached, True)
            else:
                path = cache_path(self._config, shard)
                if shard.size_bytes > self.buffer.capacity:
                    return
                while not self.buffer.start(path, shard.size_bytes):
                    if self._stopping() or not self._evict_one():
                        return
                if self._stopping():
                    self.buffer.release(path)
                    return
                job = Input(key, shard, path, True)
                needs_download = True
            if self._automatic:
                self._state.begin_attempt(key)
            if needs_download:
                if self._threads is None:
                    self._threads = ThreadPoolExecutor(
                        max_workers=self._config.download.workers
                    )
                self._state.downloading(key, job.path)
                job.future = self._threads.submit(self._download, shard, job.path)
            self.remaining.popleft()
            self._queued.append(job)

    def take(self, report: Callable[[], None]) -> Input | None:
        while True:
            if self._stopping():
                return None
            for index, candidate in enumerate(self._queued):
                if candidate.future is None or candidate.future.done():
                    return self._queued.pop(index)
            wait(
                [task.future for task in self._queued],
                timeout=HEARTBEAT,
                return_when=FIRST_COMPLETED,
            )
            report()

    def ready(self, job: Input) -> None:
        if not job.managed:
            validate_cached_shard(job.path, job.shard)
            return
        receipt = job.future.result() if job.future is not None else None
        expected = (
            receipt.witness
            if receipt is not None
            else self._state.verified_cache.get(job.key)
        )
        try:
            matches = expected is not None and cache_witness(job.path) == expected
        except FileNotFoundError:
            matches = False
        if not matches:
            raise InvalidCachedSource(
                "Cached shard changed before parsing; resume to download again"
            )
        if receipt is not None:
            # The file itself was fsynced before rename. Make the directory entry
            # durable before committing the digest and DOWNLOADED state together.
            sync_directory(job.path.parent)
            self._state.downloaded(job.key, receipt)
            self.buffer.downloaded(job.path)
        self._state.verified_cache.pop(job.key, None)

    def _download(self, shard: Shard, path: Path) -> DownloadReceipt:
        self._stats.download_started()
        size = 0
        try:
            receipt = download(
                self._config, shard, path, self._stats.retry, automatic=self._automatic
            )
            size = shard.size_bytes
            return receipt
        finally:
            self._stats.download_finished(size)

    def discard(self, job: Input) -> None:
        if job.managed:
            remove_owned(job.path, part_path(job.path))
            self.buffer.release(job.path)

    def close(self) -> None:
        if self._threads:
            self._threads.shutdown(wait=True, cancel_futures=True)
