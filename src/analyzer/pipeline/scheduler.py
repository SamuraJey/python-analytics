from __future__ import annotations

from collections import deque
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING

from analyzer.dataset.downloader import download, validate_cached_shard
from analyzer.pipeline.buffer import DiskBuffer
from analyzer.storage.recovery import part_path, remove_owned
from analyzer.storage.state import cache_path, ensure_directory, shard_from_row

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping

    from analyzer.config import Config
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
    future: Future[None] | None = None


class Prefetch:
    def __init__(
        self,
        config: Config,
        state: State,
        stats: RunStats,
        rows: list[dict],
        selected: list[dict],
        input_paths: Mapping[str, Path] | None,
    ) -> None:
        self._config = config
        self._state = state
        self._stats = stats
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

    def fill(self) -> None:
        while self.remaining and self.queued < self._limit:
            row = self.remaining[0]
            key = row["artifact_key"]
            shard = shard_from_row(row)
            if self._input_paths is not None:
                job = Input(key, shard, self._input_paths[shard.shard_id], False)
            elif (cached := self._cached.pop(key, None)) is not None:
                job = Input(key, shard, cached, True)
            else:
                path = cache_path(self._config, shard)
                if shard.size_bytes > self.buffer.capacity:
                    return
                while not self.buffer.start(path, shard.size_bytes):
                    if not self._evict_one():
                        return
                if self._threads is None:
                    self._threads = ThreadPoolExecutor(
                        max_workers=self._config.download.workers
                    )
                self._state.downloading(key, path)
                job = Input(
                    key,
                    shard,
                    path,
                    True,
                    self._threads.submit(self._download, shard, path),
                )
            self.remaining.popleft()
            self._queued.append(job)

    def take(self, report: Callable[[], None]) -> Input:
        while True:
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
        if job.future is not None:
            job.future.result()
            self.buffer.downloaded(job.path)
            self._state.transition(job.key, "DOWNLOADED")
        elif not job.managed:
            validate_cached_shard(job.path, job.shard)

    def _download(self, shard: Shard, path: Path) -> None:
        self._stats.download_started()
        size = 0
        try:
            download(self._config, shard, path, self._stats.retry)
            size = shard.size_bytes
        finally:
            self._stats.download_finished(size)

    def discard(self, job: Input) -> None:
        if job.managed:
            remove_owned(job.path, part_path(job.path))
            self.buffer.release(job.path)

    def close(self) -> None:
        if self._threads:
            self._threads.shutdown(wait=True, cancel_futures=True)
