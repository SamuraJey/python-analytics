import errno
import os
import shutil
from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event, Thread
from typing import Self

import psutil

from analyzer.config import Config
from analyzer.dataset.downloader import download
from analyzer.models import Shard
from analyzer.pipeline.orchestrator import run
from analyzer.storage.state import State, cache_path


@dataclass(frozen=True, slots=True)
class Measurement:
    workers: int
    files: int
    elapsed: float
    output_bytes: int
    peak_memory: int

    @property
    def files_per_second(self) -> float:
        return self.files / self.elapsed if self.elapsed else 0


class PeakMemory:
    def __init__(self) -> None:
        self.peak = 0
        self.stop = Event()
        self.root = psutil.Process()
        self.thread = Thread(target=self.measure, daemon=True)

    def measure(self) -> None:
        while True:
            total = 0
            for process in [self.root, *self.root.children(recursive=True)]:
                try:
                    memory = process.memory_full_info()
                    total += getattr(memory, "pss", memory.rss)
                except psutil.NoSuchProcess:
                    continue
            self.peak = max(self.peak, total)
            if self.stop.wait(0.1):
                return

    def __enter__(self) -> Self:
        self.thread.start()
        return self

    def __exit__(self, *_: object) -> None:
        self.stop.set()
        self.thread.join()


def _scratch_paths(config: Config) -> tuple[Path, Path]:
    key = sha256(os.fsencode(config.storage.state_db.resolve())).hexdigest()[:16]
    prefix = f".analyzer-benchmark-{key}"
    return (
        config.storage.cache_dir / f"{prefix}-sources",
        config.storage.output_dir / f"{prefix}-results",
    )


def cleanup_scratch(config: Config) -> int:
    """Remove only analyzer-owned workspaces under the caller's State lock."""
    removed = 0
    for path in _scratch_paths(config):
        marker = path / ".analyzer-owned"
        if (
            path.is_dir()
            and not path.is_symlink()
            and marker.is_file()
            and not marker.is_symlink()
        ):
            removed += sum(file.is_file() for file in path.rglob("*") if file != marker)
            shutil.rmtree(path)
    return removed


def _open_scratch(path: Path) -> None:
    path.mkdir(parents=True, exist_ok=True)
    if path.is_symlink() or any(path.iterdir()):
        raise RuntimeError(f"Benchmark scratch directory is already in use: {path}")
    (path / ".analyzer-owned").touch(exist_ok=False)


def benchmark(
    config: Config, shards: list[Shard], workers: list[int]
) -> list[Measurement]:
    """Benchmark pre-staged inputs under the caller's exclusive State lock."""
    cache = config.storage.cache_dir
    sources, output = _scratch_paths(config)
    cleanup_scratch(config)
    inputs = {}
    try:
        _open_scratch(sources)
        _open_scratch(output)
        occupied = sum(
            file.stat().st_size for file in cache.rglob("*") if file.is_file()
        )
        if occupied > config.download.max_cache_bytes:
            raise OSError(
                errno.ENOSPC, "The source buffer already exceeds its configured limit"
            )
        for shard in shards:
            target = cache_path(config, shard)
            if not target.is_file():
                if shard.size_bytes > min(
                    config.download.max_cache_bytes - occupied,
                    shutil.disk_usage(cache).free,
                ):
                    raise OSError(
                        errno.ENOSPC, "Benchmark inputs exceed available source buffer"
                    )
                target = sources / target.name
                download(config, shard, target, lambda: None)
                occupied += shard.size_bytes
            inputs[shard.shard_id] = target.resolve()
        results = []
        for count in workers:
            with TemporaryDirectory(prefix=".analyzer-bench-", dir=output) as directory:
                root = Path(directory)
                isolated = config.model_copy(
                    update={
                        "processing": config.processing.model_copy(
                            update={"workers": count}
                        ),
                        "storage": config.storage.model_copy(
                            update={
                                "cache_dir": root / "cache",
                                "output_dir": root / "results",
                                "state_db": root / "state.sqlite",
                            }
                        ),
                    }
                )
                with State(isolated) as state:
                    state.register(shards, sorted({shard.language for shard in shards}))
                    with PeakMemory() as memory:
                        stats = run(isolated, state, input_paths=inputs)
                if stats.completed != len(shards) or stats.failed or stats.blocked:
                    raise RuntimeError(
                        f"Benchmark failed for {count} workers; no ranking produced"
                    )
                results.append(
                    Measurement(
                        count,
                        stats.rows,
                        stats.elapsed,
                        stats.output_bytes,
                        memory.peak,
                    )
                )
        return results
    finally:
        cleanup_scratch(config)
