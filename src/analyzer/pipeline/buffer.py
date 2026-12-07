from __future__ import annotations

from shutil import disk_usage
from typing import TYPE_CHECKING

from analyzer.storage.recovery import part_path

if TYPE_CHECKING:
    from pathlib import Path


def _size(path: Path) -> int:
    try:
        return path.stat().st_size
    except FileNotFoundError:
        return 0


class DiskBuffer:
    def __init__(self, directory: Path, capacity: int, min_free_bytes: int = 0) -> None:
        self.directory = directory
        self.capacity = capacity
        self.min_free_bytes = min_free_bytes
        self._claims: dict[Path, int] = {}
        self._downloading: set[Path] = set()
        self.reserved_bytes = 0

    def track(self, path: Path, size: int) -> None:
        self._claims[path] = size
        self.reserved_bytes += size

    def _written(self, path: Path) -> int:
        if path not in self._downloading:
            return self._claims[path]
        # A rename could occur between the two stats. These are the same
        # allocation, so do not count it twice.
        return max(_size(part_path(path)), _size(path))

    @property
    def actual_bytes(self) -> int:
        return sum(self._written(path) for path in self._claims)

    def start(self, path: Path, size: int) -> bool:
        if self.reserved_bytes + size > self.capacity:
            return False
        remaining = sum(
            max(0, self._claims[p] - self._written(p)) for p in self._downloading
        )
        if disk_usage(self.directory).free < self.min_free_bytes + remaining + size:
            return False
        self.track(path, size)
        self._downloading.add(path)
        return True

    def downloaded(self, path: Path) -> None:
        self._downloading.remove(path)

    def release(self, path: Path) -> None:
        self.reserved_bytes -= self._claims.pop(path)
        self._downloading.discard(path)
