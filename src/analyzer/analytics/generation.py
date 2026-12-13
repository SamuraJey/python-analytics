import fcntl
import json
import os
import re
import stat
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from functools import lru_cache
from hashlib import file_digest, sha256
from pathlib import Path
from shutil import rmtree
from tempfile import NamedTemporaryFile, TemporaryDirectory

from analyzer.analytics.queries import (
    BASE_CORE_REPORT_NAMES,
    CORE_REPORT_NAMES,
    EXTENDED_REPORT_NAMES,
    FILE_COUNT_CORE_REPORT_NAMES,
    SOURCE_REPORT_NAMES,
    THRESHOLD_CORE_REPORT_NAMES,
)
from analyzer.storage.state import ensure_directory, sync_directory

AGGREGATION_VERSION = "repository-reports-v3"
DIAGNOSTIC_REPORT_NAMES = (
    "dataset_coverage",
    "quantiles",
    "distributions",
    "top_files",
    "sensitivity",
    "classification",
    "expansion",
    "trajectory",
    "spearman",
)

_REPORT_STREAMS = {
    "core": ("CURRENT", CORE_REPORT_NAMES),
    "extended": ("EXTENDED_CURRENT", EXTENDED_REPORT_NAMES),
}
_DIAGNOSTICS_POINTER = "DIAGNOSTICS_CURRENT"
_DIGEST = re.compile(r"[0-9a-f]{64}")
_CATALOG = "catalog.json"
_METADATA = "metadata.json"


def _is_digest(value: object) -> bool:
    return isinstance(value, str) and _DIGEST.fullmatch(value) is not None


def _identity(metadata: dict) -> str:
    return sha256(
        json.dumps(metadata, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()


def _artifact_names(reports: tuple[str, ...]) -> set[str]:
    return {_METADATA, *(f"{name}.parquet" for name in reports)}


def _signature(info: os.stat_result) -> tuple[int, ...]:
    return (
        info.st_dev,
        info.st_ino,
        info.st_mode,
        info.st_size,
        info.st_mtime_ns,
        info.st_ctime_ns,
    )


def _regular_file(path: Path) -> os.stat_result:
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode):
        raise ValueError(f"Not a regular file: {path.name}")
    return info


def _digest_file(path: Path, signature: tuple[int, ...], *, sync: bool = False) -> str:
    with path.open("rb") as stream:
        if _signature(os.fstat(stream.fileno())) != signature:
            raise ValueError(f"File changed while opening: {path.name}")
        digest = file_digest(stream, "sha256").hexdigest()
        if sync:
            os.fsync(stream.fileno())
    if _signature(path.lstat()) != signature:
        raise ValueError(f"File changed while hashing: {path.name}")
    return digest


_verified_digest = lru_cache(maxsize=512)(_digest_file)


def _check_names(directory: Path, expected: set[str]) -> None:
    if not stat.S_ISDIR(directory.lstat().st_mode):
        raise ValueError("Generation is not a directory")
    observed = {file.name for file in directory.iterdir()}
    if observed != expected:
        raise ValueError(
            f"Inventory mismatch (missing {sorted(expected - observed)}, "
            f"unexpected {sorted(observed - expected)})"
        )


def _invalid_generation(directory: Path, reason: Exception) -> ValueError:
    command = (
        "audit"
        if directory.parent.name == "diagnostics"
        else f"aggregate --mode {directory.parent.name}"
    )
    return ValueError(
        f"Incomplete or corrupt report generation {directory}: {reason}. "
        f"Move the affected generation aside and rerun {command}; "
        "do not copy individual artifacts into a published generation."
    )


def _validate(
    directory: Path,
    reports: tuple[str, ...],
    *,
    verify: bool = False,
    allow_legacy_core: bool = False,
) -> tuple[dict, int]:
    try:
        if not stat.S_ISDIR(directory.lstat().st_mode):
            raise ValueError("Generation is not a directory")
        catalog = directory / _CATALOG
        total = _regular_file(catalog).st_size
        artifacts = json.loads(catalog.read_bytes())
        if allow_legacy_core and isinstance(artifacts, dict):
            for previous in (
                BASE_CORE_REPORT_NAMES,
                THRESHOLD_CORE_REPORT_NAMES,
                FILE_COUNT_CORE_REPORT_NAMES,
                (*BASE_CORE_REPORT_NAMES, *SOURCE_REPORT_NAMES),
            ):
                if artifacts.keys() == _artifact_names(previous):
                    reports = previous
                    break
        expected = _artifact_names(reports)
        _check_names(directory, expected | {_CATALOG})
        if not isinstance(artifacts, dict) or artifacts.keys() != expected:
            raise ValueError("Catalog inventory mismatch")
        digest = _digest_file if verify else _verified_digest
        for name, description in artifacts.items():
            if (
                not isinstance(description, dict)
                or description.keys() != {"bytes", "sha256"}
                or type(description["bytes"]) is not int
                or not _is_digest(description["sha256"])
            ):
                raise ValueError(f"Invalid catalog entry: {name}")
            path = directory / name
            info = _regular_file(path)
            if (
                info.st_size != description["bytes"]
                or digest(path, _signature(info)) != description["sha256"]
            ):
                raise ValueError(f"SHA256 or size mismatch: {name}")
            total += info.st_size
        metadata = json.loads((directory / _METADATA).read_bytes())
        if (
            not isinstance(metadata, dict)
            or metadata.pop("generation_id", None) != directory.name
            or metadata.get("reports") != list(reports)
            or metadata.get("mode") != directory.parent.name
            or _identity(metadata) != directory.name
        ):
            raise ValueError("Generation metadata does not match its identity")
    except (OSError, ValueError) as exc:
        raise _invalid_generation(directory, exc) from exc
    metadata["generation_id"] = directory.name
    return metadata, total


def _report_stream(
    analytics_dir: Path, mode: str
) -> tuple[Path, Path, tuple[str, ...]]:
    if mode not in _REPORT_STREAMS:
        raise ValueError(f"Unsupported report mode: {mode}")
    pointer, reports = _REPORT_STREAMS[mode]
    return analytics_dir / pointer, analytics_dir / "generations" / mode, reports


def report_directory(
    analytics_dir: Path, *, mode: str = "core", verify: bool = False
) -> Path:
    """Pin a production report generation; verify=True forces fresh SHA256 reads."""
    pointer, generations, reports = _report_stream(analytics_dir, mode)
    try:
        generation_id = pointer.read_text(encoding="ascii").strip()
    except FileNotFoundError as exc:
        raise FileNotFoundError(
            f"No {mode} reports; run aggregate --mode {mode}."
        ) from exc
    except UnicodeError as exc:
        raise ValueError(f"Invalid {pointer}; rerun aggregate --mode {mode}.") from exc
    if not _is_digest(generation_id):
        raise ValueError(f"Invalid {pointer}; rerun aggregate --mode {mode}.")
    directory = generations / generation_id
    if not directory.exists() and (generations.parent / generation_id).is_dir():
        raise ValueError(
            f"{pointer} points to historical reports, not a production catalog; "
            f"run aggregate --mode {mode}."
        )
    _validate(directory, reports, verify=verify, allow_legacy_core=mode == "core")
    return directory


def _diagnostic_index(pointer: Path) -> list[tuple[str, str]]:
    try:
        payload = json.loads(pointer.read_bytes())
    except FileNotFoundError:
        return []
    except ValueError as exc:
        raise ValueError(f"Invalid {pointer}; move it aside and rerun audit.") from exc
    if (
        not isinstance(payload, list)
        or any(
            not isinstance(row, list)
            or len(row) != 2
            or not all(_is_digest(value) for value in row)
            for row in payload
        )
        or len({row[1] for row in payload}) != len(payload)
    ):
        raise ValueError(f"Invalid {pointer}; move it aside and rerun audit.")
    return [tuple(row) for row in payload]


def _diagnostic_metadata(
    directory: Path, core: str, *, verify: bool = False
) -> tuple[dict, int]:
    metadata, size = _validate(directory, DIAGNOSTIC_REPORT_NAMES, verify=verify)
    if metadata.get("core_generation") != core:
        raise _invalid_generation(
            directory, ValueError("Core generation does not match")
        )
    return metadata, size


def diagnostic_directory(
    analytics_dir: Path, pinned_report_dir: Path, *, verify: bool = False
) -> Path:
    """Resolve diagnostics only for the already-pinned core generation."""
    for core, generation_id in _diagnostic_index(analytics_dir / _DIAGNOSTICS_POINTER):
        if core == pinned_report_dir.name:
            directory = analytics_dir / "generations" / "diagnostics" / generation_id
            _diagnostic_metadata(directory, core, verify=verify)
            return directory
    raise FileNotFoundError(
        f"No diagnostics for core generation {pinned_report_dir.name}; run audit."
    )


@contextmanager
def _publication_lock(analytics_dir: Path) -> Iterator[None]:
    ensure_directory(analytics_dir)
    with (analytics_dir / ".publication.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        yield


def _publish_current(pointer: Path, payload: bytes) -> None:
    prefix = f".{pointer.name.lower()}-"
    for stale in pointer.parent.glob(f"{prefix}*"):
        stale.unlink()
    try:
        current = pointer.read_bytes()
    except FileNotFoundError:
        current = b""
    if current != payload:
        with NamedTemporaryFile(
            prefix=prefix, dir=pointer.parent, delete=False
        ) as stream:
            temporary = Path(stream.name)
            try:
                stream.write(payload)
                stream.flush()
                os.fsync(stream.fileno())
                temporary.replace(pointer)
            finally:
                temporary.unlink(missing_ok=True)
    sync_directory(pointer.parent)


def _check_budget(size: int, max_report_bytes: int) -> None:
    if size > max_report_bytes:
        raise ValueError(
            f"Report generation requires {size:,} bytes, exceeding "
            f"analytics.max_report_bytes ({max_report_bytes:,}); "
            "increase the budget or use a smaller scope."
        )


def _commit(
    generations: Path,
    reports: tuple[str, ...],
    metadata: dict,
    build_reports: Callable[[Path], None],
    max_report_bytes: int,
) -> tuple[Path, int]:
    metadata = {**metadata, "mode": generations.name, "reports": list(reports)}
    generation_id = _identity(metadata)
    result = generations / generation_id
    ensure_directory(generations)
    for stale in generations.glob(".generation-*"):
        rmtree(stale)
    if result.exists() or result.is_symlink():
        _, size = _validate(result, reports)
        _check_budget(size, max_report_bytes)
    else:
        with TemporaryDirectory(prefix=".generation-", dir=generations) as temporary:
            staging = Path(temporary)
            build_reports(staging)
            (staging / _METADATA).write_text(
                json.dumps({**metadata, "generation_id": generation_id}, indent=2)
                + "\n",
                encoding="utf-8",
            )
            expected = _artifact_names(reports)
            try:
                _check_names(staging, expected)
                artifacts = {}
                for name in sorted(expected):
                    path = staging / name
                    info = _regular_file(path)
                    artifacts[name] = {
                        "bytes": info.st_size,
                        "sha256": _digest_file(path, _signature(info), sync=True),
                    }
            except (OSError, ValueError) as exc:
                raise ValueError(
                    f"Cannot publish incomplete report set: {exc}"
                ) from exc
            catalog = staging / _CATALOG
            with catalog.open("wb") as stream:
                stream.write(json.dumps(artifacts, indent=2).encode() + b"\n")
                stream.flush()
                os.fsync(stream.fileno())
                size = stream.tell() + sum(item["bytes"] for item in artifacts.values())
            _check_budget(size, max_report_bytes)
            sync_directory(staging)
            staging.rename(result)
        _, size = _validate(result, reports)
    sync_directory(generations)
    return result, size


def _generation_dirs(generations: Path) -> Iterator[Path]:
    return (
        directory
        for directory in generations.iterdir()
        if _is_digest(directory.name) and stat.S_ISDIR(directory.lstat().st_mode)
    )


def _retained(
    newest_first: Iterator[tuple[Path, int]],
    retain_generations: int,
    max_report_bytes: int,
) -> set[Path]:
    keep: set[Path] = set()
    for path, size in newest_first:
        if size <= max_report_bytes:
            keep.add(path)
            if len(keep) == retain_generations:
                break
            max_report_bytes -= size
    return keep


def _prune(generations: Path, keep: set[Path]) -> None:
    removed = False
    for directory in _generation_dirs(generations):
        if directory not in keep:
            rmtree(directory)
            removed = True
    if removed:
        sync_directory(generations)


def publish_generation(
    analytics_dir: Path,
    metadata: dict,
    build_reports: Callable[[Path], None],
    *,
    mode: str = "core",
    retain_generations: int = 2,
    max_report_bytes: int = 2 * 1024**3,
) -> Path:
    """Commit a complete generation and only then advance that mode's pointer."""
    pointer, generations, reports = _report_stream(analytics_dir, mode)
    with _publication_lock(analytics_dir):
        result, size = _commit(
            generations, reports, metadata, build_reports, max_report_bytes
        )
        try:
            previous = pointer.read_bytes().strip()
        except FileNotFoundError:
            previous = b""
        older = sorted(
            (path for path in _generation_dirs(generations) if path != result),
            key=lambda path: (path.name.encode() == previous, path.stat().st_mtime_ns),
            reverse=True,
        )

        def sizes() -> Iterator[tuple[Path, int]]:
            yield result, size
            for directory in older:
                yield (
                    directory,
                    sum(entry.lstat().st_size for entry in directory.iterdir()),
                )

        keep = _retained(sizes(), retain_generations, max_report_bytes)
        _publish_current(pointer, f"{result.name}\n".encode("ascii"))
        _prune(generations, keep)
    return result


def publish_diagnostics(
    analytics_dir: Path,
    pinned_report_dir: Path,
    metadata: dict,
    build_reports: Callable[[Path, Path | None], None],
    select_predecessor: Callable[[list[tuple[Path, dict]]], Path | None],
    *,
    retain_generations: int,
    max_report_bytes: int,
) -> Path:
    """Publish diagnostics and an index keyed by exact core generation, together."""
    pointer = analytics_dir / _DIAGNOSTICS_POINTER
    generations = analytics_dir / "generations" / "diagnostics"
    with _publication_lock(analytics_dir):
        if report_directory(analytics_dir) != pinned_report_dir:
            raise ValueError(
                "Core reports changed before audit publication; rerun audit."
            )
        history = []
        for core, generation_id in _diagnostic_index(pointer):
            path = generations / generation_id
            if path.exists() or path.is_symlink():
                previous, size = _diagnostic_metadata(path, core)
                history.append((path, previous, size))
        predecessor = select_predecessor([(path, meta) for path, meta, _ in history])
        metadata = {**metadata, "core_generation": pinned_report_dir.name}
        result, size = _commit(
            generations,
            DIAGNOSTIC_REPORT_NAMES,
            metadata,
            lambda directory: build_reports(directory, predecessor),
            max_report_bytes,
        )
        ordered = [(result, pinned_report_dir.name, size)] + [
            (path, meta["core_generation"], old_size)
            for path, meta, old_size in history
            if path != result
        ]
        keep = _retained(
            ((path, size) for path, _, size in ordered),
            retain_generations,
            max_report_bytes,
        )
        payload = [[core, path.name] for path, core, _ in ordered if path in keep]
        _publish_current(pointer, json.dumps(payload).encode() + b"\n")
        _prune(generations, keep)
    return result
