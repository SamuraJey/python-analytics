from __future__ import annotations

import json
import os
import stat
from hashlib import file_digest
from pathlib import Path
from tempfile import mkdtemp
from typing import TYPE_CHECKING

import pyarrow as pa

from analyzer.dataset.discovery import _has_source_version
from analyzer.dataset.downloader import InvalidCachedSource, verify_cached_digest
from analyzer.storage.parquet import Artifact, publish
from analyzer.storage.provenance import StaleOutputsError, require_provenance
from analyzer.storage.state import shard_from_row, sync_directory

if TYPE_CHECKING:
    from analyzer.config import Config
    from analyzer.storage.state import State


def part_path(path: Path) -> Path:
    return path.with_suffix(".parquet.part")


def remove_owned(*paths: Path) -> int:
    removed = 0
    directories = set()
    try:
        for path in paths:
            try:
                path.unlink()
            except FileNotFoundError:
                continue
            removed += 1
            directories.add(path.parent)
    finally:
        for directory in directories:
            sync_directory(directory)
    return removed


def _artifacts(row: dict) -> list[tuple[Artifact, int]]:
    key = row["artifact_key"]
    return [
        (Artifact(Path(row[path]), kind, key), row[count])
        for path, kind, count in (
            ("output_path", "python", "processed_rows"),
            ("manifest_path", "manifests", "manifest_rows"),
        )
        if row[path]
    ]


def _witness(info: os.stat_result) -> tuple[int, int, int, int, int]:
    return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns


def _identity(path: Path, key: str) -> tuple[int, int, int, int, int]:
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode):
        raise StaleOutputsError(key, f"{path} is not a regular file")
    return _witness(info)


def _hash(path: Path, key: str, before: tuple[int, ...]) -> str:
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as stream:
        if _witness(os.fstat(fd)) == before:
            digest = file_digest(stream, "sha256").hexdigest()
            if _witness(os.fstat(fd)) == before == _identity(path, key):
                return digest
    raise StaleOutputsError(key, f"{path} changed during verification")


def _seal_artifacts(row: dict, output_bytes: int) -> str:
    key = row["artifact_key"]
    sealed = {}
    for artifact, _ in _expected_artifacts(row):
        witness = _identity(artifact.temp, key)
        sealed[artifact.kind] = (_hash(artifact.temp, key, witness), witness)
    if sum(witness[2] for _, witness in sealed.values()) != output_bytes:
        raise StaleOutputsError(key, "artifact sizes differ before publication")
    return json.dumps(sealed, separators=(",", ":"))


def _expected_artifacts(row: dict) -> list[tuple[Artifact, int]]:
    artifacts = _artifacts(row)
    expected = {"python", "manifests"} if row["language"] == "Python" else {"manifests"}
    if {artifact.kind for artifact, _ in artifacts} != expected:
        raise StaleOutputsError(
            row["artifact_key"], "checkpoint lacks expected artifact paths"
        )
    return artifacts


def _integrity(row: dict, artifacts: list[tuple[Artifact, int]]) -> dict:
    encoded = row["output_integrity"]
    key = row["artifact_key"]
    if encoded is None:
        raise StaleOutputsError(key, "legacy output has no artifact SHA-256 digests")
    try:
        records = json.loads(encoded)
        if not isinstance(records, dict) or records.keys() != {
            artifact.kind for artifact, _ in artifacts
        }:
            raise ValueError
        for digest, witness in records.values():
            if (
                not isinstance(digest, str)
                or len(digest) != 64
                or len(bytes.fromhex(digest)) != 32
                or not isinstance(witness, list)
                or len(witness) != 5
                or any(type(value) is not int for value in witness)
            ):
                raise ValueError
    except ValueError, TypeError:
        raise StaleOutputsError(key, "invalid artifact SHA-256 checkpoint") from None
    return records


def _mismatch(
    artifact: Artifact, path: Path, rows: int, provenance: str
) -> StaleOutputsError:
    reason = f"{path} SHA-256 differs from checkpoint"
    try:
        artifact.validate(path, rows, provenance)
    except StaleOutputsError as error:
        reason += f" ({error.reason})"
    except OSError, ValueError, pa.ArrowException:
        pass
    return StaleOutputsError(artifact.key, reason)


def _check_artifacts(
    row: dict, *, recover: bool = False, full: bool = False
) -> tuple[str | None, list[Path]]:
    key = row["artifact_key"]
    artifacts = _expected_artifacts(row)
    integrity = _integrity(row, artifacts)
    committing = row["status"] == "COMMITTING"
    promote = []
    missing = []
    changed = False
    total = 0
    for artifact, rows in artifacts:
        path = artifact.final
        try:
            try:
                witness = _identity(path, key)
            except FileNotFoundError:
                if not committing:
                    raise
                path = artifact.temp
                witness = _identity(path, key)
                promote.append(artifact)
        except FileNotFoundError:
            missing.append(artifact.final)
            continue
        except OSError:
            raise StaleOutputsError(key, f"could not stat {path}") from None
        digest, previous = integrity[artifact.kind]
        same_file = tuple(previous) == witness
        if full or not same_file:
            try:
                actual = _hash(path, key, witness)
            except OSError:
                raise StaleOutputsError(key, f"could not verify {path}") from None
            if actual != digest:
                raise _mismatch(artifact, path, rows, row["output_provenance"])
            if not same_file:
                integrity[artifact.kind][1] = witness
                changed = True
        total += witness[2]
    if missing:
        return None, missing
    if total != row["output_bytes"]:
        raise StaleOutputsError(key, "artifact sizes differ from checkpoint")
    if recover and committing:
        publish(promote)
        # A rename can change ctime. Keep the checked witness; the next reuse
        # will rehash a promoted file rather than trust a new, unchecked identity.
        # The last process might have died just after renaming a file.
        for directory in {artifact.final.parent for artifact, _ in artifacts}:
            sync_directory(directory)
    return json.dumps(integrity, separators=(",", ":")) if changed else None, []


def _archive_outputs(row: dict) -> None:
    archives = {}
    for artifact, _ in _artifacts(row):
        for path in (artifact.temp, artifact.final):
            try:
                path.lstat()
            except FileNotFoundError:
                continue
            archive = archives.get(path.parent)
            if archive is None:
                archive = Path(mkdtemp(prefix=".stale-shard-", dir=path.parent))
                sync_directory(path.parent)
                archives[path.parent] = archive
            path.rename(archive / f"{path.name}.saved")
            sync_directory(archive)
            sync_directory(path.parent)


def _finish_requeue(state: State, row: dict) -> None:
    _archive_outputs(row)
    if row["cache_path"]:
        cached = Path(row["cache_path"])
        remove_owned(cached, part_path(cached))
    state.reset(row["artifact_key"], "PENDING")


def _reconcile(
    config: Config,
    state: State,
    stale: dict[str, StaleOutputsError],
    *,
    preserve_completed: bool = False,
) -> int:
    removed = 0
    for row in state.records(active_only=False):
        key, status = row["artifact_key"], row["status"]
        cached = Path(row["cache_path"]) if row["cache_path"] else None
        artifacts = _artifacts(row)
        if status == "REQUEUEING":
            _finish_requeue(state, row)
            continue
        if (
            row["active"]
            and status not in {"COMMITTING", "COMPLETED"}
            and config.dataset.local_dir is None
            and not _has_source_version(row["source_version"])
        ):
            stale[key] = StaleOutputsError(
                key,
                f"bucket shard {row['remote_path']} has no source version; rediscover it",
            )
            continue
        settled = False
        if status in {"COMMITTING", "COMPLETED"}:
            try:
                require_provenance(config, shard_from_row(row), row)
                updated, missing = _check_artifacts(row, recover=bool(row["active"]))
            except StaleOutputsError as exc:
                if row["active"]:
                    stale[key] = exc
                # Do not remove corrupt, legacy, or incompatible files.
                continue
            if (
                missing
                and preserve_completed
                and row["active"]
                and status == "COMPLETED"
            ):
                stale[key] = StaleOutputsError(
                    key, f"missing artifact: {', '.join(map(str, missing))}"
                )
                continue
            if updated is not None and row["active"]:
                state._save_integrity(key, updated)
            settled = not missing
        if not row["active"] or status in {"FAILED", "PENDING"}:
            if cached or artifacts:
                removed += remove_owned(
                    *(path for a, _ in artifacts for path in (a.temp, a.final))
                )
                if cached:
                    removed += remove_owned(cached, part_path(cached))
                if row["active"]:
                    # Failure metadata survives cleanup, including requeue
                    # interrupted after it changed FAILED to PENDING.
                    state.reset(key, status, error=row["error"])
            if not row["active"]:
                state.drop_inactive(key)
            continue
        if settled:
            if status == "COMMITTING":
                state.transition(key, "COMPLETED")
            removed += remove_owned(*(artifact.temp for artifact, _ in artifacts))
            if cached:
                removed += remove_owned(cached, part_path(cached))
            continue

        removed += remove_owned(
            *(path for a, _ in artifacts for path in (a.temp, a.final))
        )
        # A final path can exist before the SQLite commit. Without its receipt,
        # neither that path nor a .part file is evidence of a valid download.
        if cached:
            removed += remove_owned(part_path(cached))
            try:
                state.verified_cache[key] = verify_cached_digest(
                    cached, shard_from_row(row), row["cache_sha256"]
                )
            except OSError, InvalidCachedSource:
                removed += remove_owned(cached)
            else:
                if status != "DOWNLOADED":
                    state.reset(key, "DOWNLOADED")
                continue
        state.reset(key, "PENDING")
    return removed


def reconcile(
    config: Config, state: State, *, preserve_completed: bool = False
) -> dict[str, StaleOutputsError]:
    stale: dict[str, StaleOutputsError] = {}
    _reconcile(config, state, stale, preserve_completed=preserve_completed)
    return stale


def cleanup(config: Config, state: State) -> int:
    return _reconcile(config, state, {})
