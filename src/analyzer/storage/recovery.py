from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING

from analyzer.dataset.downloader import DownloadError, validate_cached_shard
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


def _valid_size(artifact: Artifact, path: Path, rows: int, provenance: str) -> int:
    try:
        return artifact.validate(path, rows, provenance)
    except FileNotFoundError, ValueError:
        return 0


def _settle(row: dict, artifacts: list[tuple[Artifact, int]]) -> bool:
    if len(artifacts) != (2 if row["language"] == "Python" else 1):
        return False
    committing = row["status"] == "COMMITTING"
    promote = []
    total = 0
    provenance = row["output_provenance"]
    for artifact, rows in artifacts:
        size = _valid_size(artifact, artifact.final, rows, provenance)
        if not size and committing:
            size = _valid_size(artifact, artifact.temp, rows, provenance)
            promote.append(artifact)
        if not size:
            return False
        total += size
    if total != row["output_bytes"]:
        return False
    if committing:
        publish(promote)
        # The last process might have died just after renaming a file.
        for directory in {artifact.final.parent for artifact, _ in artifacts}:
            sync_directory(directory)
    return True


def validate_completed(row: dict) -> None:
    if not _settle(row, _artifacts(row)):
        raise StaleOutputsError(
            row["artifact_key"], "completed artifacts do not match the checkpoint"
        )


def _reconcile(
    config: Config, state: State, stale: dict[str, StaleOutputsError]
) -> int:
    removed = 0
    for row in state.records(active_only=False):
        key, status = row["artifact_key"], row["status"]
        cached = Path(row["cache_path"]) if row["cache_path"] else None
        artifacts = _artifacts(row)
        settled = False
        if status in {"COMMITTING", "COMPLETED"}:
            if not row["active"] and row["output_provenance"] is None:
                # Do not garbage-collect outputs from a legacy study.
                continue
            if row["active"]:
                try:
                    require_provenance(config, shard_from_row(row), row)
                    settled = _settle(row, artifacts)
                except StaleOutputsError as exc:
                    stale[key] = exc
                    # Reuse will fail explicitly; incompatible files stay in place.
                    continue
        if not row["active"] or status == "FAILED":
            removed += remove_owned(
                *(path for a, _ in artifacts for path in (a.temp, a.final))
            )
            if cached:
                removed += remove_owned(cached, part_path(cached))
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
        if status == "PENDING":
            continue

        removed += remove_owned(
            *(path for a, _ in artifacts for path in (a.temp, a.final))
        )
        # Only a complete download, atomically renamed by the downloader, is
        # reusable. A .part file may consist of arbitrary partially filled ranges.
        if cached:
            removed += remove_owned(part_path(cached))
            try:
                validate_cached_shard(cached, shard_from_row(row))
            except FileNotFoundError, DownloadError:
                removed += remove_owned(cached)
            else:
                if status != "DOWNLOADED":
                    state.reset(key, "DOWNLOADED")
                continue
        state.reset(key, "PENDING")
    return removed


def reconcile(config: Config, state: State) -> dict[str, StaleOutputsError]:
    stale: dict[str, StaleOutputsError] = {}
    _reconcile(config, state, stale)
    return stale


def cleanup(config: Config, state: State) -> int:
    return _reconcile(config, state, {})
