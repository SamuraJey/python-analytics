from __future__ import annotations

import fcntl
import hashlib
import json
import os
import sqlite3
from contextlib import ExitStack
from pathlib import Path
from typing import TYPE_CHECKING, Self

from analyzer.dataset.discovery import _has_source_version
from analyzer.models import Shard
from analyzer.storage.provenance import StaleOutputsError, require_provenance

if TYPE_CHECKING:
    from collections.abc import Iterable

    from analyzer.config import Config


def sync_directory(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def ensure_directory(path: Path) -> None:
    if not path.is_dir():
        ensure_directory(path.parent)
        path.mkdir(exist_ok=True)
        sync_directory(path.parent)


def artifact_key(shard: Shard) -> str:
    identity = (
        shard.shard_id,
        shard.remote_path,
        shard.language,
        shard.size_bytes,
        shard.source_version,
    )
    return hashlib.sha256(json.dumps(identity).encode()).hexdigest()


def cache_path(config: Config, shard: Shard) -> Path:
    return config.storage.cache_dir.resolve() / f"shard-{artifact_key(shard)}.parquet"


def shard_from_row(row: dict) -> Shard:
    return Shard(*(row[column] for column in _SHARD_FIELDS))


_SHARD_FIELDS = ("shard_id", "remote_path", "language", "size_bytes", "source_version")

_SCHEMA = """
CREATE TABLE IF NOT EXISTS shards (
    artifact_key TEXT PRIMARY KEY,
    shard_id TEXT NOT NULL,
    remote_path TEXT NOT NULL,
    language TEXT NOT NULL,
    size_bytes INTEGER NOT NULL,
    source_version TEXT,
    active INTEGER NOT NULL DEFAULT 1,
    status TEXT NOT NULL DEFAULT 'PENDING',
    attempts INTEGER NOT NULL DEFAULT 0,
    processed_rows INTEGER NOT NULL DEFAULT 0,
    failed_rows INTEGER NOT NULL DEFAULT 0,
    manifest_rows INTEGER NOT NULL DEFAULT 0,
    output_bytes INTEGER NOT NULL DEFAULT 0,
    output_path TEXT,
    manifest_path TEXT,
    cache_path TEXT,
    processing_seconds REAL,
    error TEXT,
    output_provenance TEXT,
    output_integrity TEXT,
    updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE UNIQUE INDEX IF NOT EXISTS active_shard ON shards(shard_id) WHERE active = 1;
"""


class StateLocked(RuntimeError):
    def __init__(self) -> None:
        super().__init__("Another analyzer command holds the state lock.")


class State:
    """Serialize CLI access across processes and journal file publication in SQLite."""

    def __init__(self, config: Config) -> None:
        self._config = config
        self._path = config.storage.state_db.resolve()

    def __enter__(self) -> Self:
        ensure_directory(self._path.parent)
        with ExitStack() as stack:
            lock = stack.enter_context(
                self._path.with_name(self._path.name + ".lock").open("a+b")
            )
            try:
                fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise StateLocked from None
            self._db = sqlite3.connect(self._path)
            stack.callback(self._db.close)
            self._db.row_factory = sqlite3.Row
            self._db.execute("PRAGMA journal_mode = WAL").close()
            self._db.execute("PRAGMA synchronous = FULL")
            self._db.executescript(_SCHEMA)
            columns = {
                column["name"]
                for column in self._db.execute("PRAGMA table_info(shards)")
            }
            with self._db:
                for name in ("output_provenance", "output_integrity"):
                    if name not in columns:
                        self._db.execute(f"ALTER TABLE shards ADD COLUMN {name} TEXT")
            sync_directory(self._path.parent)
            self._resources = stack.pop_all()
        return self

    def __exit__(self, *_exc: object) -> None:
        self._resources.close()

    def register(self, shards: Iterable[Shard], languages: Iterable[str]) -> None:
        selected = set(languages)

        def registrations() -> Iterable[tuple]:
            for shard in shards:
                if shard.language not in selected:
                    continue
                if self._config.dataset.local_dir is None and not _has_source_version(
                    shard.source_version
                ):
                    raise ValueError(
                        f"Bucket shard {shard.remote_path} has no source version"
                    )
                yield (
                    artifact_key(shard),
                    shard.shard_id,
                    shard.remote_path,
                    shard.language,
                    shard.size_bytes,
                    shard.source_version,
                )

        with self._db:
            self._db.executemany(
                "UPDATE shards SET active = 0 WHERE language = ? AND active = 1",
                ((language,) for language in selected),
            )
            self._db.executemany(
                """
                INSERT INTO shards (artifact_key, shard_id, remote_path, language, size_bytes, source_version)
                VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(artifact_key) DO UPDATE SET active = 1
                """,
                registrations(),
            )

    def records(self, *, active_only: bool = True) -> list[dict]:
        active_filter = "WHERE active = 1" if active_only else ""
        return [
            dict(row)
            for row in self._db.execute(
                f"SELECT * FROM shards {active_filter} ORDER BY language, remote_path, artifact_key"
            )
        ]

    def list_shards(self) -> list[Shard]:
        return [shard_from_row(row) for row in self.records()]

    def status(self) -> list[dict]:
        return self.records()

    def completed_outputs(self) -> dict[str, list[Path]]:
        outputs: dict[str, list[Path]] = {"python": [], "manifests": []}
        for row, _ in self._completed_rows():
            if row["output_path"] is not None:
                outputs["python"].append(Path(row["output_path"]))
            outputs["manifests"].append(Path(row["manifest_path"]))
        return outputs

    def completed_provenance(self) -> list[dict]:
        return [
            {"artifact_key": row["artifact_key"], **provenance}
            for row, provenance in self._completed_rows()
        ]

    def _output_rows(self, key: str | None = None) -> Iterable[dict]:
        query = """SELECT * FROM shards
                   WHERE active = 1 AND status IN ('COMPLETED', 'COMMITTING')"""
        args = ()
        if key is not None:
            query += " AND artifact_key = ?"
            args = (key,)
        for record in self._db.execute(
            query + " ORDER BY language, remote_path, artifact_key", args
        ):
            yield dict(record)

    def _verify_output(self, row: dict, *, full: bool = False) -> dict:
        from analyzer.storage.recovery import _check_artifacts

        key = row["artifact_key"]
        provenance = require_provenance(self._config, shard_from_row(row), row)
        updated, missing = _check_artifacts(row, full=full)
        if missing:
            paths = ", ".join(map(str, missing))
            raise StaleOutputsError(key, f"missing artifact: {paths}")
        if updated is not None:
            self._save_integrity(key, updated)
        return provenance

    def _completed_rows(self) -> Iterable[tuple[dict, dict]]:
        for row in self._output_rows():
            provenance = self._verify_output(row)
            if row["status"] == "COMMITTING":
                raise StaleOutputsError(
                    row["artifact_key"], "publication could not be recovered"
                )
            yield row, provenance

    def verify_outputs(self, key: str | None = None) -> dict[str, StaleOutputsError]:
        """Rehash active checkpoints, irrespective of their saved file identities."""
        stale = {}
        found = False
        for row in self._output_rows(key):
            found = True
            try:
                self._verify_output(row, full=True)
            except StaleOutputsError as error:
                stale[row["artifact_key"]] = error
        if key is not None and not found:
            raise ValueError(f"No active output checkpoint for shard {key}")
        return stale

    def requeue_invalid(self, key: str) -> None:
        """Archive existing artifacts of one invalid active shard and make it pending."""
        from analyzer.storage.recovery import _finish_requeue

        record = self._db.execute(
            "SELECT * FROM shards WHERE active = 1 AND artifact_key = ?", (key,)
        ).fetchone()
        if record is None or record["status"] not in {
            "COMMITTING",
            "COMPLETED",
            "REQUEUEING",
        }:
            raise ValueError(f"No active output checkpoint for shard {key}")
        if record["status"] != "REQUEUEING":
            if key not in self.verify_outputs(key):
                raise ValueError(f"Shard {key} has valid outputs; not requeued")
            self.transition(key, "REQUEUEING")
        _finish_requeue(self, dict(record))

    def _save_integrity(self, key: str, integrity: str) -> None:
        with self._db:
            self._db.execute(
                "UPDATE shards SET output_integrity = ? WHERE artifact_key = ?",
                (integrity, key),
            )

    def downloading(self, key: str, path: Path) -> None:
        with self._db:
            self._db.execute(
                """UPDATE shards SET status = 'DOWNLOADING', cache_path = ?, attempts = attempts + 1,
                   error = NULL, updated_at = CURRENT_TIMESTAMP WHERE artifact_key = ?""",
                (str(path), key),
            )

    def processing(self, key: str, python: Path | None, manifests: Path) -> None:
        with self._db:
            self._db.execute(
                """UPDATE shards SET status = 'PROCESSING', output_path = ?, manifest_path = ?,
                   error = NULL, updated_at = CURRENT_TIMESTAMP WHERE artifact_key = ?""",
                (str(python) if python else None, str(manifests), key),
            )

    def committing(
        self,
        key: str,
        rows: int,
        failed_rows: int,
        manifest_rows: int,
        output_bytes: int,
        processing_seconds: float,
        provenance: str,
    ) -> None:
        from analyzer.storage.recovery import _seal_artifacts

        row = self._db.execute(
            "SELECT * FROM shards WHERE artifact_key = ?", (key,)
        ).fetchone()
        integrity = _seal_artifacts(dict(row), output_bytes)
        with self._db:
            self._db.execute(
                """UPDATE shards SET status = 'COMMITTING', processed_rows = ?, failed_rows = ?,
                   manifest_rows = ?, output_bytes = ?, processing_seconds = ?,
                   output_provenance = ?, output_integrity = ?, updated_at = CURRENT_TIMESTAMP
                   WHERE artifact_key = ?""",
                (
                    rows,
                    failed_rows,
                    manifest_rows,
                    output_bytes,
                    processing_seconds,
                    provenance,
                    integrity,
                    key,
                ),
            )

    def transition(self, key: str, status: str, *, error: str | None = None) -> None:
        with self._db:
            self._db.execute(
                """UPDATE shards SET status = ?, error = ?, updated_at = CURRENT_TIMESTAMP
                   WHERE artifact_key = ?""",
                (status, error, key),
            )

    def reset(self, key: str, status: str, *, error: str | None = None) -> None:
        with self._db:
            self._db.execute(
                """UPDATE shards SET status = ?, output_path = NULL, manifest_path = NULL,
                   cache_path = CASE WHEN ? = 'DOWNLOADED' THEN cache_path ELSE NULL END,
                   processed_rows = 0, failed_rows = 0, manifest_rows = 0, output_bytes = 0,
                   processing_seconds = NULL, output_provenance = NULL, output_integrity = NULL,
                   error = ?, updated_at = CURRENT_TIMESTAMP
                   WHERE artifact_key = ?""",
                (status, status, error, key),
            )

    def drop_inactive(self, key: str) -> None:
        with self._db:
            self._db.execute(
                "DELETE FROM shards WHERE artifact_key = ? AND active = 0", (key,)
            )
