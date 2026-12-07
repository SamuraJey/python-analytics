from __future__ import annotations

import fcntl
import hashlib
import json
import os
import sqlite3
import stat
from contextlib import ExitStack, closing
from pathlib import Path
from time import time
from typing import TYPE_CHECKING, Self

from analyzer.dataset.discovery import _has_source_version
from analyzer.models import Shard
from analyzer.storage.provenance import StaleOutputsError, require_provenance

if TYPE_CHECKING:
    from collections.abc import Iterable

    from analyzer.config import Config
    from analyzer.dataset.downloader import CacheWitness, DownloadReceipt
    from analyzer.failures import ShardFailure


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
    return _cache_path(config, artifact_key(shard))


def _cache_path(config: Config, key: str) -> Path:
    return config.storage.cache_dir.resolve() / f"shard-{key}.parquet"


def shard_from_row(row: dict) -> Shard:
    return Shard(*(row[column] for column in _SHARD_FIELDS))


_SHARD_FIELDS = ("shard_id", "remote_path", "language", "size_bytes", "source_version")
_PATH_FIELDS = ("output_path", "manifest_path", "cache_path")
_RETRY_COLUMNS = {
    "failure_kind": ("TEXT", None),
    "failure_details": ("TEXT", None),
    "automatic_attempts": ("INTEGER NOT NULL DEFAULT 0", 0),
    "last_attempt_at": ("REAL", None),
    "next_retry_at": ("REAL", None),
    "retry_exhausted": ("INTEGER NOT NULL DEFAULT 0", False),
    "retry_after": ("REAL", None),
}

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
    cache_sha256 TEXT,
    cache_digest_origin TEXT,
    processing_seconds REAL,
    error TEXT,
    output_provenance TEXT,
    output_integrity TEXT,
    updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE UNIQUE INDEX IF NOT EXISTS active_shard ON shards(shard_id) WHERE active = 1;
CREATE TABLE IF NOT EXISTS workflow (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    data TEXT NOT NULL
);
"""


class StateLocked(RuntimeError):
    def __init__(self) -> None:
        super().__init__("Another analyzer command holds the state lock.")


def _read_workflow(db: sqlite3.Connection) -> dict:
    row = db.execute("SELECT data FROM workflow WHERE id = 1").fetchone()
    return json.loads(row[0]) if row is not None else {}


class State:
    """Serialize CLI access across processes and journal file publication in SQLite."""

    def __init__(self, config: Config, *, lock_fd: int | None = None) -> None:
        self._config = config
        self._path = config.storage.state_db.resolve()
        self._inherited_lock_fd = lock_fd
        self._lock_fd: int | None = None

    @property
    def lock_fd(self) -> int:
        if self._lock_fd is None:
            raise RuntimeError("State must be open to inherit its lock")
        return self._lock_fd

    def _open_lock(self, stack: ExitStack) -> int:
        path = self._path.with_name(self._path.name + ".lock")
        if self._inherited_lock_fd is None:
            fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o666)
        else:
            try:
                # Duplication preserves the locked open file description. Never
                # unlock it explicitly: the supervisor may still own it.
                fd = os.dup(self._inherited_lock_fd)
            except OSError:
                raise ValueError("Invalid inherited state lock descriptor") from None
        stack.callback(os.close, fd)
        info = os.fstat(fd)
        try:
            path_info = path.lstat()
        except FileNotFoundError:
            raise ValueError(
                "State lock descriptor does not match the lock path"
            ) from None
        if not stat.S_ISREG(info.st_mode) or not os.path.samestat(info, path_info):
            raise ValueError("State lock descriptor does not match the lock path")
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise StateLocked from None
        return fd

    def __enter__(self) -> Self:
        ensure_directory(self._path.parent)
        with ExitStack() as stack:
            fd = self._open_lock(stack)
            self._db = sqlite3.connect(self._path)
            self.verified_cache: dict[str, CacheWitness] = {}
            stack.callback(self._db.close)
            self._db.row_factory = sqlite3.Row
            self._db.execute("PRAGMA journal_mode = WAL").close()
            self._db.execute("PRAGMA synchronous = FULL")
            self._upgrade()
            sync_directory(self._path.parent)
            self._resources = stack.pop_all()
            self._lock_fd = fd
        return self

    def __exit__(self, *_exc: object) -> None:
        try:
            self._resources.close()
        finally:
            self._lock_fd = None

    def _upgrade(self) -> None:
        with self._db:
            self._db.executescript("BEGIN IMMEDIATE;\n" + _SCHEMA)
            columns = {
                column["name"]
                for column in self._db.execute("PRAGMA table_info(shards)")
            }
            for name in (
                "output_provenance",
                "output_integrity",
                "cache_sha256",
                "cache_digest_origin",
            ):
                if name not in columns:
                    self._db.execute(f"ALTER TABLE shards ADD COLUMN {name} TEXT")
            for name, (definition, _) in _RETRY_COLUMNS.items():
                if name not in columns:
                    self._db.execute(
                        f"ALTER TABLE shards ADD COLUMN {name} {definition}"
                    )
            legacy = self._db.execute(
                """SELECT artifact_key, language, output_path, manifest_path, cache_path
                   FROM shards WHERE output_path GLOB '/*'
                       OR manifest_path GLOB '/*' OR cache_path GLOB '/*'"""
            ).fetchall()
            self._db.executemany(
                """UPDATE shards SET output_path = ?, manifest_path = ?, cache_path = ?
                   WHERE artifact_key = ?""",
                ((*self._portable_paths(row), row["artifact_key"]) for row in legacy),
            )

    def _relative(self, path: Path | None) -> str | None:
        return os.path.relpath(path, self._path.parent) if path is not None else None

    def _portable_paths(
        self, row: dict | sqlite3.Row
    ) -> tuple[str | None, str | None, str | None]:
        output, manifest, cache = (row[name] for name in _PATH_FIELDS)
        if not any(
            value and os.path.isabs(value) for value in (output, manifest, cache)
        ):
            return output, manifest, cache

        from analyzer.storage.parquet import artifact_paths

        key = row["artifact_key"]
        python, manifests = artifact_paths(self._config, key, row["language"])
        cached = _cache_path(self._config, key)

        def portable(value: str | None, expected: Path | None) -> str | None:
            if value is None or not os.path.isabs(value):
                return value
            if expected is None or Path(value).name != expected.name:
                raise ValueError(f"Unrecognized legacy artifact path for shard {key}")
            return self._relative(expected)

        return (
            portable(output, python),
            portable(manifest, manifests),
            portable(cache, cached),
        )

    def _row(self, record: sqlite3.Row) -> dict:
        row = dict(record)
        for name, value in zip(_PATH_FIELDS, self._portable_paths(row), strict=True):
            # Do not follow the artifact's final component: verification must
            # reject an unexpected symlink rather than inspect its target.
            row[name] = os.path.abspath(self._path.parent / value) if value else None
        if (details := row.get("failure_details")) is not None:
            row["failure_details"] = json.loads(details)
        if "retry_exhausted" in row:
            row["retry_exhausted"] = bool(row["retry_exhausted"])
        return row

    @classmethod
    def snapshot(cls, config: Config) -> dict:
        """Read a consistent status snapshot without the writer lock or migration."""
        state = cls(config)
        if not state._path.is_file():
            return {"rows": [], "workflow": {}}
        with closing(
            sqlite3.connect(state._path.as_uri() + "?mode=ro", uri=True)
        ) as db:
            db.row_factory = sqlite3.Row
            db.execute("BEGIN")
            tables = {
                name
                for (name,) in db.execute(
                    "SELECT name FROM sqlite_master WHERE type = 'table'"
                    " AND name IN ('shards', 'workflow')"
                )
            }
            rows = state._records(db, active_only=True) if "shards" in tables else []
            for row in rows:
                for name, (_, default) in _RETRY_COLUMNS.items():
                    row.setdefault(name, default)
            workflow = _read_workflow(db) if "workflow" in tables else {}
            return {"rows": rows, "workflow": workflow}

    def workflow(self) -> dict:
        return _read_workflow(self._db)

    def set_workflow(self, **changes: object) -> None:
        with self._db:
            self._db.execute("BEGIN IMMEDIATE")
            data = self.workflow()
            data.update(changes)
            self._db.execute(
                """INSERT INTO workflow (id, data) VALUES (1, ?)
                   ON CONFLICT(id) DO UPDATE SET data = excluded.data""",
                (json.dumps(data, separators=(",", ":")),),
            )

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
        return self._records(self._db, active_only=active_only)

    def _records(self, db: sqlite3.Connection, *, active_only: bool) -> list[dict]:
        active_filter = "WHERE active = 1" if active_only else ""
        return [
            self._row(row)
            for row in db.execute(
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
            yield self._row(record)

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
        _finish_requeue(self, self._row(record))

    def _save_integrity(self, key: str, integrity: str) -> None:
        with self._db:
            self._db.execute(
                "UPDATE shards SET output_integrity = ? WHERE artifact_key = ?",
                (integrity, key),
            )

    def downloading(self, key: str, path: Path) -> None:
        self.verified_cache.pop(key, None)
        with self._db:
            self._db.execute(
                """UPDATE shards SET status = 'DOWNLOADING', cache_path = ?, attempts = attempts + 1,
                   cache_sha256 = NULL, cache_digest_origin = NULL,
                   error = NULL, updated_at = CURRENT_TIMESTAMP WHERE artifact_key = ?""",
                (self._relative(path), key),
            )

    def downloaded(self, key: str, receipt: DownloadReceipt) -> None:
        origin = "upstream_sha256" if receipt.upstream_verified else "local_only"
        with self._db:
            self._db.execute(
                """UPDATE shards SET status = 'DOWNLOADED', cache_sha256 = ?, cache_digest_origin = ?,
                   error = NULL, updated_at = CURRENT_TIMESTAMP
                   WHERE artifact_key = ? AND status = 'DOWNLOADING'""",
                (receipt.sha256, origin, key),
            )

    def processing(self, key: str, python: Path | None, manifests: Path) -> None:
        with self._db:
            self._db.execute(
                """UPDATE shards SET status = 'PROCESSING', output_path = ?, manifest_path = ?,
                   error = NULL, updated_at = CURRENT_TIMESTAMP WHERE artifact_key = ?""",
                (self._relative(python), self._relative(manifests), key),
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
        integrity = _seal_artifacts(self._row(row), output_bytes)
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

    def begin_attempt(self, key: str) -> None:
        with self._db:
            self._db.execute(
                """UPDATE shards SET automatic_attempts = automatic_attempts + 1,
                   last_attempt_at = ?, updated_at = CURRENT_TIMESTAMP
                   WHERE artifact_key = ?""",
                (time(), key),
            )

    def fail(self, key: str, failure: ShardFailure, *, automatic: bool = False) -> None:
        now = time()
        with self._db:
            self._db.execute(
                """UPDATE shards SET status = 'FAILED', error = ?, failure_kind = ?,
                   failure_details = ?, retry_after = ?, next_retry_at = NULL,
                   retry_exhausted = 0,
                   last_attempt_at = CASE WHEN ? THEN COALESCE(last_attempt_at, ?)
                                          ELSE ? END,
                   updated_at = CURRENT_TIMESTAMP WHERE artifact_key = ?""",
                (
                    str(failure),
                    failure.kind,
                    json.dumps(failure.details, separators=(",", ":")),
                    failure.retry_after,
                    automatic,
                    now,
                    now,
                    key,
                ),
            )

    def retry(self, key: str) -> None:
        """Make a failed shard eligible again without erasing its failure history."""
        with self._db:
            self._db.execute(
                """UPDATE shards SET status = 'PENDING', next_retry_at = NULL,
                   retry_exhausted = 0, updated_at = CURRENT_TIMESTAMP
                   WHERE artifact_key = ? AND active = 1 AND status = 'FAILED'""",
                (key,),
            )

    def schedule_retry(self, key: str, when: float | None) -> None:
        with self._db:
            self._db.execute(
                """UPDATE shards SET next_retry_at = ?, retry_exhausted = ?,
                   updated_at = CURRENT_TIMESTAMP
                   WHERE artifact_key = ? AND active = 1 AND status = 'FAILED'""",
                (when, when is None, key),
            )

    def reset(self, key: str, status: str, *, error: str | None = None) -> None:
        if status != "DOWNLOADED":
            self.verified_cache.pop(key, None)
        with self._db:
            self._db.execute(
                """UPDATE shards SET status = ?, output_path = NULL, manifest_path = NULL,
                   cache_path = CASE WHEN ? = 'DOWNLOADED' THEN cache_path ELSE NULL END,
                   cache_sha256 = CASE WHEN ? = 'DOWNLOADED' THEN cache_sha256 ELSE NULL END,
                   cache_digest_origin = CASE WHEN ? = 'DOWNLOADED' THEN cache_digest_origin ELSE NULL END,
                   processed_rows = 0, failed_rows = 0, manifest_rows = 0, output_bytes = 0,
                   processing_seconds = NULL, output_provenance = NULL, output_integrity = NULL,
                   error = ?, updated_at = CURRENT_TIMESTAMP
                   WHERE artifact_key = ?""",
                (status, status, status, status, error, key),
            )

    def drop_inactive(self, key: str) -> None:
        with self._db:
            self._db.execute(
                "DELETE FROM shards WHERE artifact_key = ? AND active = 0", (key,)
            )
