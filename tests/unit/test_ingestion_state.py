import os
import sqlite3
import subprocess
import sys
from contextlib import closing
from hashlib import sha256
from shutil import copytree

import pyarrow as pa
import pytest

from analyzer.config import Config, Storage
from analyzer.dataset.downloader import DownloadReceipt, cache_witness
from analyzer.failures import FailureKind, ShardFailure
from analyzer.models import Shard
from analyzer.storage import state as state_module
from analyzer.storage.parquet import ResultWriter, artifact_paths, publish
from analyzer.storage.provenance import encode_provenance
from analyzer.storage.recovery import part_path, reconcile
from analyzer.storage.state import State, StateLocked, artifact_key, cache_path


def _config(root, *, results="artifacts", cache="sources"):
    return Config(
        storage=Storage(
            state_db=root / "journal" / "state.sqlite",
            output_dir=root / results,
            cache_dir=root / cache,
        )
    )


def _shard(name):
    return Shard(name, f"contents/language=Python/{name}.parquet", "Python", 3, "v1")


def _downgrade(db):
    for name in (
        "failure_kind",
        "failure_details",
        "automatic_attempts",
        "last_attempt_at",
        "next_retry_at",
        "retry_exhausted",
        "retry_after",
    ):
        db.execute(f"ALTER TABLE shards DROP COLUMN {name}")
    db.execute("DROP TABLE workflow")


def test_copied_legacy_workspace_reuses_verified_checkpoint(tmp_path):
    original = tmp_path / "old"
    config = _config(original)
    shard = _shard("one")
    key = artifact_key(shard)
    python, manifests = artifact_paths(config, key, shard.language)
    cached = cache_path(config, shard)
    cached.parent.mkdir(parents=True)
    cached.write_bytes(b"src")
    digest = sha256(b"src").hexdigest()
    provenance = encode_provenance(
        config, shard, pa.schema([("content", pa.string())]), 0
    )
    with State(config) as state:
        state.register([shard], [shard.language])
        state.downloading(key, cached)
        state.downloaded(key, DownloadReceipt(digest, True, cache_witness(cached)))
        state.processing(key, python, manifests)
        with ResultWriter(key, python, manifests, config) as writer:
            writer.finish(provenance, 0)
        state.committing(key, 0, 0, 0, writer.verify_and_sync(), 0, provenance)
        publish(writer.artifacts)
        state.transition(key, "COMPLETED")
        (before,) = state.status()

    paths = (python, manifests, cached)
    query = "SELECT output_path, manifest_path, cache_path FROM shards"
    with closing(sqlite3.connect(config.storage.state_db)) as db, db:
        assert db.execute(query).fetchone() == tuple(
            os.path.relpath(p, config.storage.state_db.parent) for p in paths
        )
        _downgrade(db)
        db.execute(
            "UPDATE shards SET output_path = ?, manifest_path = ?, cache_path = ?",
            tuple(map(str, paths)),
        )

    copied = tmp_path / "new"
    copytree(original, copied)
    moved = _config(copied, results="different-results", cache="different-cache")
    (copied / "artifacts").rename(moved.storage.output_dir)
    (copied / "sources").rename(moved.storage.cache_dir)
    moved_python, moved_manifests = artifact_paths(moved, key, shard.language)
    moved_cache = cache_path(moved, shard)
    copied_paths = (moved_python, moved_manifests, moved_cache)

    [snapshot] = State.snapshot(moved)["rows"]
    assert snapshot["output_path"] == str(moved_python)
    assert snapshot["automatic_attempts"] == 0
    with closing(sqlite3.connect(moved.storage.state_db)) as db:
        assert db.execute(query).fetchone() == tuple(map(str, paths))

    with State(moved) as state:
        (checkpoint,) = state.status()
        assert checkpoint["status"] == "COMPLETED"
        assert tuple(
            checkpoint[name] for name in ("output_path", "manifest_path", "cache_path")
        ) == tuple(map(str, copied_paths))
        for name in (
            "output_provenance",
            "output_integrity",
            "cache_sha256",
            "cache_digest_origin",
        ):
            assert checkpoint[name] == before[name]
        assert not state.verify_outputs()
        assert state.completed_outputs() == {
            "python": [moved_python],
            "manifests": [moved_manifests],
        }
    with closing(sqlite3.connect(moved.storage.state_db)) as db:
        assert db.execute(query).fetchone() == tuple(
            os.path.relpath(p, moved.storage.state_db.parent) for p in copied_paths
        )


def test_bad_legacy_artifact_cannot_partially_upgrade_state(tmp_path):
    config = _config(tmp_path)
    first, second = _shard("first"), _shard("second")
    with State(config) as state:
        state.register([first, second], ["Python"])
    legacy = {
        artifact_key(first): str(cache_path(config, first)),
        artifact_key(second): str(tmp_path / "unrelated.parquet"),
    }
    with closing(sqlite3.connect(config.storage.state_db)) as db, db:
        _downgrade(db)
        db.executemany(
            "UPDATE shards SET cache_path = ? WHERE artifact_key = ?",
            ((path, key) for key, path in legacy.items()),
        )

    with (
        pytest.raises(ValueError, match="Unrecognized legacy artifact path"),
        State(config),
    ):
        pass

    with closing(sqlite3.connect(config.storage.state_db)) as db:
        assert dict(db.execute("SELECT artifact_key, cache_path FROM shards")) == legacy
        assert "failure_kind" not in {
            row[1] for row in db.execute("PRAGMA table_info(shards)")
        }
        assert (
            db.execute("SELECT 1 FROM sqlite_master WHERE name = 'workflow'").fetchone()
            is None
        )


def test_retry_and_pause_survive_writer_restarts(tmp_path, monkeypatch):
    config = _config(tmp_path)
    clock = iter((100.0, 110.0, 230.0, 240.0))
    monkeypatch.setattr(state_module, "time", lambda: next(clock))
    shard = _shard("one")
    key = artifact_key(shard)
    path = cache_path(config, shard)
    part = part_path(path)
    part.parent.mkdir()
    part.write_bytes(b"unfinished")
    failure = ShardFailure(
        FailureKind.RATE_LIMITED,
        "Request rate limited",
        retry_after=120,
        details={"http_status": 429},
    )
    pause = {"kind": "DISK", "reason": "reserve"}
    with State(config) as state:
        state.register([shard], ["Python"])
        state.begin_attempt(key)
        state.downloading(key, path)
        state.fail(key, failure, automatic=True)
        state.schedule_retry(key, 230.0)
        state.set_workflow(workers=4)
        state.set_workflow(pause=pause)

    with State(config) as state:
        snapshot = State.snapshot(config)
        (waiting,) = snapshot["rows"]
        assert snapshot["workflow"] == {"workers": 4, "pause": pause}
        assert waiting["status"] == "FAILED"
        assert waiting["failure_kind"] == "RATE_LIMITED"
        assert waiting["failure_details"] == {"http_status": 429}
        assert waiting["retry_after"] == 120
        assert (
            waiting["automatic_attempts"] == 1 and waiting["last_attempt_at"] == 100.0
        )
        assert waiting["next_retry_at"] == 230.0 and waiting["retry_exhausted"] is False
        state.retry(key)

    with State(config) as state:
        assert not reconcile(config, state)
        assert not part.exists()
        (pending,) = state.status()
        assert pending["status"] == "PENDING" and pending["next_retry_at"] is None
        assert pending["failure_details"] == waiting["failure_details"]
        assert pending["error"] == str(failure)
        assert pending["automatic_attempts"] == 1
        state.begin_attempt(key)
        state.fail(key, failure, automatic=True)
        state.schedule_retry(key, None)

    (failed,) = State.snapshot(config)["rows"]
    assert failed["retry_exhausted"] is True and failed["next_retry_at"] is None
    assert failed["automatic_attempts"] == 2 and failed["last_attempt_at"] == 230.0


def test_only_the_inherited_description_can_join_writer_lock(tmp_path):
    config = _config(tmp_path)
    command = [
        sys.executable,
        "-c",
        """
import sys
from pathlib import Path
from analyzer.config import Config, Storage
from analyzer.storage.state import State, StateLocked
config = Config(storage=Storage(state_db=Path(sys.argv[1])))
fd = int(sys.argv[2]) if len(sys.argv) > 2 else None
try:
    with State(config, lock_fd=fd) as state:
        state.set_workflow(child=True)
except StateLocked:
    sys.exit(17)
""",
        str(config.storage.state_db),
    ]
    other = _config(tmp_path / "other")
    with State(other):
        pass
    with State(config) as state:
        fd = state.lock_fd
        assert subprocess.run(command, check=False, timeout=5).returncode == 17
        subprocess.run([*command, str(fd)], pass_fds=(fd,), check=True, timeout=5)
        with (
            pytest.raises(ValueError, match="does not match"),
            State(other, lock_fd=fd),
        ):
            pass
        with pytest.raises(StateLocked), State(config):
            pass
        assert State.snapshot(config)["workflow"] == {"child": True}
    subprocess.run(command, check=True, timeout=5)
