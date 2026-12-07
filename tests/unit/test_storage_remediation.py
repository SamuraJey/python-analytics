import base64
import json
import os
import signal
import sqlite3
import subprocess
import sys
from hashlib import sha256
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from analyzer.config import Config, Storage
from analyzer.dataset.reader import SourceBatch
from analyzer.models import Shard
from analyzer.storage import provenance as provenance_module
from analyzer.storage import recovery
from analyzer.storage.parquet import ResultWriter, artifact_paths, compact_file
from analyzer.storage.provenance import (
    PROVENANCE_KEY,
    StaleOutputsError,
    encode_provenance,
)
from analyzer.storage.recovery import reconcile
from analyzer.storage.state import State, artifact_key


def _config(root: Path) -> Config:
    return Config(
        storage=Storage(
            state_db=root / "state.sqlite",
            output_dir=root / "results",
            row_group_rows=5,
        )
    )


def _prepare(config, state):
    shard = Shard("one", "contents/language=Python/one.parquet", "Python", 123, "v1")
    key = artifact_key(shard)
    state.register([shard], ["Python"])
    python, manifests = artifact_paths(config, key, "Python")
    state.processing(key, python, manifests)
    source = pa.record_batch(
        {
            "content_id": [f"row-{i}" for i in range(12)],
            "repo_ids": [[3, 1, 3], None, []] * 4,
            "size_bytes": [6] * 12,
            "content": ["pass\n\n"] * 12,
        }
    )
    provenance = encode_provenance(config, shard, source.schema, source.num_rows)
    writer = ResultWriter(key, python, manifests, config)
    entry = {
        "manifest_type": "setup.py",
        "manifest_identity": "structural",
        "parse_status": "success",
        "dependencies": [],
    }
    with writer:
        for start in range(0, source.num_rows, 2):
            batch = source.slice(start, 2)
            writer.write(
                SourceBatch(batch, [], {}, 12),
                [("success", "ast", [], [entry])] * batch.num_rows,
            )
        writer.finish(provenance, source.num_rows)
    output_bytes = writer.verify_and_sync()
    state.committing(
        key,
        writer.rows,
        writer.failed_rows,
        writer.manifest_rows,
        output_bytes,
        0,
        provenance,
    )
    return shard, source, writer


def test_recovers_mixed_publication_after_sigkill_and_packs_result_batches(tmp_path):
    config = _config(tmp_path)
    with State(config) as state:
        shard, source, writer = _prepare(config, state)
        python, manifests = writer.artifacts
        # Die after the first atomic rename, before publishing the second file or
        # updating SQLite. The child cannot run Python-level cleanup.
        crashed = subprocess.run(
            [
                sys.executable,
                "-c",
                """
import os, signal, sys
from pathlib import Path
from analyzer.storage.parquet import Artifact, publish
publish([Artifact(Path(sys.argv[1]), "python", sys.argv[2])])
os.kill(os.getpid(), signal.SIGKILL)
""",
                str(python.final),
                python.key,
            ],
            check=False,
            timeout=5,
        )
        assert crashed.returncode == -signal.SIGKILL
        first = python.final.stat().st_ino
    with State(config) as state:
        reconcile(config, state)
        reconcile(config, state)
        assert state.completed_outputs() == {
            "python": [python.final],
            "manifests": [manifests.final],
        }
        (provenance,) = state.completed_provenance()
        assert provenance["source"]["source_version"] == shard.source_version
        assert provenance["source_rows"] == 12
        schema = pa.ipc.read_schema(
            pa.BufferReader(base64.b64decode(provenance["source_schema"]))
        )
        assert schema.equals(source.schema, check_metadata=True)
    assert python.final.stat().st_ino == first
    for artifact in (python, manifests):
        assert not artifact.temp.exists()
        with pq.ParquetFile(artifact.final) as parquet:
            footer = parquet.metadata
            assert [
                footer.row_group(i).num_rows for i in range(footer.num_row_groups)
            ] == [5, 5, 2]
            assert footer.metadata[PROVENANCE_KEY] == writer.provenance.encode()
            assert parquet.read(columns=["content_id", "repo_ids"]).to_pydict() == {
                name: source.column(name).to_pylist()
                for name in ("content_id", "repo_ids")
            }


def test_incompatible_config_and_legacy_checkpoint_keep_files(tmp_path):
    config = _config(tmp_path)
    with State(config) as state:
        _, _, writer = _prepare(config, state)
        reconcile(config, state)
    originals = {
        artifact.final: artifact.final.read_bytes() for artifact in writer.artifacts
    }

    config.processing.max_source_bytes -= 1
    with State(config) as state:
        reconcile(config, state)
        with pytest.raises(StaleOutputsError, match="parse config fingerprint"):
            state.completed_outputs()
    assert all(path.read_bytes() == original for path, original in originals.items())

    with sqlite3.connect(config.storage.state_db) as db:
        db.execute("ALTER TABLE shards DROP COLUMN output_provenance")
    with State(config) as state:
        reconcile(config, state)
        with pytest.raises(StaleOutputsError, match="legacy output"):
            state.completed_provenance()
    assert all(path.read_bytes() == original for path, original in originals.items())


def test_incompatible_result_schema_is_not_reused_or_removed(tmp_path):
    config = _config(tmp_path)
    with State(config) as state:
        _, _, writer = _prepare(config, state)
        reconcile(config, state)
        path = writer.artifacts[0].final
        with pq.ParquetFile(path) as parquet:
            wrong_schema = parquet.read().drop_columns(["imports"])
        pq.write_table(wrong_schema, path)
        original = path.read_bytes()
        reconcile(config, state)
        with pytest.raises(StaleOutputsError, match="schema differs"):
            state.completed_outputs()
        assert path.read_bytes() == original


@pytest.mark.parametrize("during_commit", [True, False])
def test_corrupt_data_page_keeps_checkpoint_until_exact_requeue(
    tmp_path, during_commit
):
    config = _config(tmp_path)
    with State(config) as state:
        shard, _, writer = _prepare(config, state)
        key = artifact_key(shard)
        python, manifest = writer.artifacts
        # An independent connection can see both digests before any rename.
        with sqlite3.connect(config.storage.state_db) as db:
            [(status, integrity)] = db.execute(
                "SELECT status, output_integrity FROM shards WHERE artifact_key = ?",
                (key,),
            )
        assert status == "COMMITTING"
        assert {name: record[0] for name, record in json.loads(integrity).items()} == {
            artifact.kind: sha256(artifact.temp.read_bytes()).hexdigest()
            for artifact in writer.artifacts
        }
        if not during_commit:
            assert not reconcile(config, state)
            state.completed_outputs()
            with pytest.raises(ValueError, match="valid outputs"):
                state.requeue_invalid(key)
        path = python.temp if during_commit else python.final
        manifest_path = manifest.temp if during_commit else manifest.final
        before = path.stat()
        original = path.read_bytes()
        with pq.ParquetFile(path) as parquet:
            chunk = parquet.metadata.row_group(0).column(0)
            start = chunk.data_page_offset
            end = (chunk.dictionary_page_offset or start) + chunk.total_compressed_size
        corrupted = original[:start] + bytes(end - start) + original[end:]
        path.write_bytes(corrupted)
        os.utime(path, ns=(before.st_atime_ns, before.st_mtime_ns))

        # All footer-only checks pass, but the first column cannot be decoded.
        assert python.validate(path, writer.rows, writer.provenance) == len(original)
        assert path.stat().st_mtime_ns == before.st_mtime_ns
        with (
            pq.ParquetFile(path) as parquet,
            pytest.raises((OSError, pa.ArrowException)),
        ):
            parquet.read(columns=["content_id"])

        assert str(path) in str(reconcile(config, state)[key])
        with pytest.raises(StaleOutputsError, match="SHA-256 differs"):
            state.completed_outputs()
        assert state.status()[0]["status"] == (
            "COMMITTING" if during_commit else "COMPLETED"
        )
        with pytest.raises(ValueError, match="No active output checkpoint"):
            state.requeue_invalid(shard.shard_id)
        assert path.read_bytes() == corrupted
        sibling = manifest_path.read_bytes()
        state.requeue_invalid(key)
        assert state.status()[0]["status"] == "PENDING"
        assert not path.exists() and not manifest_path.exists()
        assert {p.read_bytes() for p in config.storage.output_dir.rglob("*.saved")} == {
            corrupted,
            sibling,
        }


def test_default_reuse_uses_witness_but_explicit_verify_hashes(tmp_path, monkeypatch):
    config = _config(tmp_path)
    with State(config) as state:
        shard, _, writer = _prepare(config, state)
        reconcile(config, state)
        state.completed_outputs()

    hashed = []
    digest = recovery._hash

    def track(path, key, before):
        hashed.append(path)
        return digest(path, key, before)

    monkeypatch.setattr(recovery, "_hash", track)
    with State(config) as state:
        reconcile(config, state)
        state.completed_outputs()
        state.completed_provenance()
        assert not hashed
        assert not state.verify_outputs(artifact_key(shard))
    assert set(hashed) == {artifact.final for artifact in writer.artifacts}


def test_parser_package_byte_change_is_stale_but_operational_settings_are_not(
    tmp_path, monkeypatch
):
    config = _config(tmp_path)
    package = tmp_path / "parsers"
    package.mkdir()
    module = package / "python.py"
    module.write_bytes(b"LIMIT = 1\n")
    monkeypatch.setattr(provenance_module, "_PARSER_PACKAGE", package)
    monkeypatch.setattr(
        provenance_module,
        "_parser_package_fingerprint",
        provenance_module._parser_package_fingerprint.__wrapped__,
    )
    with State(config) as state:
        shard, _, writer = _prepare(config, state)
        reconcile(config, state)
        config.processing.workers += 1
        config.storage.row_group_rows += 1
        assert state.completed_outputs()["python"] == [writer.artifacts[0].final]
        module.write_bytes(b"LIMIT = 2\n")
        assert artifact_key(shard) in reconcile(config, state)
        with pytest.raises(StaleOutputsError, match="parser package fingerprint"):
            state.completed_outputs()


def test_legacy_outputs_without_digest_are_never_promoted_or_deleted(tmp_path):
    config = _config(tmp_path)
    with State(config) as state:
        shard, _, writer = _prepare(config, state)
        reconcile(config, state)
    with sqlite3.connect(config.storage.state_db) as db:
        db.execute("ALTER TABLE shards DROP COLUMN output_integrity")
    with State(config) as state:
        assert artifact_key(shard) in reconcile(config, state)
        with pytest.raises(StaleOutputsError, match="no artifact SHA-256"):
            state.completed_outputs()
        assert state.status()[0]["status"] == "COMPLETED"
    assert all(artifact.final.is_file() for artifact in writer.artifacts)


def test_remote_registration_requires_a_version_and_rolls_back(tmp_path):
    config = _config(tmp_path)
    original = Shard("original", "original.parquet", "Python", 12, "v1")
    invalid = Shard("invalid", "invalid.parquet", "Python", 12, " ")
    with State(config) as state:
        state.register([original], ["Python"])
        with pytest.raises(ValueError, match="invalid.parquet has no source version"):
            state.register([invalid], ["Python"])
        assert state.list_shards() == [original]


def test_compaction_obeys_byte_budget_and_preserves_metadata(tmp_path):
    source, output = tmp_path / "source.parquet", tmp_path / "compact.parquet"
    table = pa.table(
        {"value": ["a" * 31] * 8 + ["x" * 180] + ["b" * 30] * 8, "ordinal": range(17)}
    ).replace_schema_metadata(
        {b"study": b"legacy", b"analyzer.artifact": b"legacy-marker"}
    )
    pq.write_table(table, source, row_group_size=1)
    original = source.read_bytes()
    result = compact_file(source, output, row_group_rows=9, row_group_bytes=150)
    assert result["verified"]
    assert result["before"]["row_groups"] == 17
    assert result["after"]["rows"] == 17
    assert result["after"]["row_groups"] < 17
    assert source.read_bytes() == original
    with pq.ParquetFile(output) as parquet:
        assert parquet.read().equals(table, check_metadata=True)
        assert PROVENANCE_KEY not in parquet.metadata.metadata
        for group in range(parquet.num_row_groups):
            (batch,) = parquet.read_row_group(group).to_batches()
            if batch.get_total_buffer_size() > 150:
                assert batch.column("value").to_pylist() == ["x" * 180]


def test_failed_compaction_preserves_existing_destination(tmp_path):
    source, output = tmp_path / "source.parquet", tmp_path / "compact.parquet"
    pq.write_table(pa.table({"value": [1, None, 2]}), source)
    output.write_bytes(b"previous")
    with pytest.raises(pa.ArrowException):
        compact_file(
            source, output, row_group_rows=5, row_group_bytes=150, compression="invalid"
        )
    assert output.read_bytes() == b"previous"
    assert set(tmp_path.iterdir()) == {source, output}
