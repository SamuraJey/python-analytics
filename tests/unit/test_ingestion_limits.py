from itertools import accumulate, pairwise
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from analyzer.config import Config
from analyzer.dataset.discovery import discover
from analyzer.dataset.reader import OversizedInputRecord, source_batches
from analyzer.failures import FailureKind
from analyzer.pipeline import orchestrator
from analyzer.pipeline.orchestrator import run
from analyzer.storage.state import State


def _shard(
    root: Path, partition: str, name: str, fanout: int | list[int], count: int
) -> Path:
    path = root / "contents" / f"language={partition}" / f"{name}.parquet"
    path.parent.mkdir(parents=True, exist_ok=True)
    text = "pass" if partition == "Python" else "[project]\ndependencies=[]"
    offsets = list(
        accumulate([fanout] * count if isinstance(fanout, int) else fanout, initial=0)
    )
    lists = pa.ListArray.from_arrays(
        pa.array(offsets, pa.int32()), pa.array(range(offsets[-1]), pa.int64())
    )
    pq.write_table(
        pa.table(
            {
                "content_id": [str(i) for i in range(count)],
                "content": [text] * count,
                "size_bytes": [len(text)] * count,
                "repo_ids": lists,
            }
        ),
        path,
    )
    return path


def _config(tmp_path, **processing):
    return Config.model_validate(
        {
            "dataset": {"local_dir": tmp_path / "mirror", "languages": ["TOML"]},
            "processing": {
                "workers": 1,
                "batch_rows": 1024,
                "max_source_bytes": 1024,
                "max_batch_bytes": 5_000_000,
                "max_inflight_bytes": 7_000_000,
                **processing,
            },
            "storage": {
                "state_db": tmp_path / "state.sqlite",
                "cache_dir": tmp_path / "cache",
                "output_dir": tmp_path / "results",
                "min_free_bytes": 0,
            },
        }
    )


def test_large_repo_lists_are_charged_and_never_truncated(tmp_path):
    config = _config(tmp_path)
    path = _shard(config.dataset.local_dir, "TOML", "large", 510_000, 4)
    batches = list(source_batches(path, config))
    assert [b.metadata.num_rows for b in batches] == [1, 1, 1, 1]
    assert all(
        4_080_000 <= b.retained_bytes < config.processing.max_batch_bytes
        for b in batches
    )
    blocked = _config(tmp_path, max_batch_bytes=4_000_000)
    with pytest.raises(OversizedInputRecord, match="including repo_ids"):
        next(source_batches(path, blocked))
    seen = []
    with State(config) as state:
        state.register(discover(config), ["TOML"])
        stats = run(
            config,
            state,
            progress=lambda snapshot: seen.append(snapshot["inflight_bytes"]),
        )
        outputs = state.completed_outputs()
    assert stats.completed == 1 and stats.failed == 0
    assert max(seen) <= config.processing.max_inflight_bytes
    lists = pq.read_table(outputs["manifests"][0], columns=["repo_ids"])[
        0
    ].combine_chunks()
    assert lists.value_lengths().to_pylist() == [510_000] * 4
    values = lists.flatten()
    assert values[0].as_py() == 0 and values[-1].as_py() == 2_039_999


def test_solo_records_drain_the_queue_and_preserve_all_associations(tmp_path):
    config = _config(
        tmp_path,
        max_batch_bytes=2_000,
        max_record_bytes=8_000,
        max_inflight_bytes=12_000,
    )
    config.storage.row_group_bytes = 1_000
    fanout = [12, 610, 625, 13, 620, 3]
    path = _shard(config.dataset.local_dir, "TOML", "mixed", fanout, len(fanout))
    batches = list(source_batches(path, config))
    assert [(batch.solo, batch.metadata.num_rows) for batch in batches] == [
        (False, 1),
        (True, 1),
        (True, 1),
        (False, 1),
        (True, 1),
        (False, 1),
    ]
    with State(config) as state:
        state.register(discover(config), ["TOML"])
        stats = run(config, state)
        (output,) = state.completed_outputs()["manifests"]
    assert stats.completed == 1
    assert stats.peak_inflight_bytes == max(batch.retained_bytes for batch in batches)
    offsets = list(accumulate(fanout, initial=0))
    table = pq.read_table(output, columns=["content_id", "repo_ids"])
    assert table["content_id"].to_pylist() == [str(i) for i in range(len(fanout))]
    assert table["repo_ids"].to_pylist() == [
        list(range(start, end)) for start, end in pairwise(offsets)
    ]


def test_oversized_record_records_failure_without_blocking_other_shards(tmp_path):
    config = _config(tmp_path, max_batch_bytes=2_000, max_record_bytes=5_000)
    root = config.dataset.local_dir
    oversized = _shard(root, "TOML", "a_oversized", [10, 800], 2)
    _shard(root, "TOML", "b_regular", 10, 2)
    with pytest.raises(OversizedInputRecord) as raised:
        list(source_batches(oversized, config))
    error = raised.value
    assert error.content_id == "1" and error.required_bytes > error.limit_bytes == 5_000
    with State(config) as state:
        state.register(discover(config), ["TOML"])
        stats = run(config, state, automatic=True)
        (failed,) = [row for row in state.status() if row["status"] == "FAILED"]
        assert failed["failure_kind"] == FailureKind.OVERSIZED_RECORD
        assert failed["failure_details"] == {
            "shard_id": failed["shard_id"],
            "content_id": error.content_id,
            "required_bytes": error.required_bytes,
            "limit_bytes": error.limit_bytes,
        }
        assert (stats.completed, stats.failed) == (1, 1)
        (published,) = state.completed_outputs()["manifests"]
        assert pq.read_metadata(published).num_rows == 2
        assert run(config, state, automatic=True).total == 0


def test_stop_during_active_batch_leaves_shard_resumable(tmp_path, monkeypatch):
    config = _config(tmp_path)
    _shard(config.dataset.local_dir, "TOML", "interrupted", 10, 2)
    stopping = False

    def progress(metrics):
        nonlocal stopping
        if metrics["inflight_batches"]:
            stopping = True

    monkeypatch.setattr(orchestrator, "HEARTBEAT", 0)
    with State(config) as state:
        state.register(discover(config), ["TOML"])
        stats = run(config, state, stop=lambda: stopping, progress=progress)
        assert stats.stopped and not stats.completed and not stats.failed
        assert not state.completed_outputs()["manifests"]
        assert not list(config.storage.output_dir.rglob("*.tmp"))
        assert run(config, state).completed == 1


def test_output_budget_pause_preserves_previous_completed_bytes(tmp_path):
    config = _config(tmp_path)
    _shard(config.dataset.local_dir, "TOML", "one", 10, 2)
    _shard(config.dataset.local_dir, "TOML", "two", 10, 2)
    with State(config) as state:
        state.register(discover(config), ["TOML"])
        assert run(config, state, limit=1).completed == 1
        (published,) = state.completed_outputs()["manifests"]
        payload = published.read_bytes()
    config.storage.max_output_bytes = len(payload)
    with State(config) as state:
        paused = run(config, state)
        assert (
            paused.blocked == 1
            and paused.blocked_reason == "persistent output budget reached"
        )
        assert state.completed_outputs()["manifests"] == [published]
        assert published.read_bytes() == payload
    config.storage.max_output_bytes *= 4
    with State(config) as state:
        assert run(config, state).completed == 1
        assert len(state.completed_outputs()["manifests"]) == 2
