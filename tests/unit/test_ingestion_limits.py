from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from analyzer.config import Config
from analyzer.dataset.discovery import discover
from analyzer.dataset.reader import OversizedInputRecord, source_batches
from analyzer.pipeline.orchestrator import run
from analyzer.storage.state import State


def _shard(root: Path, partition: str, name: str, fanout: int, count: int) -> Path:
    path = root / "contents" / f"language={partition}" / f"{name}.parquet"
    path.parent.mkdir(parents=True, exist_ok=True)
    text = "pass" if partition == "Python" else "[project]\ndependencies=[]"
    lists = pa.ListArray.from_arrays(
        pa.array(range(0, (count + 1) * fanout, fanout), pa.int32()),
        pa.array(range(fanout * count), pa.int64()),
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
