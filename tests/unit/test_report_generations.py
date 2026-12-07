import json
from pathlib import Path

import duckdb
import pytest

from analyzer.analytics.export import export, write_outputs
from analyzer.analytics.generation import publish_generation, report_directory
from analyzer.analytics.queries import REPORT_NAMES
from analyzer.config import Analytics, Config, Storage


def _build_reports(directory: Path, value: int) -> None:
    with duckdb.connect(config={"threads": "1"}) as db:
        write_outputs(
            db,
            {
                directory / f"{name}.parquet": f"SELECT {value:d} AS marker"
                for name in REPORT_NAMES
            },
            "parquet",
        )


def test_failed_publication_keeps_current_and_reuses_durable_generation(
    tmp_path, monkeypatch
):
    first = publish_generation(
        tmp_path, {"inputs": ["first"]}, lambda p: _build_reports(p, 1)
    )
    replace = Path.replace

    def interrupted_replace(path, target):
        if target == tmp_path / "CURRENT":
            raise OSError("interrupted before publishing CURRENT")
        return replace(path, target)

    def build_second(directory):
        _build_reports(directory, 2)

    with monkeypatch.context() as patch:
        patch.setattr(Path, "replace", interrupted_replace)
        with pytest.raises(OSError, match="interrupted before publishing CURRENT"):
            publish_generation(tmp_path, {"inputs": ["second"]}, build_second)
        assert report_directory(tmp_path) == first
        (committed,) = (
            path
            for path in (tmp_path / "generations").glob("*/metadata.json")
            if path.parent != first
        )

    def fail_if_rebuilt(directory):
        pytest.fail(f"Durable generation was rebuilt at {directory}")

    second = publish_generation(tmp_path, {"inputs": ["second"]}, fail_if_rebuilt)
    assert second == report_directory(tmp_path) == committed.parent
    assert json.loads(committed.read_text())["inputs"] == ["second"]
    with duckdb.connect(config={"threads": "1"}) as db:
        assert db.read_parquet(str(first / "coverage.parquet")).fetchall() == [(1,)]
        assert db.read_parquet(str(second / "coverage.parquet")).fetchall() == [(2,)]


def test_export_keeps_one_snapshot_when_current_changes(tmp_path, monkeypatch):
    root = tmp_path / "analytics"
    first = publish_generation(
        root, {"inputs": ["first"]}, lambda p: _build_reports(p, 1)
    )
    second = publish_generation(
        root, {"inputs": ["second"]}, lambda p: _build_reports(p, 2)
    )
    pointer = root / "CURRENT"
    pointer.write_text(first.name + "\n")
    read_text = Path.read_text

    def read_then_switch(path, *args, **kwargs):
        value = read_text(path, *args, **kwargs)
        if path == pointer:
            pointer.write_text(second.name + "\n")
        return value

    monkeypatch.setattr(Path, "read_text", read_then_switch)
    config = Config(
        storage=Storage(analytics_dir=root),
        analytics=Analytics(threads=1, temp_directory=tmp_path / "spill"),
    )
    exported = export(config, format="csv")
    assert {path.name for path in exported} == {f"{name}.csv" for name in REPORT_NAMES}
    assert {path.read_text().splitlines()[-1] for path in exported} == {"1"}
    assert report_directory(root) == second
    with pytest.raises(ValueError, match="immutable report generations"):
        export(config, format="parquet", output_dir=first, report="coverage")
