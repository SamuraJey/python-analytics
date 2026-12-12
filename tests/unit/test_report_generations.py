import json
import os
from pathlib import Path

import duckdb
import pytest

from analyzer.analytics import generation
from analyzer.analytics.export import export, write_outputs
from analyzer.analytics.generation import publish_generation, report_directory
from analyzer.analytics.queries import (
    BASE_CORE_REPORT_NAMES,
    CORE_REPORT_NAMES,
    EXTENDED_REPORT_NAMES,
    THRESHOLD_CORE_REPORT_NAMES,
)
from analyzer.config import Analytics, Config, Storage


def _build_reports(directory: Path, value: int, names=CORE_REPORT_NAMES) -> None:
    with duckdb.connect(config={"threads": "1"}) as db:
        write_outputs(
            db,
            {
                directory / f"{name}.parquet": f"SELECT {value:d} AS marker"
                for name in names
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
            for path in (tmp_path / "generations" / "core").glob("*/metadata.json")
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
    assert {path.name for path in exported} == {
        f"{name}.csv" for name in CORE_REPORT_NAMES
    }
    assert {path.read_text().splitlines()[-1] for path in exported} == {"1"}
    assert report_directory(root) == second
    with pytest.raises(ValueError, match="immutable report generations"):
        export(config, format="parquet", output_dir=first, report="coverage")


@pytest.mark.parametrize(
    "legacy_reports", [BASE_CORE_REPORT_NAMES, THRESHOLD_CORE_REPORT_NAMES]
)
def test_prior_core_remains_readable_until_new_exact_file_reports_publish(
    tmp_path, legacy_reports
):
    config = Config(storage=Storage(analytics_dir=tmp_path))
    generations = tmp_path / "generations" / "core"
    old, _ = generation._commit(
        generations,
        legacy_reports,
        {"inputs": ["legacy"]},
        lambda p: _build_reports(p, 1, legacy_reports),
        2**20,
    )
    (tmp_path / "CURRENT").write_text(old.name + "\n")
    assert report_directory(tmp_path, verify=True) == old
    assert {path.stem for path in export(config, format="parquet")} == set(
        legacy_reports
    )
    new = publish_generation(
        tmp_path, {"inputs": ["legacy"]}, lambda p: _build_reports(p, 2)
    )
    assert report_directory(tmp_path, verify=True) == new
    assert old.is_dir()
    assert (new / "python_file_counts.parquet").is_file()


@pytest.mark.parametrize("damage", ["missing", "same-size", "extra"])
def test_damaged_catalog_cannot_be_read_or_reactivated(tmp_path, damage):
    good = publish_generation(
        tmp_path, {"inputs": ["good"]}, lambda p: _build_reports(p, 1)
    )
    candidate = publish_generation(
        tmp_path, {"inputs": ["bad"]}, lambda p: _build_reports(p, 2)
    )
    assert (
        report_directory(tmp_path) == candidate
    )  # Populate the reader's stat receipts.
    publish_generation(tmp_path, {"inputs": ["good"]}, lambda _: pytest.fail("rebuilt"))
    artifact = candidate / "coverage.parquet"
    if damage == "missing":
        artifact.unlink()
    elif damage == "same-size":
        original = artifact.stat()
        with artifact.open("r+b") as stream:
            stream.write(b"X")  # Replace the first byte of the Parquet signature.
        os.utime(artifact, ns=(original.st_atime_ns, original.st_mtime_ns))
    else:
        (candidate / "stale.parquet").touch()

    def fail_if_rebuilt(_):
        pytest.fail(
            "Corrupt durable generation should be rejected, not rebuilt in place"
        )

    with pytest.raises(ValueError, match="SHA256|Inventory mismatch"):
        publish_generation(tmp_path, {"inputs": ["bad"]}, fail_if_rebuilt)
    assert report_directory(tmp_path) == good
    (tmp_path / "CURRENT").write_text(candidate.name + "\n", encoding="ascii")
    with pytest.raises(ValueError, match="SHA256|Inventory mismatch"):
        report_directory(tmp_path)


def test_retention_is_bounded_per_stream_and_preserves_historical_studies(tmp_path):
    historical = tmp_path / "generations" / ("0" * 64)
    historical.mkdir(parents=True)
    (historical / "metadata.json").write_text("{}", encoding="utf-8")
    (tmp_path / "CURRENT").write_text(historical.name + "\n", encoding="ascii")
    with pytest.raises(ValueError, match="historical reports"):
        report_directory(tmp_path)

    def publish(counter, mode, **limits):
        names = CORE_REPORT_NAMES if mode == "core" else EXTENDED_REPORT_NAMES

        return publish_generation(
            tmp_path,
            {"counter": counter},
            lambda p: _build_reports(p, 1, names),
            mode=mode,
            **limits,
        )

    first = publish(1, "core")
    second = publish(2, "core")
    third = publish(3, "core")
    assert not first.exists()
    assert second.exists()
    assert report_directory(tmp_path, verify=True) == third
    assert historical.is_dir()

    extended = publish(1, "extended")
    budget = sum(artifact.stat().st_size for artifact in extended.iterdir())
    replacement = publish(2, "extended", max_report_bytes=budget)
    assert not extended.exists()
    assert report_directory(tmp_path, mode="extended", verify=True) == replacement
    with pytest.raises(ValueError, match="analytics.max_report_bytes"):
        publish(3, "extended", max_report_bytes=budget - 1)
    assert report_directory(tmp_path, mode="extended") == replacement
    assert report_directory(tmp_path) == third
