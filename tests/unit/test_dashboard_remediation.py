import sys
from pathlib import Path

import duckdb
import pytest


@pytest.fixture(autouse=True)
def restore_main_file(monkeypatch):
    # Streamlit replaces the main module; spawned parser tests need the real entrypoint.
    monkeypatch.setitem(sys.modules, "__main__", sys.modules["__main__"])


def _ranking_view(reports: str):
    from pathlib import Path

    from analyzer.dashboard import show_ranking

    show_ranking(Path(reports))


def _sensitivity_view(reports: str):
    from pathlib import Path

    from analyzer.dashboard import show_diagnostics

    show_diagnostics(Path(reports))


def _parquet(conn, root: Path, name: str, query: str):
    conn.execute(
        f"COPY ({query}) TO ? (FORMAT PARQUET)", [str(root / f"{name}.parquet")]
    )


def test_default_is_raw_import_names(tmp_path):
    app = pytest.importorskip("streamlit.testing.v1")
    with duckdb.connect(config={"threads": "2"}) as db:
        _parquet(
            db,
            tmp_path,
            "top_modules",
            "SELECT 'RawThing' AS root_module, false AS is_relative, 8 AS repository_count, 10 AS eligible_repository_count",
        )
    test = app.AppTest.from_function(_ranking_view, args=(str(tmp_path),)).run()
    assert not test.exception
    assert test.selectbox[0].value == "Необработанные имена импортов"
    assert test.dataframe[0].value.iloc[0]["label"] == "RawThing"


def test_sensitivity_labels_describe_fixed_eligible_denominator(tmp_path):
    app = pytest.importorskip("streamlit.testing.v1")
    with duckdb.connect(config={"threads": "2"}) as db:
        _parquet(
            db,
            tmp_path,
            "dataset_coverage",
            "SELECT 'Python' AS language, 1 AS completed_shards, 401 AS available_shards",
        )
        _parquet(
            db,
            tmp_path,
            "quantiles",
            "SELECT 'repos_per_file' AS metric, 3 AS observations",
        )
        _parquet(
            db,
            tmp_path,
            "distributions",
            "SELECT 'repos_per_file' AS metric, 1 AS lower, 1 AS upper, 3 AS observations",
        )
        _parquet(
            db,
            tmp_path,
            "sensitivity",
            "SELECT 'baseline' AS scenario, NULL::BIGINT AS max_fanout, 'django' AS package, 1 AS repository_count, 50.0 AS share_pct, 1 AS position, 2 AS eligible_baseline, 2 AS eligible_filtered, 1 AS original_count",
        )
        _parquet(
            db,
            tmp_path,
            "top_files",
            "SELECT 'django' AS root_module, 'file1' AS content_id, 1 AS position",
        )
    test = app.AppTest.from_function(_sensitivity_view, args=(str(tmp_path),)).run()
    test.radio[0].set_value("Влияние общих файлов").run()
    assert not test.exception
    text = " ".join(caption.value for caption in test.caption)
    assert "репозитории с пригодным Python-разбором до применения порога" in text
    assert "исходной выборки" not in text


def test_classification_denominator_includes_unknown_and_ambiguous(tmp_path):
    app = pytest.importorskip("streamlit.testing.v1")
    with duckdb.connect(config={"threads": "2"}) as db:
        _parquet(
            db,
            tmp_path,
            "dataset_coverage",
            "SELECT 'Python' AS language, 1 AS completed_shards, 401 AS available_shards",
        )
        _parquet(
            db,
            tmp_path,
            "classification",
            "SELECT 'unknown' AS classification, 4 AS observations, 100.0 AS share_pct",
        )
        _parquet(
            db,
            tmp_path,
            "quantiles",
            "SELECT 'repos_per_file' AS metric, 4 AS observations",
        )
        _parquet(
            db,
            tmp_path,
            "distributions",
            "SELECT 'repos_per_file' AS metric, 1 AS lower, 1 AS upper, 4 AS observations",
        )
    test = app.AppTest.from_function(_sensitivity_view, args=(str(tmp_path),)).run()
    test.radio[0].set_value("Классификация").run()
    assert not test.exception
    assert any(
        "включая неизвестные и неоднозначные" in caption.value
        for caption in test.caption
    )
