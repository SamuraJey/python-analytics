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


def test_arbitrary_file_range_filters_rankings_and_recalculates_denominators(tmp_path):
    app = pytest.importorskip("streamlit.testing.v1")
    with duckdb.connect(config={"threads": "1"}) as db:
        _parquet(
            db,
            tmp_path,
            "top_modules",
            """SELECT * FROM (VALUES ('PopularSmall', false, 6, 13), ('Shared', false, 4, 13),
                    ('Outside', false, 1, 13))
               t(root_module, is_relative, repository_count, eligible_repository_count)""",
        )
        _parquet(
            db,
            tmp_path,
            "python_file_counts",
            """SELECT * FROM (VALUES (0, 0, 2), (2, 6, 1), (32, 1, 0), (33, 2, 1), (34, 3, 1), (128, 1, 0))
               t(python_file_count, python_eligible, manifest_eligible)""",
        )
        _parquet(
            db,
            tmp_path,
            "top_modules_by_python_file_count",
            """SELECT * FROM (VALUES ('PopularSmall', false, 2, 6), ('Shared', false, 32, 1),
                    ('Shared', false, 33, 1), ('Shared', false, 34, 2), ('Outside', false, 128, 1))
               t(root_module, is_relative, python_file_count, repository_count)""",
        )
        _parquet(
            db,
            tmp_path,
            "top_declared_by_python_file_count",
            """SELECT * FROM (VALUES ('a', 'runtime', true, 0, 1), ('b', 'optional', true, 34, 1))
               t(package, dependency_type, is_direct, python_file_count, repository_count)""",
        )
    test = app.AppTest.from_function(_ranking_view, args=(str(tmp_path),)).run()
    assert not test.exception
    assert list(test.dataframe[0].value["label"]) == [
        "PopularSmall",
        "Shared",
        "Outside",
    ]

    test.number_input(key="max_python_files").set_value(33).run()
    assert not test.exception
    assert list(test.dataframe[0].value["label"]) == ["PopularSmall", "Shared"]
    assert list(test.dataframe[0].value["repository_count"]) == [6, 2]
    assert list(test.dataframe[0].value["eligible_repository_count"]) == [9, 9]
    assert any(
        "после фильтра: 9; исключено: 4" in caption.value for caption in test.caption
    )
    test.number_input(key="min_python_files").set_value(32).run()
    assert test.dataframe[0].value.to_dict("records") == [
        {
            "label": "Shared",
            "repository_count": 2,
            "eligible_repository_count": 3,
            "share_pct": 200.0 / 3,
        }
    ]
    test.number_input(key="min_python_files").set_value(34).run()
    assert not test.dataframe and "не больше" in test.error[0].value
    test.number_input(key="max_python_files").set_value(34).run()
    assert test.dataframe[0].value.iloc[0]["repository_count"] == 2

    test.button[0].click().run()
    assert all(widget.value is None for widget in test.number_input)
    test.number_input(key="min_python_files").set_value(128).run()
    assert test.dataframe[0].value.iloc[0]["label"] == "Outside"
    test.number_input(key="min_python_files").set_value(129).run()
    assert not test.exception and not test.dataframe
    assert any(
        "после фильтра: 0; исключено: 13" in caption.value for caption in test.caption
    )

    test.number_input(key="min_python_files").set_value(0)
    test.number_input(key="max_python_files").set_value(0)
    test.selectbox[0].set_value("Объявленные зависимости").run()
    assert not test.exception
    assert test.dataframe[0].value.to_dict("records") == [
        {
            "label": "a · runtime (прямая)",
            "repository_count": 1,
            "eligible_repository_count": 2,
            "share_pct": 50.0,
        }
    ]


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
