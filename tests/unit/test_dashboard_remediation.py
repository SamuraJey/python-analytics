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


def test_dataset_selector_scans_only_direct_analytics_children(tmp_path):
    pytest.importorskip("streamlit")
    from analyzer.dashboard_data import report_roots

    data = tmp_path / "data"
    ready = data / "study" / "analytics"
    empty = data / "pending" / "analytics"
    for path in (ready, empty, data / "unrelated", tmp_path / "outside" / "analytics"):
        path.mkdir(parents=True)
    (ready / "CURRENT").write_text("published")
    (data / "linked").symlink_to(tmp_path / "outside", target_is_directory=True)
    assert report_roots(data, None) == [ready, empty]
    assert report_roots(data, empty) == [empty, ready]


def test_comparison_search_keeps_global_ties_and_counts_only_missing_repositories(
    tmp_path,
):
    pytest.importorskip("streamlit")
    from analyzer.dashboard_compare import _mismatches, _package_ranks

    with duckdb.connect() as db:
        _parquet(
            db,
            tmp_path,
            "source_comparison",
            """SELECT * FROM (VALUES ('alpha', 5, 4, 4), ('beta', 5, 2, 1), ('gamma', 0, 3, 0))
               t(package, imports, declarations, matches)""",
        )
    (row,) = _package_ranks(tmp_path, "BETA", 10, False)
    assert (row["import_rank"], row["declaration_rank"]) == (1, 3)
    (row,) = _package_ranks(tmp_path, "gamma", 10, False)
    assert row["import_rank"] is None and row["declaration_rank"] == 2
    (imports,) = _mismatches(tmp_path, "imports", "beta", 10)
    (declarations,) = _mismatches(tmp_path, "declarations", "beta", 10)
    assert (imports["unmatched"], imports["share_pct"]) == (4, 80)
    assert (declarations["unmatched"], declarations["share_pct"]) == (1, 50)


def test_source_ranges_match_any_owner_once_and_recompute_ranks(tmp_path):
    pytest.importorskip("streamlit")
    from analyzer.dashboard_compare import _mismatches, _package_ranks
    from analyzer.dashboard_data import FileRange, rows

    with duckdb.connect() as db:
        for name in ("source_files", "python_imports", "toml_dependencies"):
            _parquet(
                db,
                tmp_path,
                name,
                """SELECT * FROM (VALUES ([1, 3], 10), ([2], 4), ([0], 2), ([], 1))
                   t(python_file_counts, observations)""",
            )
        _parquet(
            db,
            tmp_path,
            "source_comparison",
            """SELECT * FROM (VALUES ('a', 1, 5, 2, 1), ('a', 2, 1, 1, 1), ('b', 2, 4, 2, 1))
               t(package, python_file_count, imports, declarations, matches)""",
        )
    for name in ("source_files", "python_imports", "toml_dependencies"):
        for lower, upper, expected in (
            (None, None, 17),
            (0, 0, 2),
            (None, 1, 12),
            (1, 3, 14),
            (2, 2, 4),
            (3, None, 10),
            (4, None, None),
        ):
            assert rows(
                tmp_path,
                name,
                "SELECT sum(observations) AS total FROM report",
                file_range=FileRange(lower, upper),
            ) == [{"total": expected}]

    (a,) = _package_ranks(tmp_path, "a", 10, False, FileRange(1, 2))
    assert (a["import_rank"], a["imports"], a["matches"]) == (1, 6, 2)
    (a,) = _package_ranks(tmp_path, "a", 10, False, FileRange(2, 2))
    assert (a["import_rank"], a["imports"], a["matches"]) == (2, 1, 1)
    assert not _mismatches(tmp_path, "imports", "a", 10, FileRange(2, 2))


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


def test_package_comparison_keeps_ranks_outside_top_and_missing_packages(tmp_path):
    pytest.importorskip("streamlit")
    from analyzer.dashboard import _package_ranks

    with duckdb.connect(config={"threads": "1"}) as db:
        _parquet(
            db,
            tmp_path,
            "top_third_party",
            """SELECT * FROM (VALUES ('b', 5), ('a', 5), ('c', 2))
               t(package, repository_count)""",
        )
        _parquet(
            db,
            tmp_path,
            "top_declared",
            """SELECT * FROM (VALUES ('new', 9, 'runtime', true), ('a', 7, 'runtime', true),
                  ('b', 1, 'runtime', true), ('c', 15, 'runtime', false), ('b', 12, 'build', true))
               t(package, repository_count, dependency_type, is_direct)""",
        )
    ranks = {
        row["package"]: (row["import_rank"], row["declaration_rank"])
        for row in _package_ranks(tmp_path, 2)
    }
    assert ranks == {"a": (1, 2), "b": (2, 3), "new": (None, 1)}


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
