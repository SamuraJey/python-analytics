import duckdb
import pytest

from analyzer.analytics.aggregation import (
    _aggregate_group,
    _load_resolution_evidence,
    _repo_input_queries,
    _write_reports,
)
from analyzer.analytics.export import write_outputs
from analyzer.analytics.generation import publish_generation, report_directory
from analyzer.analytics.queries import CORE_REPORT_NAMES, EXTENDED_REPORT_NAMES
from analyzer.config import Analytics, Config


def test_mismatch_observation_scope_and_exclusive_package_evidence():
    with duckdb.connect(config={"threads": "1"}) as db:
        db.execute("""
            CREATE TEMP TABLE python_files AS
            SELECT range(1, 9) AS repo_ids, 'success' AS parse_status,
                   [struct_pack(root_module := 'numpy', module_path := 'numpy',
                       imported_symbol := NULL::VARCHAR, is_relative := false)] AS imports
        """)
        db.execute("""
            CREATE TEMP TABLE manifests_files AS
            SELECT [repo_id] AS repo_ids, parse_status, manifest_type, manifest_identity,
                   CASE WHEN dependency_type IS NULL THEN [] ELSE [struct_pack(
                       package := 'numpy', dependency_type := dependency_type,
                       is_direct := dependency_type <> 'resolved')] END AS dependencies
            FROM (VALUES
                (1, 'success', 'setup.py', 'path_confirmed', NULL),
                (2, 'success', 'setup.cfg', 'structural', NULL),
                (3, 'success', 'pyproject.toml', 'path_confirmed', 'build'),
                (4, 'success', 'poetry.lock', 'path_confirmed', 'resolved'),
                (5, 'partial', 'pyproject.toml', 'structural', 'development'),
                (6, 'success', 'pyproject.toml', 'structural', 'runtime'),
                (6, 'partial', 'setup.py', 'path_confirmed', 'optional'),
                (8, 'partial', 'setup.cfg', 'path_confirmed', NULL)
            ) AS src(repo_id, parse_status, manifest_type, manifest_identity, dependency_type)
        """)
        _load_resolution_evidence(db)
        inputs = _repo_input_queries(db, sampled=False)
        _aggregate_group(db, 0, inputs)
        assert [
            db.sql(
                f"SELECT package, repository_count FROM total_top_third_party{suffix}"
            ).fetchall()
            for suffix in ("", "_heuristic", "_declared", "_confirmed")
        ] == [[("numpy", 8)], [("numpy", 6)], [("numpy", 1)], [("numpy", 1)]]
        assert db.sql("""
            SELECT dependency_type, repository_count FROM total_top_declared ORDER BY dependency_type
        """).fetchall() == [
            ("build", 1),
            ("development", 1),
            ("optional", 1),
            ("resolved", 1),
            ("runtime", 1),
        ]
        assert db.sql("""
            SELECT direct_manifest_observed, direct_manifest_path_confirmed,
                   direct_manifest_structural_only FROM group_repo_counts
        """).fetchall() == [(3, 1, 2)]
        db.execute("DROP TABLE group_repo_counts")
        _aggregate_group(db, 0, inputs, extended=True)
        assert db.sql("""
            SELECT status, manifest_identity, repository_count
            FROM total_dependency_mismatch WHERE direction = 'import' ORDER BY status
        """).fetchall() == [
            ("direct_manifest_unobserved", None, 4),
            ("direct_not_observed", None, 1),
            ("direct_not_observed_structural", None, 1),
            ("matched_direct", "structural", 1),
            ("matched_path_confirmed", "path_confirmed", 1),
        ]
        assert db.sql("""
            SELECT dependency_type, manifest_identity, repository_count
            FROM total_dependency_mismatch WHERE direction = 'declaration' ORDER BY dependency_type
        """).fetchall() == [
            ("development", "structural", 1),
            ("optional", "path_confirmed", 1),
            ("runtime", "structural", 1),
        ]


def test_exact_pair_budget_is_cumulative_and_preserves_published_modes(tmp_path):
    root = tmp_path / "analytics"
    source = tmp_path / "python.parquet"
    other_source = tmp_path / "other-python.parquet"
    with duckdb.connect(config={"threads": "1"}) as db:
        db.execute("""
            CREATE TEMP TABLE input AS
            WITH repos AS (
                SELECT min(id) AS id FROM range(1, 101) AS ids(id)
                GROUP BY md5_number_lower(id::VARCHAR) % 2
            ), modules AS (
                SELECT list(struct_pack(root_module := root, module_path := root,
                    imported_symbol := NULL::VARCHAR, is_relative := false,
                    is_dynamic := false, is_type_checking := false)) AS imports
                FROM (VALUES ('attr'), ('attrs'), ('numpy'), ('pandas')) AS roots(root)
            )
            SELECT 'shared' AS content_id, [id, id] AS repo_ids, 'success' AS parse_status, imports
            FROM repos CROSS JOIN modules
            UNION ALL
            SELECT 'shared', [id], 'partial', imports FROM repos CROSS JOIN modules
            UNION ALL
            SELECT 'extra-' || n, [(SELECT min(id) FROM repos)],
                   CASE WHEN n = 4 THEN 'error' ELSE 'success' END, []
            FROM range(1, 5) t(n)
            UNION ALL
            SELECT 'empty-' || n, [101], 'success', [] FROM range(1, 4) t(n)
            UNION ALL
            SELECT 'broken-' || n, [102], 'error', [] FROM range(1, 4) t(n)
            """)
        write_outputs(
            db,
            {
                source: "SELECT *, 'ast' AS parser FROM input WHERE parse_status = 'success'",
                other_source: "SELECT *, 'tree-sitter' AS parser FROM input WHERE parse_status <> 'success'",
            },
            "parquet",
        )

    config = Config(
        analytics=Analytics(
            threads=1,
            temp_directory=tmp_path / "spill",
            repo_groups=2,
            max_cooccurrence_pairs=6,
        )
    )
    paths = {"python": [source, other_source], "manifests": []}

    def publish(mode, config):
        return publish_generation(
            root,
            {"pair_limit": config.analytics.max_cooccurrence_pairs},
            lambda output: _write_reports(
                config, paths, [], {"sys": "test"}, output, None, mode
            ),
            mode=mode,
        )

    core = publish("core", config)
    extended = publish("extended", config)
    assert {p.stem for p in core.glob("*.parquet")} == set(CORE_REPORT_NAMES)
    assert {p.stem for p in extended.glob("*.parquet")} == set(EXTENDED_REPORT_NAMES)
    with duckdb.connect(config={"threads": "1"}) as db:
        assert db.execute(
            """SELECT python_file_count, python_observed, python_eligible
               FROM read_parquet(?) ORDER BY python_file_count""",
            [str(core / "python_file_counts.parquet")],
        ).fetchall() == [
            (1, 1, 1),
            (3, 2, 1),
            (5, 1, 1),
        ]
        assert db.execute(
            """SELECT python_file_count, repository_count
               FROM read_parquet(?) WHERE root_module = 'numpy' ORDER BY python_file_count""",
            [str(core / "top_modules_by_python_file_count.parquet")],
        ).fetchall() == [(1, 1), (5, 1)]
        # Each file imports both attr and attrs. Both names map to one package,
        # regardless of how many repos the file belongs to.
        assert db.execute(
            """SELECT parser, sum(file_count) FROM read_parquet(?)
               WHERE package = 'attrs' GROUP BY parser ORDER BY parser""",
            [str(core / "python_imports.parquet")],
        ).fetchall() == [("ast", 2), ("tree-sitter", 2)]
        assert db.read_parquet(
            str(extended / "package_cooccurrence.parquet")
        ).fetchall() == [
            ("attrs", "numpy", 2, 3),
            ("attrs", "pandas", 2, 3),
            ("numpy", "pandas", 2, 3),
        ]

    limited = config.model_copy(
        update={
            "analytics": config.analytics.model_copy(
                update={"max_cooccurrence_pairs": 5}
            )
        }
    )
    with pytest.raises(
        ValueError, match=r"requires 6 .*analytics.max_cooccurrence_pairs \(5\)"
    ):
        publish("extended", limited)
    no_stage_space = config.model_copy(
        update={
            "analytics": config.analytics.model_copy(
                update={"max_cooccurrence_pairs": 7, "max_temp_directory_size": "1B"}
            )
        }
    )
    with pytest.raises(
        ValueError,
        match=r"Compressed aggregation partitions \(python shard 1/2\) exceed",
    ):
        publish("extended", no_stage_space)
    no_rollup_space = config.model_copy(
        update={
            "analytics": config.analytics.model_copy(
                update={
                    "repo_groups": 1,
                    "max_cooccurrence_pairs": 7,
                    "max_temp_directory_size": "1B",
                }
            )
        }
    )
    with pytest.raises(
        ValueError, match="Compressed Core group totals.*max_temp_directory_size"
    ):
        publish("core", no_rollup_space)
    assert not list(config.analytics.temp_directory.iterdir())
    assert report_directory(root, mode="extended") == extended
    assert report_directory(root, mode="core") == core
