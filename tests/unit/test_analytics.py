import duckdb

from analyzer.analytics.aggregation import (
    _aggregate_group,
    _load_resolution_evidence,
    _python_file_coverage_query,
    _python_file_ranking_query,
    _repo_input_queries,
)


def test_shared_content_counts_unique_repos_without_spilling():
    with duckdb.connect(
        config={"threads": "2", "memory_limit": "96MB", "max_temp_directory_size": "0B"}
    ) as db:
        db.execute("""
            CREATE TEMP TABLE python_files AS
            WITH modules AS (
                SELECT [
                    {'root_module': 'numpy', 'module_path': 'numpy',
                     'imported_symbol': NULL::VARCHAR, 'is_relative': false},
                    {'root_module': 'pandas', 'module_path': 'pandas',
                     'imported_symbol': NULL::VARCHAR, 'is_relative': false}
                ] AS imports
            )
            SELECT range(1, 25001) AS repo_ids, 'success' AS parse_status, imports FROM modules
            UNION ALL SELECT range(20000, 25002), 'partial', imports FROM modules
            UNION ALL SELECT [25002], 'success', []
            """)
        db.execute("""
            CREATE TEMP TABLE manifests_files AS
            SELECT range(1, 20001) AS repo_ids, 'success' AS parse_status,
                   'pyproject.toml' AS manifest_type,
                   'structural' AS manifest_identity,
                   [
                       {'package': 'numpy', 'dependency_type': 'runtime', 'is_direct': true},
                       {'package': 'pandas', 'dependency_type': 'optional', 'is_direct': true}
                   ] AS dependencies
            """)
        _load_resolution_evidence(db)
        _aggregate_group(db, 0, _repo_input_queries(db, sampled=False))
        assert db.sql("""
            SELECT root_module, repository_count FROM total_top_modules ORDER BY root_module
            """).fetchall() == [("numpy", 25_001), ("pandas", 25_001)]
        assert db.sql("""
            SELECT package, repository_count FROM total_top_declared ORDER BY package
            """).fetchall() == [("numpy", 20_000), ("pandas", 20_000)]
        assert db.sql("SELECT python_eligible FROM group_repo_counts").fetchall() == [
            (25_002,)
        ]


def test_exact_file_counts_include_each_content_once_and_keep_failed_files():
    with duckdb.connect(config={"threads": "1"}) as db:
        db.execute("""
            CREATE TEMP TABLE python_files AS
            SELECT 'blob-' || n AS content_id, [id, id] AS repo_ids,
                   CASE WHEN id = 3 OR (id = 2 AND n = 34) THEN 'error' ELSE 'success' END AS parse_status,
                   CASE WHEN n = 1 AND id IN (1, 2) THEN [
                       {'root_module': 'numpy', 'module_path': 'numpy',
                        'imported_symbol': NULL::VARCHAR, 'is_relative': false}
                   ] ELSE [] END AS imports
            FROM (VALUES (1, 33), (2, 34), (3, 34), (4, 2)) AS repos(id, depth),
                 LATERAL range(1, depth + 1) AS content(n)
            UNION ALL SELECT 'blob-1', [1], 'partial', []
        """)
        db.execute("""
            CREATE TEMP TABLE manifests_files AS
            SELECT [1, 5] AS repo_ids, 'success' AS parse_status, 'pyproject.toml' AS manifest_type,
                   'structural' AS manifest_identity, [
                       {'package': 'numpy', 'dependency_type': 'runtime', 'is_direct': true}
                   ] AS dependencies
        """)
        _load_resolution_evidence(db)
        inputs = _repo_input_queries(db, sampled=False, count_python_files=True)
        _aggregate_group(db, 0, inputs, count_python_files=True)
        assert db.sql(f"""
            SELECT python_file_count, python_observed, python_eligible, manifest_eligible
            FROM ({_python_file_coverage_query()}) ORDER BY python_file_count
        """).fetchall() == [(0, 0, 0, 1), (2, 1, 1, 0), (33, 1, 1, 1), (34, 2, 1, 0)]
        assert db.sql(
            _python_file_ranking_query("top_modules", "root_module, is_relative")
        ).fetchall() == [
            (33, "numpy", False, 1),
            (34, "numpy", False, 1),
        ]


def test_only_supported_direct_dependencies_prove_imported_packages():
    with duckdb.connect(config={"threads": "2"}) as db:
        db.execute("""
            CREATE TEMP TABLE python_files AS
            SELECT repo_ids, parse_status, [
                {'root_module': 'cv2', 'module_path': 'cv2',
                 'imported_symbol': NULL::VARCHAR, 'is_relative': false},
                {'root_module': 'numpy', 'module_path': 'numpy',
                 'imported_symbol': NULL::VARCHAR, 'is_relative': false},
                {'root_module': 'local_module', 'module_path': 'local_module',
                 'imported_symbol': NULL::VARCHAR, 'is_relative': false}
            ] AS imports
            FROM (VALUES ([1, 2, 3, 4], 'success'), ([1, 2], 'partial'), ([4], 'error'))
                 AS sources(repo_ids, parse_status)
            """)
        db.execute("""
            CREATE TEMP TABLE manifests_files AS
            SELECT repo_ids, parse_status, manifest_type, 'structural' AS manifest_identity,
                   [{'package': package, 'dependency_type': dependency_type,
                     'is_direct': is_direct}] AS dependencies
            FROM (VALUES
                ([1], 'success', 'pyproject.toml', 'opencv-python', 'build', true),
                ([2], 'success', 'poetry.lock', 'opencv-python', 'resolved', false),
                ([2], 'success', 'poetry.lock', 'local-module', 'resolved', false),
                ([3], 'partial', 'pyproject.toml', 'opencv-python', 'optional', true),
                ([3, 4], 'success', 'pyproject.toml', 'numpy', 'runtime', true),
                ([4], 'success', 'pyproject.toml', 'pandas', 'runtime', true)
            ) AS sources(repo_ids, parse_status, manifest_type, package, dependency_type, is_direct)
            """)
        _load_resolution_evidence(db)
        inputs = _repo_input_queries(db, sampled=False)
        _aggregate_group(db, 0, inputs)

        assert db.sql("""
            SELECT package, sum(repository_count)
            FROM total_top_third_party GROUP BY package ORDER BY package
            """).fetchall() == [("numpy", 4), ("opencv-python", 1)]
        assert db.sql("""
            SELECT package, sum(repository_count)
            FROM total_top_third_party_heuristic GROUP BY package ORDER BY package
            """).fetchall() == [("numpy", 2)]
        assert db.sql("""
            SELECT package, sum(repository_count)
            FROM total_top_third_party_declared GROUP BY package ORDER BY package
            """).fetchall() == [("numpy", 2), ("opencv-python", 1)]
        db.execute("DROP TABLE group_repo_counts")
        _aggregate_group(db, 0, inputs, extended=True)
        assert db.sql("""
            SELECT status, sum(repository_count) FROM total_dependency_mismatch
            WHERE root_module = 'cv2' GROUP BY status ORDER BY status
            """).fetchall() == [("ambiguous", 3), ("matched_direct", 1)]
        assert db.sql("""
            SELECT status, sum(repository_count) FROM total_dependency_mismatch
            WHERE root_module = 'local_module' OR (direction = 'declaration' AND package = 'pandas')
            GROUP BY status ORDER BY status
            """).fetchall() == [("python_incomplete", 1), ("unknown", 4)]
