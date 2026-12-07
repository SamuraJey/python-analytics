import duckdb

from analyzer.analytics.aggregation import (
    _aggregate_group,
    _load_resolution_evidence,
    _prepare_group_inputs,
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
        _prepare_group_inputs(db, 1, sampled=False)
        _aggregate_group(db, 0)
        assert db.sql("""
            SELECT root_module, repository_count FROM total_top_modules ORDER BY root_module
            """).fetchall() == [("numpy", 25_001), ("pandas", 25_001)]
        assert db.sql("""
            SELECT package, repository_count FROM total_top_declared ORDER BY package
            """).fetchall() == [("numpy", 20_000), ("pandas", 20_000)]
        assert db.sql("SELECT python_eligible FROM group_repo_counts").fetchall() == [
            (25_002,)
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
        _prepare_group_inputs(db, 2, sampled=False)
        for group in range(2):
            _aggregate_group(db, group)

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
        for group in range(2):
            _aggregate_group(db, group, extended=True)
        assert db.sql("""
            SELECT status, sum(repository_count) FROM total_dependency_mismatch
            WHERE root_module = 'cv2' GROUP BY status ORDER BY status
            """).fetchall() == [("ambiguous", 3), ("matched_direct", 1)]
        assert db.sql("""
            SELECT status, sum(repository_count) FROM total_dependency_mismatch
            WHERE root_module = 'local_module' OR (direction = 'declaration' AND package = 'pandas')
            GROUP BY status ORDER BY status
            """).fetchall() == [("python_incomplete", 1), ("unknown", 4)]
