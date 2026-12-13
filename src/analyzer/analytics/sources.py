"""Separate file-level observations from comparisons on a common repository cohort."""

from pathlib import Path
from typing import TYPE_CHECKING

from analyzer.analytics._database import sql_string
from analyzer.analytics.export import write_outputs
from analyzer.analytics.queries import GROUP_TABLES

if TYPE_CHECKING:
    import duckdb


# A shared file belongs to the union of its owners' sizes. Store the exact
# set, not min/max (which would fill gaps) or one row per owner (duplicates).
# A TOML-only repo has size zero; an unowned file has no matching size.
_FILE_SIZES = """
    SELECT file_row_number, list_sort(list_distinct(list(coalesce(python_file_count, 0)))) AS sizes
    FROM (SELECT file_row_number, unnest(repo_ids) AS repo_id FROM source_batch)
    LEFT JOIN source_repo_sizes USING (repo_id)
    WHERE repo_id IS NOT NULL GROUP BY file_row_number
"""

_FILES = """
    SELECT '{source}' AS source, {kind} AS kind, parse_status,
           coalesce(sizes, []) AS python_file_counts, count(*) AS file_count
    FROM source_batch LEFT JOIN file_sizes USING (file_row_number)
    GROUP BY ALL
"""

# Each processed row is one file, even if it belongs to multiple repositories.
# Join sizes after deduplicating imports within a shard. The three projections
# overlap: never add path or package counts to the root-module totals.
_FILE_IMPORTS = """
    WITH expanded AS (
        SELECT file_row_number, parser, unnest(imports) AS item
        FROM source_batch WHERE parse_status IN ('success', 'partial')
    ), targets AS (
        SELECT file_row_number, parser, item.is_relative AS is_relative,
               item.root_module AS root_module,
               CASE WHEN item.is_relative OR contains(item.module_path, '.')
                    THEN item.module_path END AS module_path,
               CASE WHEN NOT item.is_relative AND a.candidates = 1 THEN a.package END AS package,
               item.is_dynamic AS dynamic_import, item.is_type_checking AS type_checking
        FROM expanded LEFT JOIN import_aliases a ON item.root_module = a.root_module
    ), per_file AS (
        SELECT file_row_number, parser, is_relative, root_module, module_path, package,
               bool_or(NOT dynamic_import) AS is_static,
               bool_or(dynamic_import) AS is_dynamic,
               bool_or(type_checking) AS is_type_checking
        FROM targets
        GROUP BY file_row_number, parser, is_relative,
                 GROUPING SETS ((root_module), (module_path), (package))
        HAVING coalesce(root_module, module_path, package) IS NOT NULL
    )
    SELECT parser, root_module, module_path, package, is_relative,
           is_static, is_dynamic, is_type_checking, coalesce(sizes, []) AS python_file_counts,
           count(*) AS file_count
    FROM per_file LEFT JOIN file_sizes USING (file_row_number) GROUP BY ALL
"""

_IMPORTS = """
    WITH frequencies AS (
        SELECT parser, root_module, module_path, package, is_relative,
               is_static, is_dynamic, is_type_checking, python_file_counts,
               sum(file_count)::BIGINT AS file_count
        FROM import_counts GROUP BY ALL
    )
    SELECT f.*, CASE WHEN f.root_module IS NULL THEN NULL
                     WHEN is_relative THEN 'relative'
                     WHEN inventory_version IS NOT NULL THEN 'stdlib'
                     WHEN candidates = 1 THEN 'third_party'
                     WHEN candidates > 1 THEN 'ambiguous' ELSE 'unknown' END AS resolution
    FROM frequencies f LEFT JOIN stdlib_names USING (root_module)
    LEFT JOIN import_aliases USING (root_module)
    ORDER BY ALL
"""

_DEPENDENCIES = """
    SELECT manifest_type, item.package AS package, item.dependency_type AS dependency_type,
           item.version AS version, coalesce(sizes, []) AS python_file_counts,
           count(*) AS observations
    FROM (SELECT file_row_number, manifest_type, unnest(dependencies) AS item FROM source_batch
          WHERE parse_status IN ('success', 'partial')
            AND manifest_type IN ('pyproject.toml', 'poetry.lock', 'uv.lock'))
    LEFT JOIN file_sizes USING (file_row_number)
    WHERE item.package IS NOT NULL
    GROUP BY ALL
"""

# Empty projects (including ones with no imports) belong in the denominator.
# A partial file could hide one side of a match, so exclude the entire repo.
_COHORT = """
    WITH projects AS (
        SELECT repo_id FROM (
            SELECT unnest(repo_ids) AS repo_id, parse_status FROM manifests_files
            WHERE manifest_type = 'pyproject.toml'
        ) GROUP BY repo_id HAVING bool_and(parse_status IS NOT DISTINCT FROM 'success')
    )
    SELECT repo_id FROM (
        SELECT unnest(repo_ids) AS repo_id, parse_status FROM python_files
    ) SEMI JOIN projects USING (repo_id)
    GROUP BY repo_id HAVING bool_and(parse_status IS NOT DISTINCT FROM 'success')
"""

_COMPARISON = """
    WITH declared AS (
        SELECT DISTINCT repo_id, package FROM repo_dependencies WHERE declaration_level > 0
    )
    SELECT package, python_file_count, count(p.repo_id) AS imports, count(d.repo_id) AS declarations,
           count(*) FILTER (p.repo_id IS NOT NULL AND d.repo_id IS NOT NULL) AS matches
    FROM repo_packages p FULL JOIN declared d USING (repo_id, package)
    JOIN cohort USING (repo_id)
    GROUP BY package, python_file_count
    ORDER BY ALL
"""


def _count_files(
    connection: duckdb.DuckDBPyConnection,
    paths: list[Path],
    source: str,
) -> None:
    python = source == "Python"
    view, kind = (
        ("python_files", "parser") if python else ("manifests_files", "manifest_type")
    )
    table, query = (
        ("import_counts", _FILE_IMPORTS)
        if python
        else ("dependency_counts", _DEPENDENCIES)
    )
    # Keep the file-level grouping shard-local. Parquet row numbers are stable
    # across scans, even with parallel readers and insertion order disabled.
    for index, path in enumerate(paths or [None]):
        batch = (
            f"SELECT * FROM read_parquet({sql_string(path)}, file_row_number=true, hive_partitioning=false)"
            if path
            else f"SELECT *, NULL::BIGINT AS file_row_number FROM {view}"
        )
        connection.execute(f"CREATE TEMP VIEW source_batch AS {batch}")
        connection.execute(f"CREATE TEMP TABLE file_sizes AS {_FILE_SIZES}")
        files = (
            "CREATE TEMP TABLE file_counts AS"
            if python and not index
            else "INSERT INTO file_counts"
        )
        connection.execute(f"{files} {_FILES.format(source=source, kind=kind)}")
        command = f"INSERT INTO {table}" if index else f"CREATE TEMP TABLE {table} AS"
        connection.execute(f"{command} {query}")
        connection.execute("DROP TABLE file_sizes")
        connection.execute("DROP VIEW source_batch")


def write_sources(
    connection: duckdb.DuckDBPyConnection,
    output: Path,
    python_paths: list[Path],
    toml_paths: list[Path],
    *,
    sampled: bool,
) -> None:
    if sampled:
        # Only repository comparisons are sampled. File-level reports always
        # cover the full input, including owners outside selected_repos.
        connection.execute("""
            CREATE TEMP TABLE source_repo_sizes AS
            SELECT repo_id, count(DISTINCT content_id) AS python_file_count
            FROM (SELECT content_id, unnest(repo_ids) AS repo_id FROM python_files)
            WHERE repo_id IS NOT NULL GROUP BY repo_id
        """)
    # Map aliases before deduplication: attr and attrs can name the same package.
    # Never use a project's manifests to disambiguate Python-only observations.
    connection.execute("""
        CREATE TEMP TABLE import_aliases AS
        SELECT root_module, count(*) AS candidates, min(package) AS package
        FROM package_aliases ANTI JOIN stdlib_names USING (root_module)
        GROUP BY root_module
    """)
    _count_files(connection, python_paths, "Python")
    write_outputs(connection, {output / "python_imports.parquet": _IMPORTS}, "parquet")
    connection.execute("DROP TABLE import_counts")
    connection.execute("DROP TABLE import_aliases")
    _count_files(connection, toml_paths, "TOML")
    write_outputs(
        connection,
        {
            output / "source_files.parquet": """
                SELECT source, kind, parse_status, python_file_counts, sum(file_count)::BIGINT AS file_count
                FROM file_counts GROUP BY ALL ORDER BY ALL""",
            output / "toml_dependencies.parquet": """
                SELECT manifest_type, package, dependency_type, version, python_file_counts,
                       sum(observations)::BIGINT AS observations
                FROM dependency_counts GROUP BY ALL ORDER BY ALL""",
        },
        "parquet",
    )
    connection.execute("DROP TABLE file_counts")
    connection.execute("DROP TABLE dependency_counts")
    sample = "SEMI JOIN selected_repos USING (repo_id)" if sampled else ""
    connection.execute(
        f"""CREATE TEMP TABLE cohort AS
            SELECT repo_id, python_file_count FROM ({_COHORT})
            JOIN source_repo_sizes USING (repo_id) {sample}"""
    )
    connection.execute("DROP TABLE source_repo_sizes")
    connection.execute("""
        CREATE TEMP VIEW repo_manifests AS
        SELECT * FROM (
            SELECT unnest(repo_ids) AS repo_id, manifest_type, manifest_identity, dependencies
            FROM manifests_files WHERE manifest_type = 'pyproject.toml' AND parse_status = 'success'
        ) SEMI JOIN cohort USING (repo_id)
    """)
    connection.execute(
        f"CREATE TEMP TABLE repo_dependencies AS {GROUP_TABLES['repo_dependencies']}"
    )
    # Expand only roots for the selected repositories. Expanding both lists in
    # one SELECT would zip repo_ids and imports and silently lose observations.
    connection.execute("""
        CREATE TEMP VIEW repo_imports AS
        SELECT repo_id, unnest(roots) AS root_module, false AS is_relative
        FROM (
            SELECT unnest(repo_ids) AS repo_id,
                   list_transform(imports, lambda i: CASE WHEN NOT i.is_relative THEN i.root_module END) AS roots
            FROM python_files WHERE parse_status = 'success' AND len(imports) > 0
        ) SEMI JOIN cohort USING (repo_id)
    """)
    for table in ("repo_resolution", "repo_packages"):
        connection.execute(f"CREATE TEMP VIEW {table} AS {GROUP_TABLES[table]}")
    write_outputs(
        connection,
        {
            output / "source_cohort.parquet": """
                SELECT python_file_count, count(*) AS repository_count
                FROM cohort GROUP BY python_file_count ORDER BY python_file_count""",
            output / "source_comparison.parquet": _COMPARISON,
        },
        "parquet",
    )
