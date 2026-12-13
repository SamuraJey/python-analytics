"""Separate file-level observations from comparisons on a common repository cohort."""

from pathlib import Path
from typing import TYPE_CHECKING

from analyzer.analytics.export import write_outputs
from analyzer.analytics.queries import GROUP_TABLES

if TYPE_CHECKING:
    import duckdb


_FILES = """
    SELECT 'Python' AS source, parser AS kind, parse_status, count(*) AS file_count
    FROM python_files GROUP BY parser, parse_status
    UNION ALL
    SELECT 'TOML', manifest_type, parse_status, count(*)
    FROM manifests_files GROUP BY manifest_type, parse_status
    ORDER BY ALL
"""

# Do not let the presence of a manifest affect the Python-only ranking. Resolve
# the small grouped result, not every import in the corpus. Ambiguous names
# stay ambiguous here, even if TOML could disambiguate them in a particular repo.
_IMPORTS = """
    WITH frequencies AS (
        SELECT parser, item.root_module AS root_module, item.module_path AS module_path,
               item.is_relative AS is_relative, item.is_dynamic AS is_dynamic,
               item.is_type_checking AS is_type_checking, count(*) AS observations
        FROM (SELECT parser, unnest(imports) AS item FROM python_files
              WHERE parse_status IN ('success', 'partial'))
        GROUP BY ALL
    ), aliases AS (
        SELECT root_module, count(*) AS candidates, min(package) AS package
        FROM package_aliases GROUP BY root_module
    )
    SELECT f.*, CASE WHEN is_relative THEN 'relative'
                     WHEN inventory_version IS NOT NULL THEN 'stdlib'
                     WHEN candidates = 1 THEN 'third_party'
                     WHEN candidates > 1 THEN 'ambiguous' ELSE 'unknown' END AS resolution,
           CASE WHEN NOT is_relative AND inventory_version IS NULL AND candidates = 1
                THEN package END AS package
    FROM frequencies AS f LEFT JOIN stdlib_names USING (root_module)
    LEFT JOIN aliases USING (root_module)
    ORDER BY ALL
"""

_DEPENDENCIES = """
    SELECT manifest_type, item.package AS package, item.dependency_type AS dependency_type,
           item.version AS version, count(*) AS observations
    FROM (SELECT manifest_type, unnest(dependencies) AS item FROM manifests_files
          WHERE parse_status IN ('success', 'partial')
            AND manifest_type IN ('pyproject.toml', 'poetry.lock', 'uv.lock'))
    WHERE item.package IS NOT NULL
    GROUP BY ALL
    ORDER BY ALL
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
    SELECT package, count(p.repo_id) AS imports, count(d.repo_id) AS declarations,
           count(*) FILTER (p.repo_id IS NOT NULL AND d.repo_id IS NOT NULL) AS matches
    FROM repo_packages p FULL JOIN declared d USING (repo_id, package)
    GROUP BY package
    ORDER BY package
"""


def write_sources(
    connection: duckdb.DuckDBPyConnection, output: Path, *, sampled: bool
) -> None:
    """Input views contain only processed Python files and TOML manifest shards."""
    write_outputs(
        connection,
        {
            output / "source_files.parquet": _FILES,
            output / "python_imports.parquet": _IMPORTS,
            output / "toml_dependencies.parquet": _DEPENDENCIES,
        },
        "parquet",
    )
    sample = "SEMI JOIN selected_repos USING (repo_id)" if sampled else ""
    connection.execute(
        f"CREATE TEMP TABLE cohort AS SELECT * FROM ({_COHORT}) {sample}"
    )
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
            output
            / "source_cohort.parquet": "SELECT count(*) AS repository_count FROM cohort",
            output / "source_comparison.parquet": _COMPARISON,
        },
        "parquet",
    )
