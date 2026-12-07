from collections import defaultdict
from hashlib import file_digest, sha256
from json import dumps
from pathlib import Path
from typing import TYPE_CHECKING

from analyzer.analytics._database import (
    database,
    parquet_source,
    select_repo_group,
    sql_string,
)
from analyzer.analytics.export import write_outputs
from analyzer.analytics.generation import AGGREGATION_VERSION, publish_generation
from analyzer.analytics.queries import (
    GROUP_INPUTS,
    GROUP_TABLES,
    REPO_METRICS,
    REPORT_NAMES,
    REPORTS,
)
from analyzer.resolution.packages import ALIASES
from analyzer.resolution.stdlib import stdlib_inventory

if TYPE_CHECKING:
    import duckdb

    from analyzer.config import Config
    from analyzer.storage.state import State


def aggregate(
    config: Config, state: State, *, sample_path: Path | None = None
) -> list[Path]:
    """Compute repository-level reports from the actual completed Parquet outputs."""
    paths = state.completed_outputs()
    shard_counts = _shard_counts(state.status())
    sample_digest = None
    if sample_path is not None:
        with sample_path.open("rb") as stream:
            sample_digest = file_digest(stream, "sha256").hexdigest()
    inventory = stdlib_inventory()
    metadata = {
        "aggregation_version": AGGREGATION_VERSION,
        "settings": {
            "repo_groups": config.analytics.repo_groups,
            "sensitivity_limits": config.analytics.sensitivity_limits,
            "resolution_sha256": sha256(
                dumps([inventory, ALIASES], sort_keys=True).encode()
            ).hexdigest(),
        },
        "sample_sha256": sample_digest,
        "inputs": state.completed_provenance(),
        "registered_shards": shard_counts,
    }

    def build_reports(output: Path) -> None:
        _write_reports(config, paths, shard_counts, inventory, output, sample_path)

    directory = publish_generation(
        config.storage.analytics_dir, metadata, build_reports
    )
    return [directory / f"{name}.parquet" for name in REPORT_NAMES]


def _write_reports(
    config: Config,
    paths: dict[str, list[Path]],
    shard_counts: list[tuple[str, str, int, int, int]],
    inventory: dict[str, str],
    output: Path,
    sample_path: Path | None,
) -> None:
    groups = config.analytics.repo_groups
    with database(config) as connection:
        for kind in ("python", "manifests"):
            parquet_source(connection, kind, paths[kind])
        _load_resolution_evidence(connection, inventory)
        if sample_path is not None:
            connection.execute(f"""
                CREATE TEMP TABLE selected_repos AS
                SELECT DISTINCT repo_id::BIGINT AS repo_id
                FROM read_parquet({sql_string(sample_path.absolute())}, hive_partitioning = false)
                WHERE repo_id IS NOT NULL
            """)
        for group in range(groups):
            _aggregate_group(connection, group, groups, sampled=sample_path is not None)
        coverage = _coverage_query(
            connection, shard_counts, paths, sampled=sample_path is not None
        )
        queries = {}
        for name, report in REPORTS.items():
            denominator = (
                ""
                if report.denominator is None
                else f"""
                , (SELECT sum({report.denominator})::BIGINT FROM group_repo_counts)
                    AS eligible_repository_count
            """
            )
            queries[output / f"{name}.parquet"] = f"""
                SELECT {report.dimensions}, sum(repository_count)::BIGINT AS repository_count
                       {denominator}
                FROM total_{name}
                GROUP BY {report.dimensions}
                ORDER BY repository_count DESC, {report.dimensions}
            """
        queries[output / "coverage.parquet"] = coverage
        write_outputs(connection, queries, "parquet")


def _load_resolution_evidence(
    connection: duckdb.DuckDBPyConnection, inventory: dict[str, str] | None = None
) -> None:
    connection.execute(
        "CREATE TEMP TABLE stdlib_names(root_module VARCHAR, inventory_version VARCHAR)"
    )
    connection.executemany(
        "INSERT INTO stdlib_names VALUES (?, ?)",
        (stdlib_inventory() if inventory is None else inventory).items(),
    )
    connection.execute(
        "CREATE TEMP TABLE package_aliases(root_module VARCHAR, package VARCHAR)"
    )
    connection.executemany(
        "INSERT INTO package_aliases VALUES (?, ?)",
        ((root, package) for root, packages in ALIASES.items() for package in packages),
    )


def _aggregate_group(
    connection: duckdb.DuckDBPyConnection, group: int, groups: int, *, sampled: bool
) -> None:
    select_repo_group(connection, group, groups)
    sample_join = (
        "SEMI JOIN selected_repos s ON s.repo_id = r.repo_id" if sampled else ""
    )
    for view, query in GROUP_INPUTS.items():
        connection.execute(
            f"CREATE TEMP VIEW {view} AS {query.format(sample_join=sample_join)}"
        )
    for table, query in GROUP_TABLES.items():
        connection.execute(f"CREATE TEMP TABLE {table} AS {query}")

    targets = {f"total_{name}": report.local_counts for name, report in REPORTS.items()}
    metrics = ", ".join(
        f"count(*) FILTER (WHERE {condition}) AS {name}"
        for name, condition in REPO_METRICS.items()
    )
    targets["group_repo_counts"] = f"SELECT {metrics} FROM repo_observations"
    for table, query in targets.items():
        start = (
            f"CREATE TEMP TABLE {table} AS" if group == 0 else f"INSERT INTO {table}"
        )
        connection.execute(f"{start} {query}")

    for table in reversed(GROUP_TABLES):
        connection.execute(f"DROP TABLE {table}")
    for view in GROUP_INPUTS:
        connection.execute(f"DROP VIEW {view}")


def _shard_counts(shard_status: list[dict]) -> list[tuple[str, str, int, int, int]]:
    counts = defaultdict(lambda: [0, 0, 0])
    for row in shard_status:
        totals = counts[row["language"], row["status"]]
        totals[0] += 1
        totals[1] += row["processed_rows"]
        totals[2] += row["failed_rows"]
    return [
        (language, status, *totals)
        for (language, status), totals in sorted(counts.items())
    ]


def _coverage_query(
    connection: duckdb.DuckDBPyConnection,
    shard_counts: list[tuple[str, str, int, int, int]],
    paths: dict[str, list[Path]],
    *,
    sampled: bool,
) -> str:
    connection.execute("""
        CREATE TEMP TABLE shard_counts(
            language VARCHAR, status VARCHAR, shards BIGINT, input_rows BIGINT, failed_rows BIGINT
        )
    """)
    if shard_counts:
        connection.executemany(
            "INSERT INTO shard_counts VALUES (?, ?, ?, ?, ?)", shard_counts
        )

    sections = [
        f"""SELECT 'registered_shards' AS scope, 'shards' AS section, language AS subject,
                   status, '{metric}' AS metric, {metric} AS count FROM shard_counts"""
        for metric in ("shards", "input_rows", "failed_rows")
    ]
    sections += [
        f"""SELECT 'completed_outputs', 'result_parquet', '{kind}', NULL, 'files',
                   {len(paths[kind])}::BIGINT"""
        for kind in ("python", "manifests")
    ]
    sections.extend(
        (
            """SELECT 'completed_outputs', 'python_parse', 'Python', parse_status,
                  'result_rows', count(*)
           FROM python_files GROUP BY parse_status""",
            """SELECT 'completed_outputs', 'manifest_parse', coalesce(manifest_type, 'unrecognized'),
                  parse_status, 'result_rows', count(*)
           FROM manifests_files GROUP BY manifest_type, parse_status""",
        )
    )
    repo_scope = "repository_sample" if sampled else "completed_outputs"
    sections += [
        f"""SELECT '{repo_scope}', 'repositories', NULL, '{metric}', 'repositories',
                   sum({metric})::BIGINT FROM group_repo_counts"""
        for metric in REPO_METRICS
    ]
    return (
        " UNION ALL ".join(sections)
        + " ORDER BY scope, section, subject, status, metric"
    )
