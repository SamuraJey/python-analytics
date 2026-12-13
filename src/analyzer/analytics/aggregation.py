import shutil
import sys
from collections import defaultdict
from collections.abc import Iterable, Sequence
from hashlib import file_digest, sha256
from json import dumps
from pathlib import Path
from time import monotonic
from typing import TYPE_CHECKING

from analyzer.analytics._database import (
    database,
    parquet_source,
    repo_bucket_sql,
    select_repo_group,
    sql_string,
)
from analyzer.analytics.export import write_outputs
from analyzer.analytics.generation import AGGREGATION_VERSION, publish_generation
from analyzer.analytics.queries import (
    CORE_REPORT_NAMES,
    CORE_REPORTS,
    EXTENDED_REPORT_NAMES,
    EXTENDED_REPORTS,
    GROUP_INPUTS,
    GROUP_TABLES,
    PAIR_CARDINALITY,
    PYTHON_FILE_COVERAGE,
    PYTHON_FILE_RANKINGS,
    REPO_METRICS,
    REPO_OBSERVATIONS_BY_PYTHON_FILES,
    REPO_PYTHON_WITH_CONTENT,
)
from analyzer.analytics.sources import write_sources
from analyzer.config import analytics_temp_bytes
from analyzer.resolution.packages import ALIASES
from analyzer.resolution.stdlib import stdlib_inventory

if TYPE_CHECKING:
    import duckdb

    from analyzer.config import Config
    from analyzer.storage.state import State


def aggregate(
    config: Config, state: State, *, sample_path: Path | None = None, mode: str = "core"
) -> list[Path]:
    """Compute repository-level reports from the actual completed Parquet outputs."""
    if mode == "core":
        names = CORE_REPORT_NAMES
    elif mode == "extended":
        names = EXTENDED_REPORT_NAMES
    else:
        raise ValueError(f"Unknown analytics mode: {mode}")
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
            **(
                {"max_cooccurrence_pairs": config.analytics.max_cooccurrence_pairs}
                if mode == "extended"
                else {"source_ranges": "per-file-v1"}
            ),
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
        _write_reports(
            config, paths, shard_counts, inventory, output, sample_path, mode
        )

    directory = publish_generation(
        config.storage.analytics_dir,
        metadata,
        build_reports,
        mode=mode,
        retain_generations=config.analytics.retain_generations,
        max_report_bytes=config.analytics.max_report_bytes,
    )
    return [directory / f"{name}.parquet" for name in names]


def _write_reports(
    config: Config,
    paths: dict[str, list[Path]],
    shard_counts: list[tuple[str, str, int, int, int]],
    inventory: dict[str, str],
    output: Path,
    sample_path: Path | None,
    mode: str,
) -> None:
    groups = config.analytics.repo_groups
    extended = mode == "extended"
    reports = EXTENDED_REPORTS if extended else CORE_REPORTS
    started = monotonic()
    with database(config) as connection:
        connection.execute("SET preserve_insertion_order = false")
        scratch = _Scratch(connection, config)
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
        inputs = _repo_input_queries(
            connection, sampled=sample_path is not None, count_python_files=not extended
        )
        partitions = []
        if groups > 1:
            partitions = _partition_inputs(
                connection, scratch, paths, inputs, groups, extended=extended
            )
        _progress(f"Aggregating {mode}: 0/{groups} repository groups")
        pair_count = 0
        for group in range(groups):
            group_started = monotonic()
            group_inputs = inputs
            if partitions:
                files = partitions[group]
                group_inputs = {
                    view: _partition_query(files.get(view, ()), query)
                    for view, query in inputs.items()
                }
            pair_count += _aggregate_group(
                connection,
                group,
                group_inputs,
                extended=extended,
                count_python_files=not extended,
                collect_sizes=not extended and sample_path is None,
                core_scratch=None if extended else scratch,
            )
            if partitions:
                scratch.release(
                    path for paths_in_view in files.values() for path in paths_in_view
                )
            _progress(
                f"Aggregating {mode}: {group + 1}/{groups} repository groups "
                f"({monotonic() - group_started:.1f}s for this group, "
                f"{monotonic() - started:.1f}s elapsed)"
            )
        if extended:
            _progress("Aggregating extended: counting package pairs")
            _write_pair_totals(
                connection, groups, pair_count, config.analytics.max_cooccurrence_pairs
            )
        _progress(
            f"Writing {len(EXTENDED_REPORT_NAMES if extended else CORE_REPORT_NAMES)} {mode} reports"
        )
        queries = {}
        for name, report in reports.items():
            table = f"total_{name}"
            if not extended:
                parts = sorted((scratch.root / table).glob("*.parquet"))
                sources = ", ".join(sql_string(path) for path in parts)
                connection.execute(
                    f"CREATE TEMP VIEW {table} AS SELECT * FROM read_parquet([{sources}], hive_partitioning=false)"
                )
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
                FROM {table}
                GROUP BY {report.dimensions}
                ORDER BY repository_count DESC, {report.dimensions}
            """
            if not extended:
                queries[output / f"{PYTHON_FILE_RANKINGS[name]}.parquet"] = (
                    _python_file_ranking_query(name, report.dimensions)
                )
                _progress(f"Writing {name} and {PYTHON_FILE_RANKINGS[name]}")
                write_outputs(connection, queries, "parquet")
                queries.clear()
                connection.execute(f"DROP VIEW {table}")
                scratch.release(parts)
        if not extended:
            queries[output / f"{PYTHON_FILE_COVERAGE}.parquet"] = (
                _python_file_coverage_query()
            )
            queries[output / "coverage.parquet"] = _coverage_query(
                connection, shard_counts, paths, sampled=sample_path is not None
            )
        write_outputs(connection, queries, "parquet")
        if not extended:
            # Completed manifests are partitioned by input language. Never infer
            # the original source from a dependency or include Python's setup.py.
            toml = [p for p in paths["manifests"] if p.parent.name == "toml"]
            connection.execute("DROP VIEW manifests_files")
            parquet_source(connection, "manifests", toml)
            _progress("Writing Python, TOML and paired repository statistics")
            write_sources(
                connection,
                output,
                paths["python"],
                toml,
                sampled=sample_path is not None,
            )


def _progress(message: str) -> None:
    print(message, file=sys.stderr, flush=True)


def _repo_input_queries(
    connection: duckdb.DuckDBPyConnection,
    *,
    sampled: bool,
    count_python_files: bool = False,
) -> dict[str, str]:
    select_repo_group(connection, 0, 1)
    sample_join = (
        "SEMI JOIN selected_repos s ON s.repo_id = r.repo_id" if sampled else ""
    )
    inputs = GROUP_INPUTS
    if count_python_files:
        inputs = {**inputs, "repo_python": REPO_PYTHON_WITH_CONTENT}
    return {
        view: query.format(sample_join=sample_join) for view, query in inputs.items()
    }


class _Scratch:
    """Share the DuckDB spill quota with compressed input partitions and group counts."""

    def __init__(self, connection: duckdb.DuckDBPyConnection, config: Config) -> None:
        self.connection = connection
        self.root = Path(
            connection.execute("SELECT current_setting('temp_directory')").fetchone()[0]
        )
        self.limit = analytics_temp_bytes(config.analytics.max_temp_directory_size)
        self.reserve = config.storage.min_free_bytes
        self.bytes = 0

    def add(self, paths: Iterable[Path], label: str) -> None:
        self.bytes += sum(path.stat().st_blocks * 512 for path in paths)
        if self.bytes > self.limit:
            raise ValueError(
                f"{label} exceed analytics.max_temp_directory_size "
                f"({self.bytes:,} > {self.limit:,} bytes total staged)"
            )
        if shutil.disk_usage(self.root).free < self.reserve:
            raise ValueError(f"Disk reserve reached while staging {label.lower()}")
        self._update_spill_limit()

    def release(self, paths: Iterable[Path]) -> None:
        for path in paths:
            self.bytes -= path.stat().st_blocks * 512
            path.unlink()
        self._update_spill_limit()

    def _update_spill_limit(self) -> None:
        self.connection.execute(
            f"SET max_temp_directory_size = '{self.limit - self.bytes}B'"
        )

    def write_total(self, table: str, group: int, query: str) -> None:
        directory = self.root / table
        if group == 0:
            directory.mkdir()
        path = directory / f"{group}.parquet"
        self.connection.execute(
            f"COPY ({query}) TO {sql_string(path)} (FORMAT PARQUET, COMPRESSION ZSTD)"
        )
        self.add((path,), f"Compressed Core group totals ({table}, group {group + 1})")


def _partition_inputs(
    connection: duckdb.DuckDBPyConnection,
    scratch: _Scratch,
    paths: dict[str, list[Path]],
    inputs: dict[str, str],
    groups: int,
    *,
    extended: bool,
) -> list[dict[str, list[Path]]]:
    staging = scratch.root / "partitions"
    partitions: list[dict[str, list[Path]]] = [{} for _ in range(groups)]
    bucket = repo_bucket_sql("repo_id", groups)
    symbol = "item.imported_symbol" if extended else "NULL::VARCHAR"
    content_id = "" if extended else "content_id, "
    projections = {
        "python": f"""
            {content_id}repo_ids, parse_status,
            list_transform(imports, lambda item: struct_pack(
                root_module := item.root_module, module_path := item.module_path,
                imported_symbol := {symbol}, is_relative := item.is_relative
            )) AS imports
        """,
        "manifests": """
            repo_ids, parse_status, manifest_type, manifest_identity,
            list_transform(dependencies, lambda item: struct_pack(
                package := item.package, dependency_type := item.dependency_type,
                is_direct := item.is_direct
            )) AS dependencies
        """,
    }
    connection.execute("SET partitioned_write_flush_threshold = 32768")
    for kind, projection in projections.items():
        sources = paths[kind]
        if not sources:
            continue
        view = f"repo_{kind}"
        _progress(f"Preparing {kind} input (groups: {groups}, shards: {len(sources)})")
        (staging / kind).mkdir(parents=True)
        for index, source in enumerate(sources, 1):
            batch = staging / kind / str(index)
            connection.execute(f"""
                COPY (
                    WITH {kind}_files AS (
                        SELECT {projection}
                        FROM read_parquet({sql_string(source.absolute())}, hive_partitioning = false)
                    )
                    SELECT {bucket} AS repo_group, * FROM ({inputs[view]})
                ) TO {sql_string(batch)}
                (FORMAT parquet, COMPRESSION zstd, PARTITION_BY (repo_group), ROW_GROUP_SIZE 16384)
            """)
            parts = list(batch.glob("repo_group=*/*.parquet"))
            for path in parts:
                group = int(path.parent.name.split("=", 1)[1])
                partitions[group].setdefault(view, []).append(path)
            scratch.add(
                parts,
                f"Compressed aggregation partitions ({kind} shard {index}/{len(sources)})",
            )
            _progress(
                f"Prepared {kind} shard {index}/{len(sources)} "
                f"({scratch.bytes / 1024**2:.1f} MiB staged)"
            )
    return partitions


def _partition_query(paths: Sequence[Path], empty_query: str) -> str:
    if not paths:
        return f"SELECT * FROM ({empty_query}) LIMIT 0"
    paths_sql = ", ".join(sql_string(path) for path in paths)
    return f"SELECT * FROM read_parquet([{paths_sql}], hive_partitioning = false)"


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
    connection: duckdb.DuckDBPyConnection,
    group: int,
    inputs: dict[str, str],
    *,
    extended: bool = False,
    count_python_files: bool = False,
    collect_sizes: bool = False,
    core_scratch: _Scratch | None = None,
) -> int:
    for view, query in inputs.items():
        connection.execute(f"CREATE TEMP VIEW {view} AS {query}")
    for table, query in GROUP_TABLES.items():
        if count_python_files and table == "repo_observations":
            query = REPO_OBSERVATIONS_BY_PYTHON_FILES
        connection.execute(f"CREATE TEMP TABLE {table} AS {query}")

    reports = EXTENDED_REPORTS if extended else CORE_REPORTS
    targets = {
        f"total_{name}": (
            f"""SELECT {report.dimensions}, python_file_count, count(*) AS repository_count
                FROM ({report.repo_rows}) AS items JOIN repo_observations USING (repo_id)
                GROUP BY {report.dimensions}, python_file_count"""
            if count_python_files
            else report.local_counts
        )
        for name, report in reports.items()
        if name != "package_cooccurrence"
    }
    pair_count = 0
    if extended:
        pair_count = connection.execute(PAIR_CARDINALITY).fetchone()[0]
        targets["pair_packages"] = f"""
            SELECT {group} AS repo_group, repo_id, package FROM repo_packages
        """
    metrics = ", ".join(
        f"count(*) FILTER (WHERE {condition}) AS {name}"
        for name, condition in REPO_METRICS.items()
    )
    targets["group_repo_counts"] = (
        f"SELECT python_file_count, {metrics} FROM repo_observations GROUP BY python_file_count"
        if count_python_files
        else f"SELECT {metrics} FROM repo_observations"
    )
    if collect_sizes:
        # Reuse the exact counts before dropping this partition's observations.
        targets["source_repo_sizes"] = (
            "SELECT repo_id, python_file_count FROM repo_observations WHERE has_python"
        )
    for table, query in targets.items():
        if core_scratch is not None and table not in (
            "group_repo_counts",
            "source_repo_sizes",
        ):
            core_scratch.write_total(table, group, query)
            continue
        start = (
            f"CREATE TEMP TABLE {table} AS" if group == 0 else f"INSERT INTO {table}"
        )
        connection.execute(f"{start} {query}")

    for table in reversed(GROUP_TABLES):
        connection.execute(f"DROP TABLE {table}")
    for view in inputs:
        connection.execute(f"DROP VIEW {view}")
    return pair_count


def _python_file_coverage_query() -> str:
    totals = ", ".join(f"sum({metric})::BIGINT AS {metric}" for metric in REPO_METRICS)
    return f"""
        SELECT python_file_count, {totals}
        FROM group_repo_counts
        GROUP BY python_file_count ORDER BY python_file_count
    """


def _python_file_ranking_query(name: str, dimensions: str) -> str:
    return f"""
        SELECT python_file_count, {dimensions},
               sum(repository_count)::BIGINT AS repository_count
        FROM total_{name}
        GROUP BY python_file_count, {dimensions}
        ORDER BY python_file_count, {dimensions}
    """


def _write_pair_totals(
    connection: duckdb.DuckDBPyConnection, groups: int, count: int, limit: int
) -> None:
    if count > limit:
        raise ValueError(
            f"Exact package co-occurrence requires {count:,} repository-package pairs, "
            f"exceeding analytics.max_cooccurrence_pairs ({limit:,})"
        )
    # The global preflight is complete. Keep the quadratic operation group-local.
    if count == 0:
        connection.execute("""
            CREATE TEMP TABLE total_package_cooccurrence (
                package_a VARCHAR, package_b VARCHAR, repository_count BIGINT
            )
        """)
        return
    report = EXTENDED_REPORTS["package_cooccurrence"]
    for group in range(groups):
        connection.execute(f"""
            CREATE OR REPLACE TEMP VIEW repo_packages AS
            SELECT repo_id, package FROM pair_packages WHERE repo_group = {group}
        """)
        start = (
            "CREATE TEMP TABLE total_package_cooccurrence AS"
            if group == 0
            else "INSERT INTO total_package_cooccurrence"
        )
        connection.execute(f"{start} {report.local_counts}")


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
                   coalesce(sum({metric}), 0)::BIGINT FROM group_repo_counts"""
        for metric in REPO_METRICS
    ]
    return (
        " UNION ALL ".join(sections)
        + " ORDER BY scope, section, subject, status, metric"
    )
