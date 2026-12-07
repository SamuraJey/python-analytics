from __future__ import annotations

import json
from dataclasses import asdict
from hashlib import file_digest, sha256
from pathlib import Path
from typing import TYPE_CHECKING

from analyzer.analytics._database import (
    database,
    parquet_source,
    select_repo_group,
    sql_string,
)
from analyzer.analytics.aggregation import _load_resolution_evidence
from analyzer.analytics.export import write_outputs
from analyzer.analytics.generation import (
    AGGREGATION_VERSION,
    publish_diagnostics,
    report_directory,
)
from analyzer.analytics.queries import GROUP_INPUTS, GROUP_TABLES
from analyzer.dataset.discovery import discover
from analyzer.models import Shard

if TYPE_CHECKING:
    import duckdb

    from analyzer.config import Config
    from analyzer.storage.state import State


_TARGETS = ("django", "numpy", "typing_extensions")
_EDGES = (0, 1, 2, 5, 10, 25, 100, 1000, 10000)


def _source(config: Config) -> dict:
    mirror = config.dataset.local_dir
    return {
        "bucket": config.dataset.bucket,
        "mirror": str(mirror.resolve()) if mirror is not None else None,
    }


def create_plan(config: Config, output: Path, seed: int) -> dict:
    config = config.model_copy(
        update={
            "dataset": config.dataset.model_copy(
                update={"languages": ["Python", "TOML"]}
            )
        }
    )
    inventory = discover(config)
    available = {
        language: sum(shard.language == language for shard in inventory)
        for language in config.dataset.languages
    }
    ordered = sorted(
        (shard for shard in inventory if shard.language == "Python"),
        key=lambda shard: (
            sha256(f"{seed}:{shard.remote_path}".encode()).digest(),
            shard.remote_path,
        ),
    )
    if not ordered:
        raise ValueError("No Python shards to plan")
    plan = {
        "source": _source(config),
        "seed": seed,
        "available": available,
        "checkpoints": [size for size in (1, 5, 10, 20) if size <= len(ordered)],
        "shards": [asdict(shard) for shard in ordered[:20]],
    }
    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open("x", encoding="utf-8") as stream:
        json.dump(plan, stream, indent=2)
        stream.write("\n")
    return plan


def read_plan(config: Config, path: Path) -> dict:
    plan = json.loads(path.read_text(encoding="utf-8"))
    if plan["source"] != _source(config):
        raise ValueError("Plan and configuration refer to different dataset sources")
    return plan


def register_stage(config: Config, state: State, path: Path, checkpoint: int) -> None:
    plan = read_plan(config, path)
    if checkpoint not in plan["checkpoints"]:
        raise ValueError(f"Choose a checkpoint from {plan['checkpoints']}")
    selected = [Shard(**entry) for entry in plan["shards"][:checkpoint]]
    before = {shard for shard in state.list_shards() if shard.language == "Python"}
    if not before.issubset(selected):
        raise ValueError(
            "State already contains Python shards outside this stage; use a separate study"
        )
    state.register(selected, ["Python"])


_FILES = """
    SELECT content_id, size_bytes, parse_status,
           coalesce(list_distinct(repo_ids), []::BIGINT[]) AS repos,
           len(repos) AS fanout,
           list_distinct(list_transform(
               list_filter(imports, lambda i: nullif(i.root_module, '') IS NOT NULL),
               lambda i: struct_pack(root_module := i.root_module, is_relative := i.is_relative)
           )) AS roots
    FROM python_files
"""
_ROOT_REPOS = """
    SELECT repo_id, root.root_module AS root_module, root.is_relative AS is_relative,
           min(fanout) AS min_fanout
    FROM (
        SELECT unnest(group_repo_ids(repos)) AS repo_id, root, fanout
        FROM (
            SELECT repos, unnest(roots) AS root, fanout
            FROM audit_files WHERE parse_status IN ('success', 'partial')
        )
    ) GROUP BY repo_id, root.root_module, root.is_relative
"""
_PACKAGE_REPOS = """
    SELECT r.repo_id, package, min(min_fanout) AS min_fanout
    FROM repo_resolution AS r JOIN root_repos USING (repo_id, root_module, is_relative)
    WHERE resolution = 'third_party'
    GROUP BY r.repo_id, package
"""


def sensitivity_query(limits: list[int]) -> str:
    scenarios = ", ".join(
        ["('baseline', NULL::BIGINT)"]
        + [f"('max_{limit:d}', {limit:d}::BIGINT)" for limit in sorted(set(limits))]
    )
    return f"""
        WITH scenarios(scenario, max_fanout) AS (VALUES {scenarios}),
        package_fanout AS (
            SELECT package, min_fanout, sum(repositories) AS repositories
            FROM audit_package_fanout GROUP BY package, min_fanout
        ), counts AS (
            SELECT scenario, max_fanout, package, sum(repositories)::BIGINT AS original_count,
                   coalesce(sum(repositories) FILTER (
                       WHERE max_fanout IS NULL OR min_fanout <= max_fanout
                   ), 0)::BIGINT AS repository_count
            FROM package_fanout CROSS JOIN scenarios
            GROUP BY scenario, max_fanout, package
        ), ranked AS (
            SELECT *, CASE WHEN repository_count > 0 THEN
                   rank() OVER (PARTITION BY scenario ORDER BY repository_count DESC) END AS position
            FROM counts
        ), repo_fanout AS (
            SELECT usable_min_fanout, sum(repositories) AS repositories
            FROM audit_repo_fanout GROUP BY usable_min_fanout
        ), denominators AS (
            SELECT scenario, coalesce(sum(repositories), 0)::BIGINT AS eligible_baseline,
                   coalesce(sum(repositories) FILTER (
                       WHERE max_fanout IS NULL OR usable_min_fanout <= max_fanout
                   ), 0)::BIGINT AS eligible_filtered
            FROM scenarios LEFT JOIN repo_fanout ON true GROUP BY scenario
        )
        SELECT r.scenario, max_fanout, package, repository_count, original_count, position,
               eligible_baseline, eligible_filtered,
               100.0 * repository_count / nullif(eligible_baseline, 0) AS share_pct
        FROM ranked AS r JOIN denominators USING (scenario)
        ORDER BY scenario, position NULLS LAST, package
    """


_QUANTILES = """
    SELECT *, q[1] AS p50, q[2] AS p90, q[3] AS p99, q[4] AS p999
    FROM (
        SELECT 'repos_per_file' AS metric, count(*) AS observations,
               quantile_disc(fanout, [0.5, 0.9, 0.99, 0.999]) AS q, max(fanout) AS maximum
        FROM audit_files
        UNION ALL
        SELECT 'files_per_repo', observations,
               list_value(p50, p90, p99, p999), maximum
        FROM (
            SELECT coalesce(max(n), 0)::BIGINT AS observations, max(file_count) AS maximum,
                   min(file_count) FILTER (WHERE cumulative * 1000 >= n * 500) AS p50,
                   min(file_count) FILTER (WHERE cumulative * 1000 >= n * 900) AS p90,
                   min(file_count) FILTER (WHERE cumulative * 1000 >= n * 990) AS p99,
                   min(file_count) FILTER (WHERE cumulative * 1000 >= n * 999) AS p999
            FROM (
                SELECT file_count, sum(repositories) OVER () AS n,
                       sum(repositories) OVER (ORDER BY file_count) AS cumulative
                FROM audit_file_count
            )
        )
    )
"""
_DISTRIBUTIONS = f"""
    WITH bins AS (
        SELECT value AS lower, lead(value) OVER (ORDER BY value) - 1 AS upper
        FROM unnest({list(_EDGES)}) AS t(value)
    ), counts AS (
        SELECT 'repos_per_file' AS metric, fanout AS n, count(*) AS observations
        FROM audit_files GROUP BY fanout
        UNION ALL
        SELECT 'files_per_repo', file_count, repositories FROM audit_file_count
    )
    SELECT metric, lower, upper, sum(observations)::BIGINT AS observations
    FROM counts JOIN bins ON n >= lower AND (upper IS NULL OR n <= upper)
    GROUP BY metric, lower, upper ORDER BY metric, lower
"""
_TOP_FILES = f"""
    SELECT root_module, content_id, repos, size_bytes, parse_status,
           row_number() OVER (PARTITION BY root_module ORDER BY repos DESC, content_id) AS position
    FROM (
        SELECT DISTINCT content_id, root.root_module AS root_module, fanout AS repos, size_bytes, parse_status
        FROM (SELECT content_id, fanout, size_bytes, parse_status, unnest(roots) AS root FROM audit_files
              WHERE parse_status IN ('success', 'partial'))
        WHERE NOT root.is_relative AND root.root_module IN {_TARGETS!s}
    )
    QUALIFY position <= 20
    ORDER BY root_module, repos DESC, content_id
"""
_CLASSIFICATION = """
    WITH classified AS (
        SELECT CASE WHEN resolution <> 'third_party' THEN resolution
                    WHEN evidence IN ('alias_direct', 'declared_name') THEN 'third_party_direct'
                    WHEN evidence IN ('alias_resolved', 'resolved_name') THEN 'third_party_lock_only'
                    ELSE 'third_party_heuristic' END AS classification
        FROM repo_resolution
    )
    SELECT classification, count(*) AS observations FROM classified GROUP BY classification
"""
_ORACLE = """
    WITH fixtures AS MATERIALIZED (
        SELECT content_id, list_slice(repos, 1, 64) AS repos, list_slice(roots, 1, 8) AS roots
        FROM audit_files WHERE len(repos) >= 2 AND len(roots) >= 2
        ORDER BY fanout DESC, content_id LIMIT 64
    ), independently_crossed AS (
        SELECT content_id, repo_id, root FROM fixtures
        CROSS JOIN UNNEST(repos) AS r(repo_id) CROSS JOIN UNNEST(roots) AS i(root)
    ), nested_projections AS (
        SELECT content_id, unnest(repos) AS repo_id, root
        FROM (SELECT content_id, repos, unnest(roots) AS root FROM fixtures)
    ), difference AS (
        (SELECT * FROM independently_crossed EXCEPT ALL SELECT * FROM nested_projections)
        UNION ALL
        (SELECT * FROM nested_projections EXCEPT ALL SELECT * FROM independently_crossed)
    )
    SELECT (SELECT count(*) FROM fixtures) AS files_checked,
           (SELECT count(*) FROM independently_crossed) AS expanded_rows,
           (SELECT count(*) FROM difference) AS differing_rows
"""


def prepare_audit(
    connection: duckdb.DuckDBPyConnection, paths: dict[str, list[Path]]
) -> None:
    for kind, files in paths.items():
        parquet_source(connection, kind, files)
    connection.execute("SET preserve_insertion_order = false")
    connection.execute(f"CREATE TEMP TABLE audit_files AS {_FILES}")


_REPO_COVERAGE = """
    SELECT repo_id, count(DISTINCT content_id) AS file_count,
           min(fanout) FILTER (WHERE parse_status IN ('success', 'partial')) AS usable_min_fanout
    FROM (SELECT content_id, unnest(group_repo_ids(repos)) AS repo_id, fanout, parse_status FROM audit_files)
    GROUP BY repo_id
"""


def package_audit(
    connection: duckdb.DuckDBPyConnection,
    limits: list[int],
    groups: int = 1,
    *,
    reference: bool = False,
) -> None:
    _load_resolution_evidence(connection)
    targets = {
        "audit_package_fanout": "SELECT package, min_fanout, count(*) AS repositories FROM package_repos GROUP BY 1, 2",
        "audit_repo_fanout": "SELECT usable_min_fanout, count(*) AS repositories FROM repo_coverage WHERE usable_min_fanout IS NOT NULL GROUP BY 1",
        "audit_file_count": "SELECT file_count, count(*) AS repositories FROM repo_coverage GROUP BY 1",
        "audit_import_classification": _CLASSIFICATION,
    }
    if reference:
        targets["audit_root_counts"] = (
            "SELECT root_module, is_relative, count(DISTINCT repo_id) AS repositories FROM root_repos GROUP BY 1, 2"
        )
    for group in range(groups):
        select_repo_group(connection, group, groups)
        _package_group(connection)
        for target, query in targets.items():
            start = (
                f"CREATE TEMP TABLE {target} AS"
                if group == 0
                else f"INSERT INTO {target}"
            )
            connection.execute(f"{start} {query}")
        for table in (
            "package_repos",
            "repo_resolution",
            "repo_dependencies",
            "root_repos",
            "repo_coverage",
        ):
            connection.execute(f"DROP TABLE {table}")
        for view in ("repo_imports", "repo_manifests"):
            connection.execute(f"DROP VIEW {view}")
    connection.execute(f"CREATE TEMP TABLE sensitivity AS {sensitivity_query(limits)}")


def _package_group(connection: duckdb.DuckDBPyConnection) -> None:
    connection.execute(f"CREATE TEMP TABLE repo_coverage AS {_REPO_COVERAGE}")
    connection.execute(f"CREATE TEMP TABLE root_repos AS {_ROOT_REPOS}")
    connection.execute("CREATE TEMP VIEW repo_imports AS SELECT * FROM root_repos")
    connection.execute(
        "CREATE TEMP VIEW repo_manifests AS "
        + GROUP_INPUTS["repo_manifests"].format(sample_join="")
    )
    for table in ("repo_dependencies", "repo_resolution"):
        connection.execute(f"CREATE TEMP TABLE {table} AS {GROUP_TABLES[table]}")
    connection.execute(f"CREATE TEMP TABLE package_repos AS {_PACKAGE_REPOS}")


_REFERENCE_QUERIES = (
    (
        "top_modules",
        "SELECT root_module, is_relative, repository_count FROM read_parquet(?)",
        "SELECT root_module, is_relative, sum(repositories)::BIGINT FROM audit_root_counts GROUP BY 1, 2",
    ),
    (
        "top_third_party",
        "SELECT package, repository_count FROM read_parquet(?)",
        "SELECT package, repository_count FROM sensitivity WHERE scenario = 'baseline'",
    ),
)


def _compare_reference(connection: duckdb.DuckDBPyConnection, directory: Path) -> None:
    for metric, expected, observed in _REFERENCE_QUERIES:
        (difference,) = connection.execute(
            f"""
            WITH expected AS ({expected}), observed AS ({observed})
            SELECT (SELECT count(*) FROM (SELECT * FROM expected EXCEPT ALL SELECT * FROM observed))
                 + (SELECT count(*) FROM (SELECT * FROM observed EXCEPT ALL SELECT * FROM expected))
            """,
            [str(directory / f"{metric}.parquet")],
        ).fetchone()
        if difference:
            raise RuntimeError(
                f"{metric}: {difference} rows differ from the supplied reference; check its input scope"
            )
        print(f"{metric}: exact distinct-repository counts match", flush=True)


def audit(
    config: Config,
    state: State,
    *,
    reference: Path | None = None,
    inventory: Path | None = None,
) -> Path:
    paths = state.completed_outputs()
    if not paths["python"]:
        raise ValueError("Audit requires at least one completed Python shard")
    inputs = state.completed_provenance()
    scope = {
        kind: sorted(
            [
                row["artifact_key"],
                sha256(json.dumps(row, sort_keys=True).encode()).hexdigest(),
            ]
            for row in inputs
            if (row["source"]["language"] == "Python") == (kind == "python")
        )
        for kind in ("python", "manifests")
    }
    root = config.storage.analytics_dir
    snapshot = report_directory(root)
    metadata = json.loads((snapshot / "metadata.json").read_bytes())
    if (
        metadata.get("inputs") != inputs
        or metadata.get("sample_sha256") is not None
        or metadata.get("aggregation_version") != AGGREGATION_VERSION
        or metadata.get("settings", {}).get("sensitivity_limits")
        != config.analytics.sensitivity_limits
    ):
        raise ValueError(
            "Audit requires current, unsampled core reports for the same inputs "
            "and sensitivity limits; run aggregate --mode core."
        )
    reference_digests = {}
    if reference is not None:
        if reference.resolve() == root.resolve():
            reference = snapshot
        elif (reference / "CURRENT").exists():
            reference = report_directory(reference)
        # An explicitly supplied directory may be a historical study snapshot.
        for name, _, _ in _REFERENCE_QUERIES:
            with (reference / f"{name}.parquet").open("rb") as stream:
                reference_digests[name] = file_digest(stream, "sha256").hexdigest()
    available = read_plan(config, inventory)["available"] if inventory else {}
    completed: dict[str, int] = {}
    for row in state.status():
        language = row["language"]
        completed[language] = completed.get(language, 0) + (
            row["status"] == "COMPLETED"
        )
    coverage = [
        (language, completed.get(language, 0), available.get(language))
        for language in sorted(completed.keys() | available.keys())
    ]

    def build(output: Path, previous: Path | None) -> None:
        _write_audit(config, paths, output, coverage, reference, previous)

    return publish_diagnostics(
        root,
        snapshot,
        {"scope": scope, "coverage": coverage, "reference_sha256": reference_digests},
        build,
        lambda history: _compatible_predecessor(history, scope),
        retain_generations=config.analytics.retain_generations,
        max_report_bytes=config.analytics.max_report_bytes,
    )


def _write_audit(
    config: Config,
    paths: dict[str, list[Path]],
    output: Path,
    coverage: list[tuple[str, int, int | None]],
    reference: Path | None,
    previous: Path | None,
) -> None:
    with database(config) as connection:
        prepare_audit(connection, paths)
        (files, expanded, differences) = connection.execute(_ORACLE).fetchone()
        if differences:
            raise RuntimeError(
                f"Independent array expansion differs on {differences} rows"
            )
        print(
            f"CROSS JOIN UNNEST oracle: {files} files, {expanded} rows, no differences",
            flush=True,
        )
        package_audit(
            connection,
            config.analytics.sensitivity_limits,
            max(config.analytics.repo_groups, (len(paths["python"]) + 2) // 3),
            reference=reference is not None,
        )
        for metric, observations, _, maximum, p50, p90, p99, p999 in connection.execute(
            _QUANTILES
        ).fetchall():
            print(
                f"{metric}: n={observations} p50={p50} p90={p90} p99={p99} p99.9={p999} max={maximum}",
                flush=True,
            )
        if reference is not None:
            _compare_reference(connection, reference)
        connection.execute(
            "CREATE TEMP TABLE audit_coverage(language VARCHAR, completed_shards BIGINT, available_shards BIGINT)"
        )
        connection.executemany(
            "INSERT INTO audit_coverage VALUES (?, ?, ?)",
            coverage,
        )
        queries = {
            "dataset_coverage": "SELECT *, 100.0 * completed_shards / nullif(available_shards, 0) AS share_pct FROM audit_coverage ORDER BY language",
            "quantiles": "SELECT * EXCLUDE(q) FROM (" + _QUANTILES + ")",
            "distributions": _DISTRIBUTIONS,
            "top_files": _TOP_FILES,
            "sensitivity": "SELECT * FROM sensitivity ORDER BY scenario, position NULLS LAST, package",
            "classification": """
                SELECT classification, sum(observations)::BIGINT AS observations,
                       100.0 * sum(observations) / sum(sum(observations)) OVER () AS share_pct
                FROM audit_import_classification GROUP BY classification
                ORDER BY observations DESC, classification
            """,
            "expansion": _ORACLE,
        }
        write_outputs(
            connection,
            {output / f"{name}.parquet": sql for name, sql in queries.items()},
            "parquet",
        )
        _write_history(connection, output, previous, len(paths["python"]))


def _compatible_predecessor(
    history: list[tuple[Path, dict]], current: dict
) -> Path | None:
    manifests = {tuple(key) for key in current["manifests"]}
    python = {tuple(key) for key in current["python"]}
    best = None
    best_key = (-1, [])
    for path, metadata in history:
        scope = metadata["scope"]
        shard_set = {tuple(key) for key in scope["python"]}
        if (
            manifests == {tuple(key) for key in scope["manifests"]}
            and shard_set <= python
        ):
            key = (len(shard_set), sorted(shard_set))
            if key > best_key:
                best_key = key
                best = path
    return best


def _write_history(
    connection: duckdb.DuckDBPyConnection,
    output: Path,
    previous: Path | None,
    python_shards: int,
) -> None:
    # Carry forward the verified prefix even when its source generation is pruned.
    # For the same scope, replace its final stage with the current computation.
    prefix = ""
    if previous is not None:
        prefix = (
            "SELECT * FROM read_parquet("
            f"{sql_string(previous / 'trajectory.parquet')}, hive_partitioning=false) "
            f"WHERE python_shards < {python_shards} UNION ALL "
        )
    connection.execute(f"""
        CREATE TEMP VIEW audit_trajectory AS
        {prefix}
        SELECT {python_shards} AS python_shards, package, repository_count, position, share_pct
        FROM sensitivity WHERE scenario = 'baseline'
    """)
    write_outputs(
        connection,
        {
            output
            / "trajectory.parquet": "SELECT * FROM audit_trajectory ORDER BY python_shards, position, package",
            output / "spearman.parquet": """
            WITH stages AS (
                SELECT python_shards AS current_shards,
                       lag(python_shards) OVER (ORDER BY python_shards) AS previous_shards
                FROM (SELECT DISTINCT python_shards FROM audit_trajectory)
            ), paired AS (
                SELECT current_shards, previous_shards, a.repository_count AS x, b.repository_count AS y
                FROM stages JOIN audit_trajectory a ON a.python_shards = current_shards
                JOIN audit_trajectory b ON b.python_shards = previous_shards AND a.package = b.package
            ), ranked AS (
                SELECT *, rank() OVER (PARTITION BY current_shards ORDER BY x)
                         + (count(*) OVER (PARTITION BY current_shards, x) - 1) / 2.0 AS rx,
                         rank() OVER (PARTITION BY current_shards ORDER BY y)
                         + (count(*) OVER (PARTITION BY current_shards, y) - 1) / 2.0 AS ry
                FROM paired
            )
            SELECT previous_shards, current_shards, count(*) AS shared_packages,
                   CASE WHEN stddev_pop(rx) > 0 AND stddev_pop(ry) > 0 THEN corr(rx, ry) END AS spearman
            FROM ranked GROUP BY previous_shards, current_shards ORDER BY current_shards
        """,
        },
        "parquet",
    )
