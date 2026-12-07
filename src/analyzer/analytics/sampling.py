from pathlib import Path
from typing import TYPE_CHECKING

from analyzer.analytics._database import (
    database,
    parquet_source,
    select_repo_group,
    sql_string,
)
from analyzer.analytics.export import write_outputs

if TYPE_CHECKING:
    from analyzer.config import Config
    from analyzer.storage.state import State


def sample(config: Config, state: State, *, size: int, seed: int, output: Path) -> Path:
    """Sample distinct signed IDs from all observed Python files, including parse failures."""
    if size < 1:
        raise ValueError("Sample size must be positive")
    paths = state.completed_outputs()["python"]
    groups = config.analytics.repo_groups
    hash_prefix = sql_string(f"{seed}:")
    with database(config) as connection:
        parquet_source(connection, "python", paths)
        connection.execute(
            "CREATE TEMP TABLE sample_candidates(repo_id BIGINT, rank_key VARCHAR)"
        )
        for group in range(groups):
            select_repo_group(connection, group, groups)
            # Retain the best size candidates so far. Groups are disjoint, so a repo
            # deduplicated within a group cannot duplicate one already in the sample.
            connection.execute(f"""
                CREATE TEMP TABLE sample_next AS
                SELECT repo_id, md5({hash_prefix} || repo_id::VARCHAR) AS rank_key
                FROM (
                    SELECT DISTINCT repo_id
                    FROM (SELECT unnest(group_repo_ids(repo_ids)) AS repo_id FROM python_files)
                    WHERE repo_id IS NOT NULL
                )
                UNION ALL
                SELECT repo_id, rank_key FROM sample_candidates
                ORDER BY rank_key, repo_id
                LIMIT {size}
            """)
            connection.execute("DROP TABLE sample_candidates")
            connection.execute("ALTER TABLE sample_next RENAME TO sample_candidates")
        write_outputs(
            connection,
            {
                output: "SELECT repo_id FROM sample_candidates ORDER BY rank_key, repo_id"
            },
            "parquet",
        )
    return output
