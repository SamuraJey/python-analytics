from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING

import duckdb

if TYPE_CHECKING:
    from analyzer.config import Config


@contextmanager
def database(config: Config) -> Iterator[duckdb.DuckDBPyConnection]:
    settings = config.analytics
    settings.temp_directory.mkdir(parents=True, exist_ok=True)
    with (
        TemporaryDirectory(prefix="analytics-", dir=settings.temp_directory) as spill,
        duckdb.connect(
            config={
                "threads": str(settings.threads),
                "memory_limit": settings.memory_limit,
                "temp_directory": spill,
                "max_temp_directory_size": settings.max_temp_directory_size,
            }
        ) as connection,
    ):
        yield connection


def sql_string(value: str | Path) -> str:
    return "'" + str(value).replace("'", "''") + "'"


_EMPTY_PYTHON = """
    SELECT NULL::VARCHAR AS content_id, NULL::BIGINT[] AS repo_ids,
           NULL::VARCHAR AS parse_status,
           NULL::STRUCT(root_module VARCHAR, module_path VARCHAR,
                        imported_symbol VARCHAR, is_relative BOOLEAN)[] AS imports
    WHERE FALSE
"""
_EMPTY_MANIFESTS = """
    SELECT NULL::VARCHAR AS content_id, NULL::BIGINT[] AS repo_ids,
           NULL::VARCHAR AS manifest_type, NULL::VARCHAR AS parse_status,
           NULL::VARCHAR AS manifest_identity,
           NULL::STRUCT(package VARCHAR, dependency_type VARCHAR,
                        is_direct BOOLEAN)[] AS dependencies
    WHERE FALSE
"""


def parquet_source(
    connection: duckdb.DuckDBPyConnection, kind: str, paths: Sequence[Path]
) -> None:
    if paths:
        paths_sql = ", ".join(sql_string(path) for path in paths)
        query = f"SELECT * FROM read_parquet([{paths_sql}], hive_partitioning = false)"
    else:
        query = {"python": _EMPTY_PYTHON, "manifests": _EMPTY_MANIFESTS}[kind]
    connection.execute(f"CREATE TEMP VIEW {kind}_files AS {query}")


def select_repo_group(
    connection: duckdb.DuckDBPyConnection, group: int, groups: int
) -> None:
    # Filter each nested list before expanding imports/dependencies. Group membership
    # does not depend on DuckDB's implementation-defined generic hash().
    expression = (
        "ids"
        if groups == 1
        else (
            f"list_filter(ids, lambda id: md5_number_lower(id::VARCHAR) % {groups} = {group})"
        )
    )
    connection.execute(
        f"CREATE OR REPLACE TEMP MACRO group_repo_ids(ids) AS {expression}"
    )
