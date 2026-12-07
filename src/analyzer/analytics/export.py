from pathlib import Path
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING

from analyzer.analytics._database import database, sql_string
from analyzer.analytics.generation import report_directory
from analyzer.analytics.queries import REPORT_NAMES

if TYPE_CHECKING:
    import duckdb

    from analyzer.config import Config


_COPY_OPTIONS = {
    "csv": "FORMAT CSV, HEADER TRUE",
    "json": "FORMAT JSON, ARRAY TRUE",
    "parquet": "FORMAT PARQUET, COMPRESSION ZSTD",
}


def write_outputs(
    connection: duckdb.DuckDBPyConnection,
    queries: dict[Path, str],
    format: str,
) -> list[Path]:
    if not queries:
        return []
    directory = next(iter(queries)).parent
    directory.mkdir(parents=True, exist_ok=True)
    # Stage the entire set first; an SQL or disk error leaves earlier reports intact.
    with TemporaryDirectory(prefix=".reports-", dir=directory) as staging:
        for output, query in queries.items():
            staged = Path(staging) / output.name
            connection.execute(
                f"COPY ({query}) TO {sql_string(staged)} ({_COPY_OPTIONS[format]})"
            )
        for output in queries:
            (Path(staging) / output.name).replace(output)
    return list(queries)


def export(
    config: Config,
    *,
    format: str,
    output_dir: Path | None = None,
    report: str | None = None,
) -> list[Path]:
    """Export one or all reports from the last successful aggregation."""
    if format not in _COPY_OPTIONS:
        raise ValueError(f"Unsupported report format: {format}")
    if report is not None and report not in REPORT_NAMES:
        raise ValueError(f"Unknown report: {report}")
    analytics_dir = config.storage.analytics_dir
    try:
        snapshot = report_directory(analytics_dir)
    except FileNotFoundError as exc:
        raise FileNotFoundError("Reports are unavailable; run aggregate first") from exc
    if output_dir is None:
        directory = snapshot if format == "parquet" else analytics_dir
    else:
        directory = output_dir
    generation_root = (analytics_dir / "generations").resolve()
    names = REPORT_NAMES if report is None else (report,)
    outputs = [directory / f"{name}.{format}" for name in names]
    queries = {}
    for name, output in zip(names, outputs, strict=True):
        source = snapshot / f"{name}.parquet"
        if not source.is_file():
            raise FileNotFoundError(
                f"Report {name} is unavailable; run aggregate first"
            )
        target = output.resolve()
        if target != source.resolve():
            if target.is_relative_to(generation_root):
                raise ValueError(
                    f"Cannot export into immutable report generations: {output}"
                )
            queries[output] = (
                f"SELECT * FROM read_parquet({sql_string(source)}, hive_partitioning=false)"
            )
    if queries:
        with database(config) as connection:
            write_outputs(connection, queries, format)
    return outputs
