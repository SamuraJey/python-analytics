"""Read pinned report generations. No source files are read by Streamlit."""

import csv
from io import StringIO
from pathlib import Path
from typing import NamedTuple

import duckdb
import streamlit as st


def report_roots(data: Path, initial: Path | None) -> list[Path]:
    """Discover immediate studies, never accept a path typed into the browser."""
    roots = []
    if data.is_dir():
        for study in data.iterdir():
            analytics = study / "analytics"
            if (
                not study.is_symlink()
                and not analytics.is_symlink()
                and analytics.is_dir()
            ):
                roots.append(analytics)
    if initial is None:
        full = data / "production-from-szvm" / "analytics"
        if full in roots and (full / "CURRENT").is_file():
            initial = full
        elif (data / "analytics" / "CURRENT").is_file():
            initial = data / "analytics"
    if initial and initial not in roots:
        roots.append(initial)
    return sorted(
        roots,
        key=lambda p: (p != initial, not (p / "CURRENT").is_file(), p.parent.name),
    )


class FileRange(NamedTuple):
    lower: int | None = None
    upper: int | None = None

    def predicate(self, *, shared_files: bool = False) -> tuple[str, tuple[int, ...]]:
        if self.lower is None and self.upper is None:
            return "", ()
        column = "n" if shared_files else "python_file_count"
        conditions = []
        values = []
        for op, value in ((">=", self.lower), ("<=", self.upper)):
            if value is not None:
                conditions.append(f"{column} {op} ?")
                values.append(value)
        where = " AND ".join(conditions)
        if shared_files and where:
            where = f"len(list_filter(python_file_counts, lambda n: {where})) > 0"
        return where, tuple(values)


ALL_REPOSITORIES = FileRange()


@st.cache_data(show_spinner=False, max_entries=96)
def _query(source: tuple[Path, int, int], sql: str, arguments: tuple) -> list[dict]:
    with duckdb.connect(config={"threads": "2", "memory_limit": "1GB"}) as connection:
        result = connection.execute(sql, [str(source[0]), *arguments])
        columns = tuple(column[0] for column in result.description)
        return [dict(zip(columns, row, strict=True)) for row in result.fetchall()]


def rows(
    directory: Path,
    name: str,
    sql: str,
    *arguments: object,
    file_range: FileRange = ALL_REPOSITORIES,
) -> list[dict]:
    path = directory / f"{name}.parquet"
    stat = path.stat()
    where, bounds = file_range.predicate(
        shared_files=name in ("source_files", "python_imports", "toml_dependencies")
    )
    source = "read_parquet(?)" + (f" WHERE {where}" if where else "")
    if name == "source_comparison":
        # Rank packages only after merging all eligible repository sizes.
        report = f"""SELECT package, sum(imports)::BIGINT AS imports,
                     sum(declarations)::BIGINT AS declarations, sum(matches)::BIGINT AS matches
                     FROM {source} GROUP BY package"""
    else:
        report = f"SELECT * FROM {source}"
    return _query(
        (path, stat.st_mtime_ns, stat.st_size),
        f"WITH report AS ({report}) {sql}",
        (*bounds, *arguments),
    )


def download(records: list[dict], filename: str) -> None:
    stream = StringIO()
    writer = csv.DictWriter(stream, fieldnames=tuple(records[0]))
    writer.writeheader()
    writer.writerows(records)
    st.download_button(
        "CSV",
        stream.getvalue(),
        filename,
        mime="text/csv",
        icon=":material/download:",
        help="Скачать показанные строки в CSV",
        on_click="ignore",
    )
