from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

import pyarrow as pa
import pyarrow.parquet as pq

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator
    from pathlib import Path

    from analyzer.config import Config


@dataclass(slots=True)
class SourceBatch:
    metadata: pa.RecordBatch
    sources: list[str | None]
    rejected: dict[int, str]
    source_bytes: int


def source_batches(
    path: Path,
    config: Config,
    *,
    on_footer: Callable[[pa.Schema, int], None] | None = None,
) -> Iterator[SourceBatch]:
    """Keep repo lists columnar and never copy over-limit strings into Python."""
    options = config.processing
    with pq.ParquetFile(path, pre_buffer=False) as parquet:
        if on_footer is not None:
            on_footer(parquet.schema_arrow, parquet.metadata.num_rows)
        source_type = parquet.schema_arrow.field("content").type
        if not (
            pa.types.is_string(source_type) or pa.types.is_large_string(source_type)
        ):
            raise ValueError("Parquet source column is not UTF-8 text")
        metadata_batches = parquet.iter_batches(
            batch_size=options.batch_rows,
            columns=["content_id", "size_bytes", "repo_ids"],
            use_threads=False,
        )
        # The row limit alone is not a byte limit: one compressed row group can
        # contain hundreds of very large strings. Decode only one source ahead.
        contents = parquet.iter_batches(
            batch_size=1, columns=["content"], use_threads=False
        )
        for metadata in metadata_batches:
            sources: list[str | None] = []
            rejected: dict[int, str] = {}
            start = accepted_bytes = source_bytes = 0
            for index in range(metadata.num_rows):
                content = next(contents, None)
                if content is None:
                    raise ValueError("Parquet source and metadata row counts differ")
                scalar = content.column(0)[0]
                size = scalar.as_buffer().size if scalar.is_valid else 0
                too_large = size > options.max_source_bytes
                if (
                    sources
                    and not too_large
                    and accepted_bytes + size > options.max_batch_bytes
                ):
                    yield SourceBatch(
                        metadata.slice(start, index - start),
                        sources,
                        rejected,
                        source_bytes,
                    )
                    sources, rejected = [], {}
                    start, accepted_bytes, source_bytes = index, 0, 0
                source_bytes += size
                if too_large or not scalar.is_valid:
                    rejected[len(sources)] = "too_large" if too_large else "error"
                    sources.append(None)
                else:
                    sources.append(scalar.as_py())
                    accepted_bytes += size
            if sources:
                yield SourceBatch(
                    metadata.slice(start), sources, rejected, source_bytes
                )
        if next(contents, None) is not None:
            raise ValueError("Parquet source and metadata row counts differ")
