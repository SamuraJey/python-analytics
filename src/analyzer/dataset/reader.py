from __future__ import annotations

from dataclasses import dataclass
from sys import getsizeof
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
    retained_bytes: int = 0


class OversizedInputRecord(ValueError):
    """A record's retained metadata cannot fit in a parsing batch."""


def source_batches(
    path: Path,
    config: Config,
    *,
    on_footer: Callable[[pa.Schema, int], None] | None = None,
) -> Iterator[SourceBatch]:
    """Decode at most one input record ahead; account for retained metadata and text."""
    options = config.processing
    with pq.ParquetFile(path, pre_buffer=False) as parquet:
        if on_footer is not None:
            on_footer(parquet.schema_arrow, parquet.metadata.num_rows)
        source_type = parquet.schema_arrow.field("content").type
        if not (
            pa.types.is_string(source_type) or pa.types.is_large_string(source_type)
        ):
            raise ValueError("Parquet source column is not UTF-8 text")
        incoming = parquet.iter_batches(
            batch_size=1,
            columns=["content_id", "size_bytes", "repo_ids", "content"],
            use_threads=False,
        )
        metadata: list[pa.RecordBatch] = []
        sources: list[str | None] = []
        rejected: dict[int, str] = {}
        retained = source_bytes = 0

        def flush() -> SourceBatch:
            if len(metadata) == 1:
                columns = metadata[0]
            else:
                columns = pa.RecordBatch.from_arrays(
                    [
                        pa.concat_arrays([row.column(i) for row in metadata])
                        for i in range(metadata[0].num_columns)
                    ],
                    schema=metadata[0].schema,
                )
            return SourceBatch(
                columns,
                sources,
                rejected,
                source_bytes,
                columns.get_total_buffer_size()
                + getsizeof(sources)
                + sum(getsizeof(s) for s in sources if s is not None)
                + getsizeof(rejected)
                + sum(getsizeof(i) for i in rejected),
            )

        for record in incoming:
            row = record.select(["content_id", "size_bytes", "repo_ids"])
            scalar = record.column("content")[0]
            size = scalar.as_buffer().size if scalar.is_valid else 0
            oversized = size > options.max_source_bytes
            source = scalar.as_py() if scalar.is_valid and not oversized else None
            source_cost = getsizeof(source) if source is not None else 0
            # Reserve for Python list/dict entries and Arrow per-row offsets as well.
            cost = row.get_total_buffer_size() + source_cost + 128
            if cost + 128 > options.max_batch_bytes:
                raise OversizedInputRecord(
                    f"Input row needs at least {cost + 128:,} bytes (including repo_ids); "
                    "increase processing.max_batch_bytes and max_inflight_bytes, then retry-failed"
                )
            if metadata and (
                len(metadata) >= options.batch_rows
                or retained + cost + 128 > options.max_batch_bytes
            ):
                yield flush()
                metadata, sources, rejected = [], [], {}
                retained = source_bytes = 0
            if source is None:
                rejected[len(sources)] = "too_large" if oversized else "error"
            metadata.append(row)
            sources.append(source)
            source_bytes += size
            retained += cost
        if metadata:
            yield flush()
