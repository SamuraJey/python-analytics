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

_EMPTY_REJECTIONS_BYTES = getsizeof({})
_SINGLE_REJECTION_BYTES = getsizeof({0: ""}) + getsizeof(0)
_SINGLE_SOURCE_BYTES = getsizeof([None])


@dataclass(slots=True)
class SourceBatch:
    metadata: pa.RecordBatch
    sources: list[str | None]
    rejected: dict[int, str]
    source_bytes: int
    retained_bytes: int = 0
    solo: bool = False


class OversizedInputRecord(ValueError):
    """A record's retained metadata and source exceed its configured limit."""

    def __init__(self, content_id: str, required_bytes: int, limit_bytes: int) -> None:
        self.content_id = content_id
        self.required_bytes = required_bytes
        self.limit_bytes = limit_bytes
        super().__init__(
            f"Input row needs {required_bytes:,} bytes (including repo_ids); "
            f"record limit is {limit_bytes:,} bytes"
        )


def source_batches(
    path: Path,
    config: Config,
    *,
    on_footer: Callable[[pa.Schema, int], None] | None = None,
    on_retained: Callable[[int, bool], None] | None = None,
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
            nonlocal metadata, sources, rejected, retained, source_bytes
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
            batch = SourceBatch(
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
            metadata, sources, rejected = [], [], {}
            retained = source_bytes = 0
            return batch

        record_limit = options.max_record_bytes or options.max_batch_bytes
        for record in incoming:
            row = record.select(["content_id", "size_bytes", "repo_ids"])
            scalar = record.column("content")[0]
            size = scalar.as_buffer().size if scalar.is_valid else 0
            oversized = size > options.max_source_bytes
            source = scalar.as_py() if scalar.is_valid and not oversized else None
            del record, scalar
            source_cost = getsizeof(source) if source is not None else 0
            reason = (
                None if source is not None else ("too_large" if oversized else "error")
            )
            metadata_bytes = row.get_total_buffer_size()
            single_bytes = (
                metadata_bytes
                + source_cost
                + _SINGLE_SOURCE_BYTES
                + (_SINGLE_REJECTION_BYTES if reason else _EMPTY_REJECTIONS_BYTES)
            )
            if single_bytes > record_limit:
                raise OversizedInputRecord(
                    row.column("content_id")[0].as_py(), single_bytes, record_limit
                )
            solo = single_bytes > options.max_batch_bytes
            # Include the row being examined even if it becomes lookahead across
            # a yield. Only the metadata and decoded string survive that yield.
            cost = metadata_bytes + source_cost + 128
            if on_retained is not None:
                held = retained + 384 if metadata else 0
                pending = single_bytes if solo else max(cost, single_bytes)
                on_retained(held + pending, solo)
            if metadata and (
                solo
                or len(metadata) >= options.batch_rows
                or retained + cost + 384 > options.max_batch_bytes
            ):
                yield flush()
            if solo:
                batch = SourceBatch(
                    row,
                    [source],
                    {0: reason} if reason else {},
                    size,
                    single_bytes,
                    solo=True,
                )
                del row, source
                yield batch
                del batch
                continue
            if reason:
                rejected[len(sources)] = reason
            if metadata:
                sources.append(source)
            else:
                sources = [source]
            metadata.append(row)
            source_bytes += size
            retained += cost
            del row, source
        if metadata:
            yield flush()
