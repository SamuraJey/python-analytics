from __future__ import annotations

import os
from contextlib import ExitStack
from dataclasses import dataclass
from pathlib import Path
from tempfile import NamedTemporaryFile
from time import monotonic
from typing import TYPE_CHECKING, Self

import pyarrow as pa
import pyarrow.parquet as pq

from analyzer.storage.provenance import PROVENANCE_KEY, StaleOutputsError
from analyzer.storage.state import ensure_directory, sync_directory

if TYPE_CHECKING:
    from analyzer.config import Config
    from analyzer.dataset.reader import SourceBatch
    from analyzer.pipeline.worker import ParseResult


IMPORT = pa.struct(
    [
        ("root_module", pa.string()),
        ("module_path", pa.string()),
        ("imported_symbol", pa.string()),
        ("import_kind", pa.string()),
        ("is_relative", pa.bool_()),
        ("is_dynamic", pa.bool_()),
        ("is_type_checking", pa.bool_()),
    ]
)
DEPENDENCY = pa.struct(
    [
        ("package", pa.string()),
        ("version", pa.string()),
        ("dependency_type", pa.string()),
        ("is_direct", pa.bool_()),
        ("source_type", pa.string()),
    ]
)
BASE_FIELDS = [("content_id", pa.string()), ("repo_ids", pa.list_(pa.int64()))]
PYTHON_SCHEMA = pa.schema(
    [
        *BASE_FIELDS,
        ("size_bytes", pa.int64()),
        ("parse_status", pa.string()),
        ("parser", pa.string()),
        ("imports", pa.list_(IMPORT)),
    ]
)
MANIFEST_SCHEMA = pa.schema(
    [
        *BASE_FIELDS,
        ("manifest_type", pa.string()),
        ("manifest_identity", pa.string()),
        ("parse_status", pa.string()),
        ("dependencies", pa.list_(DEPENDENCY)),
    ]
)


@dataclass(frozen=True, slots=True)
class Artifact:
    final: Path
    kind: str
    key: str

    @property
    def temp(self) -> Path:
        return self.final.with_suffix(".parquet.tmp")

    @property
    def schema(self) -> pa.Schema:
        return PYTHON_SCHEMA if self.kind == "python" else MANIFEST_SCHEMA

    @property
    def marker(self) -> dict[bytes, bytes]:
        return {b"analyzer.artifact": f"1:{self.key}:{self.kind}".encode()}

    def validate(self, path: Path, rows: int, provenance: str) -> int:
        with pq.ParquetFile(path) as parquet:
            metadata = parquet.metadata
            markers = metadata.metadata or {}
            if (
                markers.get(PROVENANCE_KEY) != provenance.encode()
                or markers.get(b"analyzer.artifact")
                != self.marker[b"analyzer.artifact"]
                or not parquet.schema_arrow.equals(self.schema, check_metadata=False)
            ):
                raise StaleOutputsError(
                    self.key,
                    f"{self.kind} footer provenance, identity, or schema differs",
                )
            if metadata.num_rows != rows:
                raise ValueError("Unexpected result Parquet row count")
        return path.stat().st_size


def artifact_paths(config: Config, key: str, language: str) -> tuple[Path | None, Path]:
    root = config.storage.output_dir.resolve()
    filename = f"shard-{key}.parquet"
    python = root / "python" / filename if language == "Python" else None
    return python, root / "manifests" / language.lower() / filename


def publish(artifacts: list[Artifact]) -> None:
    for artifact in artifacts:
        artifact.temp.replace(artifact.final)
    for directory in {artifact.final.parent for artifact in artifacts}:
        sync_directory(directory)


class _RowGroups:
    """Keep complete batches when they fit; materialize only split prefixes."""

    def __init__(
        self, writer: pq.ParquetWriter, schema: pa.Schema, rows: int, size: int
    ) -> None:
        if not 0 < rows <= 64 * 1024**2 or size <= 0:
            raise ValueError("Invalid Parquet row group limits")
        self.writer, self.schema = writer, schema
        self.row_limit, self.byte_limit = rows, size
        self.pending: list[pa.RecordBatch] = []
        self.rows = self.size = 0

    def flush(self) -> None:
        if self.pending:
            table = pa.Table.from_batches(self.pending, schema=self.schema)
            self.writer.write_table(table, row_group_size=self.rows)
            self.pending.clear()
            self.rows = self.size = 0

    def append(self, batch: pa.RecordBatch) -> None:
        offset = 0
        while offset < batch.num_rows:
            count = min(batch.num_rows - offset, self.row_limit - self.rows)
            available = self.byte_limit - self.size
            if offset == 0 and count == batch.num_rows and count == 1:
                size = batch.get_total_buffer_size()
                if size > available:
                    self.flush()
                piece = batch
            elif (
                offset == 0
                and count == batch.num_rows
                and (size := batch.get_total_buffer_size()) <= available
            ):
                piece = batch
            else:
                # Logical slice size is cheap to probe, but retaining the slice
                # would pin the entire original batch. Check actual bytes after take.
                low, high = 1, count
                while low < high:
                    mid = (low + high + 1) // 2
                    if batch.slice(offset, mid).nbytes <= available:
                        low = mid
                    else:
                        high = mid - 1
                count = low
                while True:
                    piece = batch.take(
                        pa.array(range(offset, offset + count), type=pa.int32())
                    )
                    size = piece.get_total_buffer_size()
                    if size <= available or count == 1:
                        break
                    count = max(1, count * available // size)
                if size > available and self.pending:
                    self.flush()
                    continue
            self.pending.append(piece)
            self.rows += count
            self.size += size
            offset += count
            # A single indivisible row may exceed the byte target; isolate it.
            if self.rows == self.row_limit or self.size >= self.byte_limit:
                self.flush()


class ResultWriter:
    def __init__(
        self,
        key: str,
        python: Path | None,
        manifests: Path,
        config: Config,
    ) -> None:
        self.python = Artifact(python, "python", key) if python else None
        self.manifests = Artifact(manifests, "manifests", key)
        self.artifacts = [a for a in (self.python, self.manifests) if a is not None]
        self.storage = config.storage
        self.provenance = ""
        self.rows = self.failed_rows = self.partial_rows = self.manifest_rows = 0

    def __enter__(self) -> Self:
        with ExitStack() as resources:
            self._writers = {}
            self._groups = {}
            for artifact in self.artifacts:
                ensure_directory(artifact.final.parent)
                stream = resources.enter_context(artifact.temp.open("xb"))
                writer = resources.enter_context(
                    pq.ParquetWriter(
                        stream, artifact.schema, compression=self.storage.compression
                    )
                )
                writer.add_key_value_metadata(artifact.marker)
                self._writers[artifact.kind] = writer
                self._groups[artifact.kind] = _RowGroups(
                    writer,
                    artifact.schema,
                    self.storage.row_group_rows,
                    self.storage.row_group_bytes,
                )
            self._resources = resources.pop_all()
        return self

    def __exit__(self, *exc: object) -> None:
        self._resources.__exit__(*exc)

    def finish(self, provenance: str, source_rows: int) -> None:
        if self.rows != source_rows:
            raise ValueError("Processed row count differs from source Parquet footer")
        for kind, group in self._groups.items():
            group.flush()
            self._writers[kind].add_key_value_metadata(
                {PROVENANCE_KEY: provenance.encode()}
            )
        self.provenance = provenance

    def write(self, batch: SourceBatch, parsed: list[ParseResult | None]) -> None:
        ids = batch.metadata.column("content_id").cast(pa.string())
        repos = batch.metadata.column("repo_ids").cast(BASE_FIELDS[1][1])
        statuses, parsers, imports = [], [], []
        manifest_indices, manifest_types, manifest_identities = [], [], []
        manifest_statuses, dependencies = [], []
        for index, result in enumerate(parsed):
            if result is None:
                status, parser, module_imports, entries = (
                    batch.rejected[index],
                    None,
                    [],
                    [],
                )
            else:
                status, parser, module_imports, entries = result
            if self.python:
                statuses.append(status)
                parsers.append(parser)
                imports.append(module_imports)
            self.failed_rows += status not in {"success", "partial"}
            self.partial_rows += status == "partial"
            if entries:
                for entry in entries:
                    manifest_indices.append(index)
                    manifest_types.append(entry["manifest_type"])
                    manifest_identities.append(entry["manifest_identity"])
                    manifest_statuses.append(entry["parse_status"])
                    dependencies.append(entry["dependencies"])
            elif not self.python:
                manifest_indices.append(index)
                manifest_types.append(None)
                manifest_identities.append(None)
                manifest_statuses.append(status)
                dependencies.append([])

        if self.python:
            python = pa.RecordBatch.from_arrays(
                [
                    ids,
                    repos,
                    batch.metadata.column("size_bytes").cast(pa.int64()),
                    pa.array(statuses, pa.string()),
                    pa.array(parsers, pa.string()),
                    pa.array(imports, self.python.schema.field("imports").type),
                ],
                schema=PYTHON_SCHEMA,
            )
            self._groups["python"].append(python)
        if manifest_indices:
            if (self.python or len(manifest_indices) != len(parsed)) and not (
                batch.metadata.num_rows == 1 and len(manifest_indices) == 1
            ):
                indices = pa.array(manifest_indices, pa.int32())
                ids, repos = ids.take(indices), repos.take(indices)
            manifests = pa.RecordBatch.from_arrays(
                [
                    ids,
                    repos,
                    pa.array(manifest_types, pa.string()),
                    pa.array(manifest_identities, pa.string()),
                    pa.array(manifest_statuses, pa.string()),
                    pa.array(dependencies, MANIFEST_SCHEMA.field("dependencies").type),
                ],
                schema=MANIFEST_SCHEMA,
            )
            self._groups["manifests"].append(manifests)
        self.rows += len(parsed)
        self.manifest_rows += len(manifest_indices)

    def verify_and_sync(self) -> int:
        total = 0
        for artifact in self.artifacts:
            rows = self.rows if artifact.kind == "python" else self.manifest_rows
            total += artifact.validate(artifact.temp, rows, self.provenance)
            with artifact.temp.open("rb") as stream:
                os.fsync(stream.fileno())
        for directory in {artifact.temp.parent for artifact in self.artifacts}:
            sync_directory(directory)
        return total


def _file_metrics(path: Path, metadata: pq.FileMetaData) -> dict[str, int]:
    return {
        "size_bytes": path.stat().st_size,
        "footer_bytes": metadata.serialized_size,
        "rows": metadata.num_rows,
        "row_groups": metadata.num_row_groups,
    }


def _user_metadata(metadata: pq.FileMetaData) -> dict[bytes, bytes]:
    return {
        key: value
        for key, value in (metadata.metadata or {}).items()
        if key != b"ARROW:schema"
    }


def _needs_value_comparison(dtype: pa.DataType) -> bool:
    if pa.types.is_floating(dtype) or pa.types.is_dictionary(dtype):
        return True
    return any(
        _needs_value_comparison(dtype.field(i).type) for i in range(dtype.num_fields)
    )


def _arrays_equal(left: pa.Array, right: pa.Array) -> bool:
    dtype = left.type
    if pa.types.is_floating(dtype):
        # Compare the raw bits of non-null floats, including NaN payloads and
        # signed zero, without copying or converting floating-point values.
        binary = pa.binary(dtype.byte_width)
        return left.view(binary).equals(right.view(binary))
    if not _needs_value_comparison(dtype):
        return left.equals(right)
    if isinstance(left, pa.DictionaryArray) and isinstance(right, pa.DictionaryArray):
        return _arrays_equal(left.dictionary_decode(), right.dictionary_decode())
    if isinstance(left, pa.StructArray) and isinstance(right, pa.StructArray):
        return left.is_null().equals(right.is_null()) and all(
            _arrays_equal(a, b)
            for a, b in zip(left.flatten(), right.flatten(), strict=True)
        )
    if isinstance(
        left, (pa.ListArray, pa.LargeListArray, pa.FixedSizeListArray, pa.MapArray)
    ):
        for a, b in zip(left, right, strict=True):
            if a.is_valid != b.is_valid:
                return False
            if a.is_valid and (
                len(a.values) != len(b.values) or not _arrays_equal(a.values, b.values)
            ):
                return False
        return True
    return left.equals(right)


def _verify_compaction(
    original: pq.ParquetFile, compacted: pq.ParquetFile, rows: int
) -> None:
    if (
        not original.schema_arrow.equals(compacted.schema_arrow, check_metadata=True)
        or original.metadata.num_rows != compacted.metadata.num_rows
        or _user_metadata(original.metadata) != _user_metadata(compacted.metadata)
    ):
        raise ValueError("Compacted Parquet schema, row count, or metadata differs")

    left = original.iter_batches(batch_size=rows)
    right = compacted.iter_batches(batch_size=rows)
    a, b = next(left, None), next(right, None)
    verified = i = j = 0
    while a is not None and b is not None:
        count = min(a.num_rows - i, b.num_rows - j)
        for col_a, col_b in zip(a.columns, b.columns, strict=True):
            x, y = col_a.slice(i, count), col_b.slice(j, count)
            if not _arrays_equal(x, y):
                raise ValueError(
                    f"Compacted Parquet values differ in batch at row {verified}"
                )
        verified += count
        i += count
        j += count
        if i == a.num_rows:
            a, i = next(left, None), 0
        if j == b.num_rows:
            b, j = next(right, None), 0
    if a is not None or b is not None or verified != original.metadata.num_rows:
        raise ValueError("Compacted Parquet decoded row count differs")


def compact_file(
    source: Path,
    output: Path,
    *,
    row_group_rows: int,
    row_group_bytes: int,
    compression: str = "zstd",
) -> dict:
    """Rewrite a Parquet file without changing its values, schema, or provenance."""
    if source.resolve() == output.resolve() or (
        output.exists() and source.samefile(output)
    ):
        raise ValueError("Compaction output must be separate from its source")
    ensure_directory(output.parent)
    temp = None
    try:
        with pq.ParquetFile(source, pre_buffer=False) as original:
            before = _file_metrics(source, original.metadata)
            schema = original.schema_arrow
            batch_rows = min(row_group_rows, 8192)
            started = monotonic()
            read_seconds = 0.0
            with NamedTemporaryFile(
                dir=output.parent, suffix=".parquet.tmp", delete=False
            ) as stream:
                temp = Path(stream.name)
                with pq.ParquetWriter(
                    stream,
                    schema,
                    compression=compression,
                    use_compliant_nested_type=False,
                ) as writer:
                    writer.add_key_value_metadata(_user_metadata(original.metadata))
                    groups = _RowGroups(writer, schema, row_group_rows, row_group_bytes)
                    batches = original.iter_batches(batch_size=batch_rows)
                    while True:
                        read_started = monotonic()
                        batch = next(batches, None)
                        read_seconds += monotonic() - read_started
                        if batch is None:
                            break
                        groups.append(batch)
                    groups.flush()
                stream.flush()
                os.fsync(stream.fileno())
            write_seconds = monotonic() - started - read_seconds
            started = monotonic()
            with pq.ParquetFile(temp, pre_buffer=False) as compacted:
                _verify_compaction(original, compacted, batch_rows)
                after = _file_metrics(temp, compacted.metadata)
            verify_seconds = monotonic() - started
        os.replace(temp, output)
        sync_directory(output.parent)
        return {
            "before": before,
            "after": after,
            "read_seconds": read_seconds,
            "write_seconds": write_seconds,
            "verify_seconds": verify_seconds,
            "verified": True,
        }
    finally:
        if temp is not None:
            temp.unlink(missing_ok=True)
