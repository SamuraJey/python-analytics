from __future__ import annotations

import errno
import sqlite3
from collections import deque
from collections.abc import Callable
from concurrent.futures.process import BrokenProcessPool
from contextlib import closing
from dataclasses import dataclass
from functools import partial
from itertools import count
from shutil import disk_usage
from time import monotonic
from typing import TYPE_CHECKING

import pyarrow as pa

from analyzer.dataset.downloader import DownloadError, InvalidCachedSource
from analyzer.dataset.reader import OversizedInputRecord, source_batches
from analyzer.failures import FailureKind, ShardFailure
from analyzer.pipeline.metrics import RunStats
from analyzer.pipeline.scheduler import HEARTBEAT, Input, Prefetch
from analyzer.pipeline.worker import ParserDeadline, ParserPool
from analyzer.storage.parquet import ResultWriter, artifact_paths, publish
from analyzer.storage.provenance import encode_provenance
from analyzer.storage.recovery import reconcile, remove_owned

if TYPE_CHECKING:
    from collections.abc import Collection, Iterable, Mapping
    from concurrent.futures import Future
    from pathlib import Path

    from analyzer.config import Config
    from analyzer.dataset.reader import SourceBatch
    from analyzer.pipeline.worker import ParseResult
    from analyzer.storage.state import State


Progress = Callable[[dict[str, int | float | None]], None]
DiskCheck = Callable[[], None]
_INPUT_ERRORS = (DownloadError, ValueError, OSError, pa.ArrowException)


def _disk_full(exc: BaseException) -> bool:
    return (
        isinstance(exc, IngestionBudgetExceeded)
        or isinstance(exc, OSError)
        and exc.errno in {errno.ENOSPC, errno.EDQUOT}
        or isinstance(exc, sqlite3.Error)
        and getattr(exc, "sqlite_errorcode", None) == sqlite3.SQLITE_FULL
    )


class IngestionBudgetExceeded(OSError):
    pass


class _RunStopped(Exception):
    pass


def _check_disk(config: Config, existing_bytes: int, writer: ResultWriter) -> None:
    for path in (config.storage.output_dir, config.storage.cache_dir):
        if (
            disk_usage(path if path.exists() else path.parent).free
            < config.storage.min_free_bytes
        ):
            raise IngestionBudgetExceeded("minimum free disk reserve reached")
    pending = sum(a.temp.stat().st_size for a in writer.artifacts if a.temp.exists())
    if existing_bytes + pending > config.storage.max_output_bytes:
        raise IngestionBudgetExceeded("persistent output budget reached")


@dataclass(slots=True)
class _PendingBatch:
    sequence: int
    batch: SourceBatch
    future: Future[list[ParseResult | None]] | None = None


def _await_parse(pool: ParserPool, future: Future, report: Callable[[], None]) -> list:
    while True:
        pool.check_deadlines()
        try:
            return future.result(timeout=HEARTBEAT)
        except TimeoutError:
            report()


def _recover_batch(
    pool: ParserPool,
    language: str,
    pending: _PendingBatch,
    stats: RunStats,
    report: Callable[[], None],
) -> list:
    batch = pending.batch

    def parse(start: int, end: int, repeat: bool = False) -> list:
        while True:
            sources = batch.sources[start:end]
            if all(source is None for source in sources):
                return [None] * len(sources)
            try:
                return _await_parse(
                    pool,
                    pool.submit(language, sources, pending.sequence, start),
                    report,
                )
            except ParserDeadline as error:
                for _, index in error.expired:
                    batch.sources[index] = None
                    batch.rejected[index] = "timeout"
                pool.restart()
                stats.retry()
            except BrokenProcessPool:
                if not pool.has_started(pending.sequence):
                    raise
                pool.restart()
                stats.retry()
                if end - start == 1:
                    if repeat:
                        batch.rejected[start] = "worker_error"
                        return [None]
                    repeat = True
                else:
                    middle = (start + end) // 2
                    return parse(start, middle) + parse(middle, end)

    return parse(0, len(batch.sources))


def _parse_shard(
    config: Config,
    job: Input,
    pool: ParserPool,
    writer: ResultWriter,
    stats: RunStats,
    report: Callable[[], None],
    check_disk: DiskCheck,
    check_stop: Callable[[], None],
) -> tuple[int, int]:
    queue: deque[_PendingBatch] = deque()
    sequences = count(1)
    exhausted = False
    options = config.processing
    parsing_since = stats._parsing_since = monotonic()
    try:
        provenance, source_rows = "", -1

        def read_footer(schema: pa.Schema, rows: int) -> None:
            nonlocal provenance, source_rows
            provenance = encode_provenance(config, job.shard, schema, rows)
            source_rows = rows

        def write(batch: SourceBatch, parsed: list) -> None:
            nonlocal last_disk_check
            start = monotonic()
            writer.write(batch, parsed)
            if monotonic() - last_disk_check >= HEARTBEAT:
                check_disk()
                last_disk_check = monotonic()
            stats.write_seconds += monotonic() - start
            stats._live_rows = writer.rows
            stats._live_failed = writer.failed_rows
            stats._live_partial = writer.partial_rows
            stats._live_bytes += batch.source_bytes
            queue.popleft()
            stats.inflight_bytes -= batch.retained_bytes
            stats.inflight_batches = len(queue)
            report()

        def recover(error: BrokenProcessPool) -> None:
            if not pool.has_started():
                raise error
            expired = dict(error.expired) if isinstance(error, ParserDeadline) else {}
            pool.restart()
            stats.retry()
            while queue:
                check_stop()
                pending = queue[0]
                future = pending.future
                batch = pending.batch
                if (
                    future is not None
                    and future.done()
                    and not future.cancelled()
                    and future.exception() is None
                ):
                    parsed = future.result()
                else:
                    if (index := expired.get(pending.sequence)) is not None:
                        batch.sources[index] = None
                        batch.rejected[index] = "timeout"
                    parsed = _recover_batch(
                        pool, job.shard.language, pending, stats, report
                    )
                write(batch, parsed)

        def drain_one() -> None:
            check_stop()
            pending = queue[0]
            try:
                parsed = (
                    _await_parse(pool, pending.future, report)
                    if pending.future is not None
                    else [None] * pending.batch.metadata.num_rows
                )
            except BrokenProcessPool as error:
                recover(error)
            else:
                write(pending.batch, parsed)

        reserve_seconds = 0.0

        def reserve(retained: int, solo: bool) -> None:
            nonlocal reserve_seconds
            check_stop()
            if not queue or not (
                solo or stats.inflight_bytes + retained > options.max_inflight_bytes
            ):
                return
            start = monotonic()
            while queue and (
                solo or stats.inflight_bytes + retained > options.max_inflight_bytes
            ):
                drain_one()
            reserve_seconds += monotonic() - start

        last_disk_check = monotonic()
        check_disk()
        with (
            writer,
            closing(
                source_batches(
                    job.path,
                    config,
                    on_footer=read_footer,
                    on_retained=reserve,
                )
            ) as batches,
        ):
            while not exhausted or queue:
                check_stop()
                if (
                    exhausted
                    or len(queue) >= options.max_inflight_batches
                    or stats.inflight_bytes + options.max_batch_bytes
                    > options.max_inflight_bytes
                ):
                    drain_one()
                    continue
                try:
                    pool.check_deadlines()
                except BrokenProcessPool as error:
                    recover(error)
                start = monotonic()
                reserve_seconds = 0.0
                batch = next(batches, None)
                stats.read_seconds += monotonic() - start - reserve_seconds
                check_stop()
                if batch is None:
                    exhausted = True
                    continue
                while queue and (
                    batch.solo
                    or stats.inflight_bytes + batch.retained_bytes
                    > options.max_inflight_bytes
                ):
                    drain_one()
                pending = _PendingBatch(next(sequences), batch)
                queue.append(pending)
                stats.inflight_bytes += batch.retained_bytes
                stats.inflight_batches = len(queue)
                stats.peak_inflight_bytes = max(
                    stats.peak_inflight_bytes, stats.inflight_bytes
                )
                try:
                    if len(batch.rejected) < batch.metadata.num_rows:
                        pending.future = pool.submit(
                            job.shard.language, batch.sources, pending.sequence
                        )
                except BrokenProcessPool as error:
                    recover(error)
                else:
                    report()
                    if batch.solo:
                        drain_one()
                del batch, pending
            check_stop()
            start = monotonic()
            writer.finish(provenance, source_rows)
            check_disk()
            stats.write_seconds += monotonic() - start
        start = monotonic()
        check_stop()
        output_bytes = writer.verify_and_sync()
        check_disk()
        stats.write_seconds += monotonic() - start
        return output_bytes, stats._live_bytes
    finally:
        stats.parse_seconds += monotonic() - parsing_since
        stats._parsing_since = None
        stats.inflight_batches = 0
        stats.inflight_bytes = 0


def run(
    config: Config,
    state: State,
    *,
    languages: Iterable[str] | None = None,
    limit: int | None = None,
    retry_failed: bool = False,
    progress: Progress | None = None,
    input_paths: Mapping[str, Path] | None = None,
    stop: Callable[[], bool] | None = None,
    automatic: bool = False,
    only_keys: Collection[str] | None = None,
) -> RunStats:
    """Process active shards, or use borrowed sources without copying them for a benchmark."""
    stats = RunStats(workers=config.processing.workers)
    prefetch: Prefetch | None = None
    pool: ParserPool | None = None
    last_report = -float("inf")
    abort = True

    def report(*, force: bool = False) -> None:
        nonlocal last_report
        if not force and (progress is None or monotonic() - last_report < HEARTBEAT):
            return
        last_report = monotonic()
        stats.active_workers = pool.active_workers if pool else 0
        if prefetch:
            stats.cache_bytes = prefetch.buffer.actual_bytes
            stats.cache_reserved_bytes = prefetch.buffer.reserved_bytes
            stats.download_queue = prefetch.queued
        if progress is not None:
            progress(stats.snapshot())

    def check_stop() -> None:
        if stop is not None and stop():
            raise _RunStopped

    def pulse() -> None:
        check_stop()
        report()

    def mark_failed(
        key: str, failure: ShardFailure, manual_error: str | None = None
    ) -> None:
        if automatic:
            state.fail(key, failure, automatic=True)
        else:
            state.reset(key, "FAILED", error=manual_error or str(failure))
        stats.failed += 1

    try:
        check_stop()
        stale = reconcile(config, state)
        rows = state.status()
        check_stop()
        selected_languages = set(
            config.dataset.languages if languages is None else languages
        )
        if stale:
            for row in rows:
                error = stale.get(row["artifact_key"])
                if (
                    error is not None
                    and row["language"] in selected_languages
                    and (input_paths is None or row["shard_id"] in input_paths)
                ):
                    raise error
        eligible = {"FAILED"} if retry_failed else {"PENDING", "DOWNLOADED"}
        selected = [
            row
            for row in rows
            if row["language"] in selected_languages
            and row["status"] in eligible
            and (input_paths is None or row["shard_id"] in input_paths)
            and (only_keys is None or row["artifact_key"] in only_keys)
        ][:limit]
        stats.total = len(selected)
        if not selected:
            abort = False
            return stats
        check_stop()
        prefetch = Prefetch(
            config,
            state,
            stats,
            rows,
            selected,
            input_paths,
            automatic=automatic,
            stop=stop,
        )
        prefetch.fill()
        report(force=True)
        while prefetch.queued:
            check_stop()
            job = prefetch.take(pulse)
            if job is None:
                raise _RunStopped
            check_stop()
            try:
                prefetch.ready(job)
            except InvalidCachedSource as exc:
                prefetch.discard(job)
                if automatic:
                    mark_failed(job.key, ShardFailure(FailureKind.INTEGRITY, str(exc)))
                else:
                    state.reset(job.key, "PENDING", error=str(exc))
                    stats.blocked += 1
                    stats.blocked_reason = str(exc)
                prefetch.fill()
                report(force=True)
                continue
            except _INPUT_ERRORS as exc:
                if _disk_full(exc):
                    raise
                prefetch.discard(job)
                message = f"Download or validation failed ({type(exc).__name__})"
                failure = (
                    exc
                    if isinstance(exc, ShardFailure)
                    else ShardFailure(FailureKind.SHARD, message)
                )
                mark_failed(job.key, failure, message)
                if automatic:
                    if failure.kind == FailureKind.DISK:
                        raise IngestionBudgetExceeded(str(failure))
                    if failure.kind in {FailureKind.AUTH, FailureKind.SOURCE_CHANGED}:
                        return stats
                prefetch.fill()
                report(force=True)
                continue
            prefetch.fill()
            check_stop()
            config.storage.output_dir.mkdir(parents=True, exist_ok=True)
            python, manifests = artifact_paths(config, job.key, job.shard.language)
            existing_bytes = sum(
                f.stat().st_size
                for f in config.storage.output_dir.rglob("*")
                if f.is_file() and f.suffix != ".tmp"
            )

            for attempt in range(2):
                check_stop()
                writer = ResultWriter(job.key, python, manifests, config)
                check_disk = partial(_check_disk, config, existing_bytes, writer)
                state.processing(job.key, python, manifests)
                start = monotonic()
                if pool is None:
                    pool = ParserPool(
                        config.processing.workers,
                        config.processing.parse_timeout_seconds,
                    )
                failure = None
                try:
                    output_bytes, source_bytes = _parse_shard(
                        config, job, pool, writer, stats, pulse, check_disk, check_stop
                    )
                    check_stop()
                except _RunStopped:
                    remove_owned(*(artifact.temp for artifact in writer.artifacts))
                    raise
                except BrokenProcessPool:
                    remove_owned(*(artifact.temp for artifact in writer.artifacts))
                    pool.close(abort=True)
                    pool = None
                    if attempt == 0:
                        stats.retry()
                        continue
                    failure = ShardFailure(
                        FailureKind.WORKER_POOL, "Parser process failed after one retry"
                    )
                except _INPUT_ERRORS as exc:
                    remove_owned(*(artifact.temp for artifact in writer.artifacts))
                    if _disk_full(exc):
                        raise
                    # An interrupted iterator may still have submitted work.
                    pool.close(abort=True)
                    pool = None
                    if isinstance(exc, OversizedInputRecord):
                        failure = ShardFailure(
                            FailureKind.OVERSIZED_RECORD,
                            str(exc),
                            details={
                                "shard_id": job.shard.shard_id,
                                "content_id": exc.content_id,
                                "required_bytes": exc.required_bytes,
                                "limit_bytes": exc.limit_bytes,
                            },
                        )
                    else:
                        failure = ShardFailure(
                            FailureKind.SHARD,
                            f"Shard processing failed ({type(exc).__name__})",
                        )
                finally:
                    stats._live_rows = stats._live_failed = stats._live_partial = (
                        stats._live_bytes
                    ) = 0

                if failure is None:
                    state.committing(
                        job.key,
                        writer.rows,
                        writer.failed_rows,
                        writer.manifest_rows,
                        output_bytes,
                        monotonic() - start,
                        writer.provenance,
                    )
                    publish(writer.artifacts)
                    state.transition(job.key, "COMPLETED")
                    stats.completed += 1
                    stats.rows += writer.rows
                    stats.failed_rows += writer.failed_rows
                    stats.partial_rows += writer.partial_rows
                    stats.source_bytes += source_bytes
                    stats.output_bytes += output_bytes
                prefetch.discard(job)
                if failure is not None:
                    mark_failed(job.key, failure)
                break
            prefetch.fill()
            report(force=True)
        check_stop()
        stats.blocked += len(prefetch.remaining)
        abort = False
    except _RunStopped:
        stats.stopped = True
    except (OSError, sqlite3.Error) as exc:
        if not _disk_full(exc):
            raise
        stats.blocked = max(1, stats.total - stats.completed - stats.failed)
        if isinstance(exc, IngestionBudgetExceeded):
            stats.blocked_reason = str(exc)
        else:
            stats.blocked_reason = "disk full"
    finally:
        try:
            if pool is not None:
                pool.close(abort=abort)
                pool = None
        finally:
            if prefetch is not None:
                prefetch.close()
            stats._finished = monotonic()
            report(force=True)
    return stats
