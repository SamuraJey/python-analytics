from __future__ import annotations

import errno
import os
import random
import time
from contextlib import suppress
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from typing import TYPE_CHECKING
from urllib.parse import quote

import httpx
import pyarrow as pa
import pyarrow.parquet as pq
from huggingface_hub import get_bucket_paths_info
from huggingface_hub.constants import ENDPOINT
from huggingface_hub.errors import HfHubHTTPError, OfflineModeIsEnabled
from huggingface_hub.errors import HTTPError as HubHTTPError
from huggingface_hub.utils import build_hf_headers

from analyzer.dataset.discovery import _has_source_version, _stat_version

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable
    from pathlib import Path
    from typing import BinaryIO

    from analyzer.config import Config
    from analyzer.models import Shard

_CHUNK_BYTES = 1024 * 1024
_REQUIRED_COLUMNS = frozenset({"content_id", "content", "repo_ids", "size_bytes"})
_RETRY_STATUSES = frozenset({408, 429, 500, 502, 503, 504})
_RETRY_ERRNOS = frozenset({errno.EAGAIN, errno.EBUSY, errno.EINTR, errno.ETIMEDOUT})
_RETRY_TRANSPORT = (
    httpx.TimeoutException,
    httpx.NetworkError,
    httpx.RemoteProtocolError,
)


class DownloadError(RuntimeError):
    """A download or verification failure safe to show without source details."""


class _RetryableDownloadError(DownloadError):
    def __init__(self, message: str, retry_after: float = 0) -> None:
        super().__init__(message)
        self.retry_after = retry_after


def _retry_after(value: str | None, now: datetime) -> float:
    if not value:
        return 0
    value = value.strip()
    if value.isascii() and value.isdecimal():
        try:
            return float(int(value))
        except ValueError, OverflowError:
            return 0
    try:
        when = parsedate_to_datetime(value)
        if when.tzinfo is None:
            when = when.replace(tzinfo=UTC)
        return max(0, (when - now).total_seconds())
    except ValueError, TypeError, OverflowError:
        return 0


def _copy_chunks(chunks: Iterable[bytes], output: BinaryIO, expected_size: int) -> None:
    remaining = expected_size
    for chunk in chunks:
        if len(chunk) > remaining:
            raise DownloadError("Shard exceeds its registered size")
        output.write(chunk)
        remaining -= len(chunk)
    if remaining:
        raise DownloadError("Shard ended before its registered size")


def _copy_local(source: Path, shard: Shard, output: BinaryIO) -> None:
    with source.open("rb") as stream:
        before = _stat_version(os.fstat(stream.fileno()))
        if shard.source_version is not None and before != shard.source_version:
            raise DownloadError("Local shard changed after discovery")
        _copy_chunks(
            iter(lambda: stream.read(_CHUNK_BYTES), b""), output, shard.size_bytes
        )
        if before != _stat_version(
            os.fstat(stream.fileno())
        ) or before != _stat_version(source.stat()):
            raise DownloadError("Local shard changed during download")


def _check_remote_version(response: httpx.Response, shard: Shard) -> bool:
    found = False
    for hop in (*response.history, response):
        value = hop.headers.get("x-xet-hash")
        if value is not None:
            found = True
            if value.strip('"') != shard.source_version:
                raise DownloadError("Bucket shard changed after discovery")
    return found


def _check_remote_metadata(bucket: str, shard: Shard) -> None:
    try:
        info = next(iter(get_bucket_paths_info(bucket, [shard.remote_path])), None)
    except ValueError, KeyError, TypeError:
        raise DownloadError("Bucket returned invalid shard metadata") from None
    if (
        info is None
        or info.path != shard.remote_path
        or info.size != shard.size_bytes
        or info.xet_hash != shard.source_version
    ):
        raise DownloadError("Bucket shard changed after discovery")


def _copy_remote(bucket: str, shard: Shard, output: BinaryIO) -> None:
    url = f"{ENDPOINT}/buckets/{quote(bucket)}/resolve/{quote(shard.remote_path)}"
    headers = build_hf_headers()
    headers["accept-encoding"] = "identity"
    with (
        httpx.Client(follow_redirects=True, timeout=60) as client,
        client.stream("GET", url, headers=headers) as response,
    ):
        response.raise_for_status()
        if response.status_code != httpx.codes.OK:
            raise DownloadError("Bucket did not return a complete shard response")
        has_version_header = _check_remote_version(response, shard)
        if not has_version_header:
            # CDN ETags are not necessarily Xet identifiers.
            _check_remote_metadata(bucket, shard)
        _copy_chunks(
            response.iter_raw(chunk_size=_CHUNK_BYTES), output, shard.size_bytes
        )
    if not has_version_header:
        _check_remote_metadata(bucket, shard)


def validate_cached_shard(path: Path, shard: Shard) -> None:
    """Check exact size, readable Parquet metadata and the columns used by the reader."""
    if path.stat().st_size != shard.size_bytes:
        raise DownloadError("Cached shard does not match its registered size")
    try:
        with pq.ParquetFile(path) as parquet:
            if not _REQUIRED_COLUMNS.issubset(parquet.schema_arrow.names):
                raise DownloadError("Cached shard is missing required Parquet columns")
    except OSError as error:
        if error.errno is not None:
            raise OSError(error.errno, error.strerror) from None
        raise DownloadError("Cached shard has unreadable Parquet metadata") from None
    except pa.ArrowException, ValueError:
        raise DownloadError("Cached shard has unreadable Parquet metadata") from None


def _attempt(config: Config, shard: Shard, target: Path) -> None:
    part = target.with_suffix(".parquet.part")
    try:
        with part.open("wb") as output:
            root = config.dataset.local_dir
            if root is None:
                _copy_remote(config.dataset.bucket, shard, output)
            else:
                _copy_local(root / shard.remote_path, shard, output)
            output.flush()
            validate_cached_shard(part, shard)
            os.fsync(output.fileno())
        part.replace(target)
    except BaseException:
        # Preserve the original exception (especially ENOSPC) if cleanup also fails.
        with suppress(OSError):
            part.unlink(missing_ok=True)
        raise


def _download_once(config: Config, shard: Shard, target: Path) -> None:
    try:
        _attempt(config, shard, target)
    except (httpx.HTTPStatusError, HfHubHTTPError) as error:
        status = error.response.status_code
        message = f"Bucket download failed (HTTP {status})"
        if status in _RETRY_STATUSES:
            delay = _retry_after(
                error.response.headers.get("retry-after"), datetime.now(UTC)
            )
            raise _RetryableDownloadError(message, delay) from None
        raise DownloadError(message) from None
    except _RETRY_TRANSPORT:
        raise _RetryableDownloadError(
            "Bucket download failed due to a network error"
        ) from None
    except (
        httpx.RequestError,
        httpx.InvalidURL,
        HubHTTPError,
        OfflineModeIsEnabled,
        ValueError,
    ):
        raise DownloadError("Bucket download request failed") from None
    except OSError as error:
        if error.errno in _RETRY_ERRNOS:
            raise _RetryableDownloadError(
                "Shard download failed due to a temporary I/O error"
            ) from None
        # Keep errno for the scheduler's disk-full decision without returning local paths.
        if error.errno is not None:
            raise OSError(error.errno, os.strerror(error.errno)) from None
        raise DownloadError("Shard download failed due to an I/O error") from None


def download(
    config: Config, shard: Shard, target: Path, on_retry: Callable[[], None]
) -> None:
    """Fill an exclusive scheduler reservation; publish only a verified shard."""
    if config.dataset.local_dir is None and not _has_source_version(
        shard.source_version
    ):
        raise DownloadError(f"Bucket shard {shard.remote_path} has no source version")
    retries = config.download.max_retries
    for attempt in range(retries + 1):
        try:
            _download_once(config, shard, target)
        except _RetryableDownloadError as error:
            if attempt == retries:
                raise DownloadError(str(error)) from None
            on_retry()
            ceiling = 2 ** min(attempt, 6)
            time.sleep(max(error.retry_after, random.uniform(ceiling / 2, ceiling)))
        else:
            return
