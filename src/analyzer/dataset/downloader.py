from __future__ import annotations

import base64
import binascii
import errno
import os
import random
import stat
import time
from contextlib import suppress
from dataclasses import dataclass
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from hashlib import file_digest, sha256
from typing import TYPE_CHECKING
from urllib.parse import quote

import httpx
import pyarrow as pa
import pyarrow.parquet as pq
from huggingface_hub import BucketFile, get_bucket_paths_info
from huggingface_hub.constants import ENDPOINT
from huggingface_hub.errors import HfHubHTTPError, OfflineModeIsEnabled
from huggingface_hub.errors import HTTPError as HubHTTPError
from huggingface_hub.utils import build_hf_headers

from analyzer.dataset.discovery import _has_source_version, _stat_version
from analyzer.failures import FailureKind, ShardFailure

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


type CacheWitness = tuple[int, int, int, int, int]


@dataclass(frozen=True, slots=True)
class DownloadReceipt:
    sha256: str
    upstream_verified: bool
    witness: CacheWitness


class DownloadError(ShardFailure):
    """A download or verification failure safe to show without source details."""

    def __init__(
        self,
        message: str,
        *,
        kind: FailureKind = FailureKind.SHARD,
        retry_after: float = 0,
        details: dict | None = None,
    ) -> None:
        super().__init__(kind, message, retry_after=retry_after, details=details)


class InvalidCachedSource(DownloadError):
    """Cached bytes cannot be trusted and must be downloaded again."""

    def __init__(self, message: str) -> None:
        super().__init__(message, kind=FailureKind.INTEGRITY)


class _RetryableDownloadError(DownloadError):
    """Transient according to the downloader's existing manual retry policy."""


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


def _copy_chunks(chunks: Iterable[bytes], output: BinaryIO, expected_size: int) -> str:
    remaining = expected_size
    digest = sha256()
    for chunk in chunks:
        if len(chunk) > remaining:
            raise DownloadError(
                "Shard exceeds its registered size", kind=FailureKind.INTEGRITY
            )
        output.write(chunk)
        digest.update(chunk)
        remaining -= len(chunk)
    if remaining:
        raise DownloadError(
            "Shard ended before its registered size", kind=FailureKind.INTEGRITY
        )
    return digest.hexdigest()


def _copy_local(source: Path, shard: Shard, output: BinaryIO) -> str:
    with source.open("rb") as stream:
        before = _stat_version(os.fstat(stream.fileno()))
        if shard.source_version is not None and before != shard.source_version:
            raise DownloadError(
                "Local shard changed after discovery", kind=FailureKind.SOURCE_CHANGED
            )
        digest = _copy_chunks(
            iter(lambda: stream.read(_CHUNK_BYTES), b""), output, shard.size_bytes
        )
        if before != _stat_version(
            os.fstat(stream.fileno())
        ) or before != _stat_version(source.stat()):
            raise DownloadError(
                "Local shard changed during download", kind=FailureKind.SOURCE_CHANGED
            )
    return digest


def _check_remote_version(response: httpx.Response, shard: Shard) -> bool:
    found = False
    for hop in (*response.history, response):
        value = hop.headers.get("x-xet-hash")
        if value is not None:
            found = True
            if value.strip('"') != shard.source_version:
                raise DownloadError(
                    "Bucket shard changed after discovery",
                    kind=FailureKind.SOURCE_CHANGED,
                )
    return found


def _check_remote_metadata(
    client: httpx.Client,
    headers: dict[str, str],
    bucket: str,
    shard: Shard,
    *,
    automatic: bool,
) -> None:
    try:
        if automatic:
            # The Hub SDK retries paths-info internally. Keep both identity
            # checks but leave all retry decisions to the durable scheduler.
            response = client.post(
                f"{ENDPOINT}/api/buckets/{quote(bucket)}/paths-info",
                headers=headers,
                json={"paths": [shard.remote_path]},
            )
            response.raise_for_status()
            paths = response.json()
            if not isinstance(paths, list):
                raise ValueError("Expected a list of bucket paths")
            info = BucketFile(**paths[0]) if paths else None
        else:
            info = next(iter(get_bucket_paths_info(bucket, [shard.remote_path])), None)
    except ValueError, KeyError, TypeError:
        raise DownloadError(
            "Bucket returned invalid shard metadata", kind=FailureKind.INTEGRITY
        ) from None
    if (
        info is None
        or info.path != shard.remote_path
        or info.size != shard.size_bytes
        or info.xet_hash != shard.source_version
    ):
        raise DownloadError(
            "Bucket shard changed after discovery", kind=FailureKind.SOURCE_CHANGED
        )


def _verify_upstream_digest(headers: httpx.Headers, digest: str) -> bool:
    """A full HTTP response may advertise a raw SHA-256; Xet IDs and ETags are not it."""
    verified = False
    for field in ("content-digest", "repr-digest", "digest"):
        for item in headers.get(field, "").split(","):
            name, separator, value = item.strip().partition("=")
            if name.strip().lower() != "sha-256":
                continue
            encoded = value.partition(";")[0].strip()
            if field != "digest":
                if len(encoded) < 2 or not (
                    encoded.startswith(":") and encoded.endswith(":")
                ):
                    raise DownloadError(
                        "Malformed upstream SHA-256 digest", kind=FailureKind.INTEGRITY
                    )
                encoded = encoded[1:-1]
            try:
                expected = base64.b64decode(encoded, validate=True)
            except binascii.Error, ValueError:
                raise DownloadError(
                    "Malformed upstream SHA-256 digest", kind=FailureKind.INTEGRITY
                ) from None
            if not separator or len(expected) != 32:
                raise DownloadError(
                    "Malformed upstream SHA-256 digest", kind=FailureKind.INTEGRITY
                )
            if expected.hex() != digest:
                raise DownloadError(
                    "Downloaded bytes do not match upstream SHA-256",
                    kind=FailureKind.INTEGRITY,
                )
            verified = True
    return verified


def _copy_remote(
    bucket: str, shard: Shard, output: BinaryIO, *, automatic: bool
) -> tuple[str, bool]:
    url = f"{ENDPOINT}/buckets/{quote(bucket)}/resolve/{quote(shard.remote_path)}"
    headers = build_hf_headers()
    headers["accept-encoding"] = "identity"
    with httpx.Client(follow_redirects=True, timeout=60) as client:
        with client.stream("GET", url, headers=headers) as response:
            response.raise_for_status()
            if response.status_code != httpx.codes.OK:
                raise DownloadError(
                    "Bucket did not return a complete shard response",
                    kind=FailureKind.INTEGRITY,
                )
            has_version_header = _check_remote_version(response, shard)
            if not has_version_header:
                # CDN ETags are not necessarily Xet identifiers.
                _check_remote_metadata(
                    client, headers, bucket, shard, automatic=automatic
                )
            digest = _copy_chunks(
                response.iter_raw(chunk_size=_CHUNK_BYTES), output, shard.size_bytes
            )
            upstream_verified = _verify_upstream_digest(response.headers, digest)
        if not has_version_header:
            _check_remote_metadata(client, headers, bucket, shard, automatic=automatic)
    return digest, upstream_verified


def validate_cached_shard(path: Path, shard: Shard) -> None:
    """Check exact size, readable Parquet metadata and the columns used by the reader."""
    if path.stat().st_size != shard.size_bytes:
        raise DownloadError(
            "Cached shard does not match its registered size",
            kind=FailureKind.INTEGRITY,
        )
    try:
        with pq.ParquetFile(path) as parquet:
            if not _REQUIRED_COLUMNS.issubset(parquet.schema_arrow.names):
                raise DownloadError(
                    "Cached shard is missing required Parquet columns",
                    kind=FailureKind.INTEGRITY,
                )
    except OSError as error:
        if error.errno is not None:
            raise OSError(error.errno, error.strerror) from None
        raise DownloadError(
            "Cached shard has unreadable Parquet metadata", kind=FailureKind.INTEGRITY
        ) from None
    except pa.ArrowException, ValueError:
        raise DownloadError(
            "Cached shard has unreadable Parquet metadata", kind=FailureKind.INTEGRITY
        ) from None


def _cache_witness(info: os.stat_result) -> CacheWitness:
    if not stat.S_ISREG(info.st_mode):
        raise InvalidCachedSource("Cached shard is not a regular file")
    return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns


def cache_witness(path: Path) -> CacheWitness:
    return _cache_witness(path.lstat())


def verify_cached_digest(
    path: Path, shard: Shard, expected: str | None
) -> CacheWitness:
    if not expected:
        raise InvalidCachedSource("Cached shard has no recorded SHA-256")
    before = cache_witness(path)
    if before[2] != shard.size_bytes:
        raise InvalidCachedSource("Cached shard does not match its registered size")
    with os.fdopen(
        os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb"
    ) as source:
        if _cache_witness(os.fstat(source.fileno())) != before:
            raise InvalidCachedSource("Cached shard changed before verification")
        actual = file_digest(source, "sha256").hexdigest()
        if (
            _cache_witness(os.fstat(source.fileno())) != before
            or cache_witness(path) != before
        ):
            raise InvalidCachedSource("Cached shard changed during verification")
    if actual != expected:
        raise InvalidCachedSource("Cached shard SHA-256 differs from checkpoint")
    return before


def _attempt(
    config: Config, shard: Shard, target: Path, *, automatic: bool
) -> DownloadReceipt:
    part = target.with_suffix(".parquet.part")
    try:
        with part.open("wb") as output:
            root = config.dataset.local_dir
            if root is None:
                digest, upstream_verified = _copy_remote(
                    config.dataset.bucket, shard, output, automatic=automatic
                )
            else:
                digest = _copy_local(root / shard.remote_path, shard, output)
                upstream_verified = False
            output.flush()
            validate_cached_shard(part, shard)
            os.fsync(output.fileno())
        part.replace(target)
        return DownloadReceipt(digest, upstream_verified, cache_witness(target))
    except BaseException:
        # Preserve the original exception (especially ENOSPC) if cleanup also fails.
        with suppress(OSError):
            part.unlink(missing_ok=True)
        raise


def _download_once(
    config: Config, shard: Shard, target: Path, *, automatic: bool
) -> DownloadReceipt:
    try:
        return _attempt(config, shard, target, automatic=automatic)
    except (httpx.HTTPStatusError, HfHubHTTPError) as error:
        status = error.response.status_code
        message = f"Bucket download failed (HTTP {status})"
        details = {"http_status": status}
        if status in _RETRY_STATUSES:
            delay = _retry_after(
                error.response.headers.get("retry-after"), datetime.now(UTC)
            )
            kind = (
                FailureKind.RATE_LIMITED
                if status == 429
                else FailureKind.HTTP_TEMPORARY
            )
            raise _RetryableDownloadError(
                message, kind=kind, retry_after=delay, details=details
            ) from None
        if status in (401, 403):
            raise DownloadError(
                f"{message}; check Hugging Face credentials and bucket access",
                kind=FailureKind.AUTH,
                details=details,
            ) from None
        if status in (404, 410):
            raise DownloadError(
                f"{message}; the registered bucket shard is no longer available",
                kind=FailureKind.SOURCE_CHANGED,
                details=details,
            ) from None
        raise DownloadError(message, details=details) from None
    except _RETRY_TRANSPORT:
        raise _RetryableDownloadError(
            "Bucket download failed due to a network error", kind=FailureKind.NETWORK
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
    config: Config,
    shard: Shard,
    target: Path,
    on_retry: Callable[[], None],
    *,
    automatic: bool = False,
) -> DownloadReceipt:
    """Publish a verified shard; automatic mode delegates retries to the scheduler."""
    if config.dataset.local_dir is None and not _has_source_version(
        shard.source_version
    ):
        raise DownloadError(
            f"Bucket shard {shard.remote_path} has no source version",
            kind=FailureKind.SOURCE_CHANGED,
        )
    retries = 0 if automatic else config.download.max_retries
    for attempt in range(retries + 1):
        try:
            return _download_once(config, shard, target, automatic=automatic)
        except _RetryableDownloadError as error:
            if attempt == retries:
                raise DownloadError(
                    str(error),
                    kind=error.kind,
                    retry_after=error.retry_after,
                    details=error.details,
                ) from None
            on_retry()
            ceiling = 2 ** min(attempt, 6)
            time.sleep(max(error.retry_after, random.uniform(ceiling / 2, ceiling)))
