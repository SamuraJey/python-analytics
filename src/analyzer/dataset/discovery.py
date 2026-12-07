from __future__ import annotations

import hashlib
import json
import stat
from os import stat_result
from typing import TYPE_CHECKING, TypeGuard

from huggingface_hub import list_bucket_tree
from huggingface_hub.constants import ENDPOINT
from huggingface_hub.errors import HfHubHTTPError, OfflineModeIsEnabled
from huggingface_hub.errors import HTTPError as HubHTTPError

from analyzer.models import Shard

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path

    from analyzer.config import Config


def _has_source_version(value: str | None) -> TypeGuard[str]:
    return isinstance(value, str) and bool(value.strip())


def _stat_version(info: stat_result) -> str:
    return f"stat:{info.st_dev}:{info.st_ino}:{info.st_size}:{info.st_mtime_ns}:{info.st_ctime_ns}"


def _local_files(root: Path, prefix: str) -> Iterator[tuple[str, int, str]]:
    for path in root.joinpath(prefix).rglob("*.parquet"):
        info = path.stat()
        if stat.S_ISREG(info.st_mode):
            yield path.relative_to(root).as_posix(), info.st_size, _stat_version(info)


def _bucket_files(bucket: str, prefix: str) -> Iterator[tuple[str, int, str]]:
    try:
        for item in list_bucket_tree(bucket, prefix=prefix, recursive=True):
            if (
                item.type == "file"
                and item.path.startswith(prefix + "/")
                and item.path.endswith(".parquet")
            ):
                version = item.xet_hash
                if not _has_source_version(version):
                    raise RuntimeError(
                        f"Bucket shard {item.path} has no source version"
                    )
                yield item.path, item.size, version
    except HfHubHTTPError as error:
        raise RuntimeError(
            f"Bucket listing failed (HTTP {error.response.status_code})"
        ) from None
    except HubHTTPError, OfflineModeIsEnabled:
        raise RuntimeError("Bucket listing failed due to a network error") from None
    except ValueError, KeyError, TypeError:
        raise RuntimeError("Bucket listing returned invalid metadata") from None


def discover(config: Config) -> list[Shard]:
    """List only the configured language partitions without reading source data."""
    dataset = config.dataset
    root = (
        dataset.local_dir.resolve(strict=True)
        if dataset.local_dir is not None
        else None
    )
    if root is None:
        source = ("bucket", ENDPOINT)
    else:
        if not root.is_dir():
            raise NotADirectoryError("Dataset mirror is not a directory")
        source = ("local", str(root))

    shards: list[Shard] = []
    for language in dataset.languages:
        prefix = f"contents/language={language}"
        files = (
            _bucket_files(dataset.bucket, prefix)
            if root is None
            else _local_files(root, prefix)
        )
        for path, size, version in files:
            identity = json.dumps(
                (source, dataset.bucket, language, path), separators=(",", ":")
            )
            shards.append(
                Shard(
                    hashlib.sha256(identity.encode()).hexdigest(),
                    path,
                    language,
                    size,
                    version,
                )
            )
    return sorted(shards, key=lambda shard: (shard.language, shard.remote_path))
