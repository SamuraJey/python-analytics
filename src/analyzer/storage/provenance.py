from __future__ import annotations

import base64
import hashlib
import json
import platform
from dataclasses import asdict
from functools import cache
from importlib.metadata import version
from pathlib import Path
from typing import TYPE_CHECKING

from analyzer.dataset.discovery import _has_source_version

if TYPE_CHECKING:
    import pyarrow as pa

    from analyzer.config import Config
    from analyzer.models import Shard


# Bump parser semantics and result schema versions independently.
PARSER_VERSION = 2
OUTPUT_SCHEMA_VERSION = 1
PROVENANCE_KEY = b"analyzer.provenance"
_PARSER_PACKAGE = Path(__file__).resolve().parents[1] / "parsers"


class StaleOutputsError(RuntimeError):
    def __init__(self, key: str, reason: str) -> None:
        self.reason = reason
        super().__init__(
            f"Stale outputs for shard {key}: {reason}; existing files kept. "
            f"To rebuild invalid outputs, run: analyzer requeue-invalid {key}"
        )


def _json(value: object) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


@cache
def _parser_runtime() -> str:
    dependencies = ("packaging", "tree-sitter", "tree-sitter-python")
    return ";".join(
        [
            f"python={platform.python_version()}",
            *(f"{name}={version(name)}" for name in dependencies),
        ]
    )


@cache
def _parser_package_fingerprint() -> str:
    files = [
        (
            path.relative_to(_PARSER_PACKAGE).as_posix(),
            hashlib.sha256(path.read_bytes()).hexdigest(),
        )
        for path in sorted(_PARSER_PACKAGE.rglob("*.py"))
    ]
    return hashlib.sha256(_json(files).encode()).hexdigest()


@cache
def _output_schema_fingerprint() -> str:
    from analyzer.storage.parquet import MANIFEST_SCHEMA, PYTHON_SCHEMA

    return hashlib.sha256(
        _json(
            [
                base64.b64encode(schema.serialize()).decode("ascii")
                for schema in (PYTHON_SCHEMA, MANIFEST_SCHEMA)
            ]
        ).encode()
    ).hexdigest()


def _compatibility(config: Config, shard: Shard) -> dict:
    dataset = config.dataset
    options = config.processing
    parse_config = {
        "max_source_bytes": options.max_source_bytes,
        "parse_timeout_seconds": options.parse_timeout_seconds,
    }
    location = (
        f"bucket:{dataset.bucket}"
        if dataset.local_dir is None
        else f"local:{dataset.local_dir.resolve()}"
    )
    return {
        "source": {**asdict(shard), "location": location},
        "parser_version": f"{PARSER_VERSION};{_parser_runtime()}",
        "parser_package_fingerprint": _parser_package_fingerprint(),
        "output_schema_version": OUTPUT_SCHEMA_VERSION,
        "output_schema_fingerprint": _output_schema_fingerprint(),
        "parse_config_fingerprint": hashlib.sha256(
            _json(parse_config).encode()
        ).hexdigest(),
    }


def encode_provenance(
    config: Config, shard: Shard, schema: pa.Schema, footer_rows: int
) -> str:
    serialized = schema.serialize()
    return _json(
        {
            **_compatibility(config, shard),
            "source_schema": base64.b64encode(serialized).decode("ascii"),
            "source_schema_fingerprint": hashlib.sha256(serialized).hexdigest(),
            "source_rows": footer_rows,
        }
    )


def require_provenance(config: Config, shard: Shard, row: dict) -> dict:
    key = row["artifact_key"]
    if config.dataset.local_dir is None and not _has_source_version(
        shard.source_version
    ):
        raise StaleOutputsError(
            key,
            f"bucket shard {shard.remote_path} has no source version; rediscover it",
        )
    encoded = row["output_provenance"]
    if encoded is None:
        raise StaleOutputsError(key, "legacy output has no source or parser provenance")
    try:
        provenance = json.loads(encoded)
    except ValueError:
        raise StaleOutputsError(key, "invalid output provenance") from None
    if (
        not isinstance(provenance, dict)
        or not isinstance(provenance.get("source_schema"), str)
        or not provenance["source_schema"]
        or type(provenance.get("source_rows")) is not int
        or provenance["source_rows"] < 0
    ):
        raise StaleOutputsError(key, "invalid source schema or row count provenance")
    try:
        serialized = base64.b64decode(provenance["source_schema"], validate=True)
    except ValueError:
        raise StaleOutputsError(key, "invalid source schema provenance") from None
    if hashlib.sha256(serialized).hexdigest() != provenance.get(
        "source_schema_fingerprint"
    ):
        raise StaleOutputsError(
            key, "source schema fingerprint differs from checkpoint"
        )
    for field, expected in _compatibility(config, shard).items():
        if provenance.get(field) != expected:
            raise StaleOutputsError(key, f"incompatible {field.replace('_', ' ')}")
    if row["status"] in {"COMMITTING", "COMPLETED"} and (
        provenance["source_rows"] != row["processed_rows"]
    ):
        raise StaleOutputsError(key, "source footer row count differs from checkpoint")
    return provenance
