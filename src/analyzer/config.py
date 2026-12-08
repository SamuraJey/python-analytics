import re
import tomllib
from pathlib import Path
from typing import Literal, Self

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

Language = Literal["Python", "TOML", "INI"]


def analytics_temp_bytes(limit: str) -> int:
    match = re.fullmatch(
        r"\s*(\d+(?:\.\d+)?)\s*([KMGT]i?B|B)\s*", limit, flags=re.IGNORECASE
    )
    if not match:
        raise ValueError(
            "Configure an explicit analytics.max_temp_directory_size, e.g. 10GB"
        )
    number, unit = match.groups()
    power = {"K": 1, "M": 2, "G": 3, "T": 4}.get(unit.upper()[0], 0)
    base = 1024 if "i" in unit.lower() else 1000
    return int(float(number) * base**power)


class Settings(BaseModel):
    model_config = ConfigDict(extra="forbid")


class Dataset(Settings):
    bucket: str = Field("HuggingFaceCode/stack-v3-full", pattern=r"^[\w.-]+/[\w.-]+$")
    languages: list[Language] = Field(
        default_factory=lambda: ["Python", "TOML"], min_length=1
    )
    local_dir: Path | None = None

    @field_validator("languages")
    @classmethod
    def distinct_languages(cls, value: list[Language]) -> list[Language]:
        if len(set(value)) != len(value):
            raise ValueError("languages must not repeat")
        return value


class Download(Settings):
    workers: int = Field(2, gt=0)
    prefetch_shards: int = Field(2, gt=0)
    max_cache_bytes: int = Field(5 * 1024**3, gt=0)
    max_retries: int = Field(5, ge=0)


class Processing(Settings):
    workers: int = Field(24, gt=0)
    batch_rows: int = Field(1024, gt=0)
    max_batch_bytes: int = Field(16 * 1024**2, gt=0)
    max_record_bytes: int | None = Field(None, gt=0)
    max_inflight_batches: int = Field(48, gt=0)
    max_inflight_bytes: int = Field(256 * 1024**2, gt=0)
    max_source_bytes: int = Field(5 * 1024**2, gt=0)
    parse_timeout_seconds: float = Field(5, gt=0, allow_inf_nan=False)

    @model_validator(mode="after")
    def file_fits_batch(self) -> Self:
        if self.max_source_bytes > self.max_batch_bytes:
            raise ValueError("max_source_bytes must not exceed max_batch_bytes")
        if self.max_inflight_bytes < self.max_batch_bytes:
            raise ValueError("max_inflight_bytes must fit one max_batch_bytes batch")
        if self.max_record_bytes is not None and not (
            self.max_batch_bytes <= self.max_record_bytes <= self.max_inflight_bytes
        ):
            raise ValueError(
                "max_record_bytes must be between max_batch_bytes and max_inflight_bytes"
            )
        return self


class Storage(Settings):
    cache_dir: Path = Path("data/cache")
    output_dir: Path = Path("data/results")
    state_db: Path = Path("data/state.sqlite")
    compression: Literal["zstd", "snappy", "gzip", "brotli", "lz4", "none"] = "zstd"
    analytics_dir: Path = Path("data/analytics")
    manifest_path: Path = Path("data/dataset_manifest.json")
    row_group_rows: int = Field(32_768, gt=0, le=1_048_576)
    row_group_bytes: int = Field(64 * 1024**2, gt=0)
    max_output_bytes: int = Field(40 * 1024**3, gt=0)
    min_free_bytes: int = Field(2 * 1024**3, ge=0)


class Analytics(Settings):
    threads: int = Field(16, gt=0)
    memory_limit: str = "16GB"
    temp_directory: Path = Path("data/tmp")
    max_temp_directory_size: str = "10GB"
    repo_groups: int = Field(1, gt=0)
    max_cooccurrence_pairs: int = Field(100_000_000, gt=0)
    retain_generations: int = Field(2, gt=0)
    max_report_bytes: int = Field(2 * 1024**3, gt=0)
    sensitivity_limits: list[int] = Field(
        default_factory=lambda: [1_000, 10_000], min_length=1
    )

    @field_validator("sensitivity_limits")
    @classmethod
    def valid_limits(cls, value: list[int]) -> list[int]:
        if min(value) < 1 or len(set(value)) != len(value):
            raise ValueError("sensitivity limits must be distinct positive integers")
        return sorted(value)


class Ingestion(Settings):
    max_attempts: int = Field(3, ge=1, le=10)
    retry_base_seconds: float = Field(30, gt=0, allow_inf_nan=False)
    fallback_workers: int = Field(4, gt=0)
    temporary_output_bytes: int = Field(512 * 1024**2, gt=0)
    metadata_log_bytes: int = Field(512 * 1024**2, gt=0)
    notify_url_env: str | None = None


class Config(Settings):
    dataset: Dataset = Field(default_factory=Dataset)
    download: Download = Field(default_factory=Download)
    processing: Processing = Field(default_factory=Processing)
    storage: Storage = Field(default_factory=Storage)
    analytics: Analytics = Field(default_factory=Analytics)
    ingestion: Ingestion = Field(default_factory=Ingestion)


def load_config(path: Path | None, overrides: list[str]) -> Config:
    path = (
        path
        if path is not None
        else (Path("config.toml") if Path("config.toml").is_file() else None)
    )
    data = tomllib.loads(path.read_text(encoding="utf-8")) if path is not None else {}
    for override in overrides:
        key, sep, raw = override.partition("=")
        section, dot, field = key.partition(".")
        if (
            not sep
            or not dot
            or section not in Config.model_fields
            or not field.isidentifier()
        ):
            raise ValueError("--set expects SECTION.FIELD=VALUE")
        try:
            value = tomllib.loads(f"value = {raw}")["value"]
        except tomllib.TOMLDecodeError:
            value = raw
        table = data.setdefault(section, {})
        if not isinstance(table, dict):
            raise TypeError(f"configuration section {section} must be a table")
        table[field] = value
    return Config.model_validate(data)
