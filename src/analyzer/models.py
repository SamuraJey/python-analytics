from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class Shard:
    shard_id: str
    remote_path: str
    language: str
    size_bytes: int
    source_version: str | None
