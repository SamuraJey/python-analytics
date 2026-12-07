"""Source-free error classifications shared by the ingestion stages."""

from enum import StrEnum


class FailureKind(StrEnum):
    NETWORK = "NETWORK"
    RATE_LIMITED = "RATE_LIMITED"
    HTTP_TEMPORARY = "HTTP_TEMPORARY"
    AUTH = "AUTH"
    SOURCE_CHANGED = "SOURCE_CHANGED"
    INTEGRITY = "INTEGRITY"
    WORKER_POOL = "WORKER_POOL"
    OVERSIZED_RECORD = "OVERSIZED_RECORD"
    DISK = "DISK"
    SHARD = "SHARD"


class ShardFailure(RuntimeError):
    def __init__(
        self,
        kind: FailureKind,
        message: str,
        *,
        retry_after: float = 0,
        details: dict | None = None,
    ) -> None:
        super().__init__(message)
        self.kind = kind
        self.retry_after = retry_after
        self.details = details or {}
