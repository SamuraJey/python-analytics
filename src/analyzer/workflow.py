"""Ingestion policy; SQLite owns the durable state, not the service manager."""

import json
import os
import random
import time
from enum import IntEnum
from typing import TYPE_CHECKING

import httpx

from analyzer.failures import FailureKind

if TYPE_CHECKING:
    from analyzer.config import Config
    from analyzer.storage.state import State


class Exit(IntEnum):
    COMPLETE = 0
    PAUSED = 20
    INCOMPLETE = 21
    STOPPED = 22
    UNEXPECTED = 70


GLOBAL_FAILURES = {FailureKind.AUTH, FailureKind.SOURCE_CHANGED, FailureKind.DISK}
RETRYABLE = {
    FailureKind.NETWORK,
    FailureKind.RATE_LIMITED,
    FailureKind.HTTP_TEMPORARY,
    FailureKind.WORKER_POOL,
    FailureKind.INTEGRITY,
}


def event(
    state: State, config: Config, kind: str, *, notify: bool = False, **details
) -> None:
    workflow = state.workflow()
    sequence = workflow.get("event_sequence", 0) + 1
    entry = {"event": kind, "sequence": sequence, "time": time.time(), **details}
    state.set_workflow(
        event_sequence=sequence, events=[*workflow.get("events", [])[-63:], entry]
    )
    print(json.dumps(entry), flush=True)
    env = config.ingestion.notify_url_env
    url = os.environ.get(env) if notify and env else None
    if url:
        try:
            httpx.post(url, json=entry, timeout=3).raise_for_status()
        except httpx.HTTPError, httpx.InvalidURL, ValueError:
            print(
                f"Notification for event {sequence} failed; event is saved locally",
                flush=True,
            )


def pause(state: State, config: Config, reason: str) -> Exit:
    state.set_workflow(status="paused", pause_reason=reason)
    event(state, config, "paused", notify=True, reason=reason)
    return Exit.PAUSED


def memory_guard(state: State, config: Config, token: str, reason: str) -> Exit | None:
    """Handle one incident at most once, including the systemd stop hook."""
    workflow = state.workflow()
    if workflow.get("memory_incident") == token:
        return Exit.PAUSED if workflow.get("status") == "paused" else None
    current = workflow.get("workers") or config.processing.workers
    if not workflow.get("adapted") and config.ingestion.fallback_workers < current:
        workers = config.ingestion.fallback_workers
        state.set_workflow(
            status="recovering", adapted=True, workers=workers, memory_incident=token
        )
        event(state, config, "workers_reduced", workers=workers, reason=reason)
        return None
    state.set_workflow(memory_incident=token)
    return pause(state, config, reason + "; memory fallback exhausted")


def classify_failures(
    state: State, config: Config, rows: list[dict], now: float
) -> str | None:
    for row in rows:
        if row["status"] != "FAILED":
            continue
        kind = row["failure_kind"]
        key = row["artifact_key"]
        if kind in GLOBAL_FAILURES:
            return f"{kind}: {row['remote_path']}: {row['error']}"
        if row["retry_exhausted"] or row["next_retry_at"] is not None:
            continue
        maximum = config.ingestion.max_attempts
        if kind == FailureKind.INTEGRITY:
            maximum = min(maximum, 2)
        attempts = row["automatic_attempts"]
        if kind in RETRYABLE and attempts < maximum:
            # Retry-After is relative to the failure; use now as a conservative start.
            window = min(
                900, config.ingestion.retry_base_seconds * 2 ** max(0, attempts - 1)
            )
            deadline = now + max(
                row["retry_after"] or 0, random.uniform(window / 2, window)
            )
            state.schedule_retry(key, deadline)
            event(
                state,
                config,
                "retry_scheduled",
                shard=key,
                category=kind,
                deadline=deadline,
            )
        else:
            state.schedule_retry(key, None)
            event(
                state,
                config,
                "shard_failed",
                notify=True,
                shard=key,
                path=row["remote_path"],
                category=kind or "LEGACY_UNCLASSIFIED",
                reason=row["error"],
            )
    return None


def eligible(row: dict, now: float) -> bool:
    if row["status"] in {"PENDING", "DOWNLOADED"}:
        return True
    due = row["next_retry_at"]
    return (
        row["status"] == "FAILED"
        and not row["retry_exhausted"]
        and due is not None
        and due <= now
    )


def terminal(row: dict) -> bool:
    return row["status"] == "COMPLETED" or (
        row["status"] == "FAILED" and row["retry_exhausted"]
    )


def counts(rows: list[dict]) -> dict[str, int]:
    return {
        "completed": sum(r["status"] == "COMPLETED" for r in rows),
        "pending": sum(r["status"] == "PENDING" for r in rows),
        "active": sum(
            r["status"] in {"DOWNLOADING", "DOWNLOADED", "PROCESSING", "COMMITTING"}
            for r in rows
        ),
        "waiting_retry": sum(
            r["status"] == "FAILED"
            and r["next_retry_at"] is not None
            and not r["retry_exhausted"]
            for r in rows
        ),
        "failed": sum(r["status"] == "FAILED" and r["retry_exhausted"] for r in rows),
        "unclassified_failure": sum(
            r["status"] == "FAILED"
            and not r["retry_exhausted"]
            and r["next_retry_at"] is None
            for r in rows
        ),
    }
