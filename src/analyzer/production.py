"""Prepare or resume production ingestion; validate exactly three TOML sources."""

from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import signal
import sys
import time
from collections import Counter
from contextlib import contextmanager, suppress
from dataclasses import asdict
from fcntl import LOCK_EX, LOCK_NB, flock
from pathlib import Path
from tempfile import NamedTemporaryFile
from uuid import uuid4

import duckdb
import pyarrow.parquet as pq

from analyzer.config import Config, load_config
from analyzer.dataset.discovery import discover
from analyzer.failures import FailureKind, ShardFailure
from analyzer.ingestion_resources import supervise_ingestion
from analyzer.models import Shard
from analyzer.pipeline.orchestrator import run as process_shards
from analyzer.storage.provenance import StaleOutputsError
from analyzer.storage.recovery import reconcile
from analyzer.storage.state import State, StateLocked
from analyzer.validation import disk_bytes, profile
from analyzer.workflow import (
    GLOBAL_FAILURES,
    Exit,
    classify_failures,
    counts,
    eligible,
    event,
    memory_guard,
    pause,
    terminal,
)

GIB = 1024**3
CHECKPOINTS = (
    ("Python", 50),
    ("Python", 100),
    ("Python", 200),
    ("Python", 401),
    ("TOML", 38),
)
REPORT_DISK_SETS = 4  # Up to three retained streams plus the one staging set.
EXPECTED = {"Python": 401, "TOML": 38}
# Twenty Python shards: 1,250,588,740 output bytes / 21,380,787,056 input bytes.
PYTHON_RATIO = 1_250_588_740 / 21_380_787_056
ESTIMATE_MARGIN = 1.25


def _save(path: Path, value: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(
        mode="w", encoding="utf-8", dir=path.parent, delete=False
    ) as f:
        temp = Path(f.name)
        try:
            json.dump(value, f, indent=2, sort_keys=True)
            f.write("\n")
            f.flush()
            os.fsync(f.fileno())
            temp.replace(path)
        finally:
            temp.unlink(missing_ok=True)


def _root(config: Config) -> Path:
    storage = config.storage
    root = storage.state_db.resolve().parent
    for actual, name in (
        (storage.output_dir, "results"),
        (storage.cache_dir, "cache"),
        (storage.analytics_dir, "analytics"),
        (config.analytics.temp_directory, "tmp"),
    ):
        if actual.resolve() != root / name:
            raise ValueError(f"Use {root / name} for this supervised workflow")
    root.mkdir(parents=True, exist_ok=True)
    for path in (
        storage.output_dir,
        storage.cache_dir,
        storage.analytics_dir,
        config.analytics.temp_directory,
    ):
        if path.exists() and path.stat().st_dev != root.stat().st_dev:
            raise ValueError("All workflow paths must share the state filesystem")
    return root


def _temp_bytes(limit: str) -> int:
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


def disk_budget(
    config: Config, root: Path, rows: list[dict], toml_ratio: float
) -> dict:
    ratios = {"Python": PYTHON_RATIO, "TOML": toml_ratio}
    remaining = {}
    for language, base_ratio in ratios.items():
        observed = [
            r for r in rows if r["language"] == language and r["status"] == "COMPLETED"
        ]
        observed_size = sum(r["size_bytes"] for r in observed)
        ratio = (
            sum(r["output_bytes"] for r in observed) / observed_size
            if observed_size
            else base_ratio
        )
        pending = sum(
            r["size_bytes"]
            for r in rows
            if r["language"] == language and r["status"] != "COMPLETED"
        )
        remaining[language] = int(pending * ratio * ESTIMATE_MARGIN)
    new_output = sum(remaining.values())
    existing_results = disk_bytes(config.storage.output_dir)
    staging = config.ingestion.temporary_output_bytes
    overhead = config.ingestion.metadata_log_bytes
    scratch = config.download.max_cache_bytes + staging + overhead
    volume = shutil.disk_usage(root)
    free = volume.free
    reserve = config.storage.min_free_bytes
    required = new_output + scratch + reserve
    needed_output = existing_results + new_output + staging
    return {
        "remaining_output_bytes": remaining,
        "existing_result_bytes": existing_results,
        "required_free_bytes": required,
        "existing_filesystem_usage_bytes": volume.total - free,
        "filesystem_capacity_bytes": volume.total,
        "minimum_filesystem_capacity_bytes": volume.total - free + required,
        "free_space_deficit_bytes": max(0, required - free),
        "output_budget_deficit_bytes": max(
            0, needed_output - config.storage.max_output_bytes
        ),
        "available_free_bytes": free,
        "min_free_bytes": reserve,
        "source_cache_limit_bytes": config.download.max_cache_bytes,
        "output_limit_bytes": config.storage.max_output_bytes,
        "temporary_output_bytes": staging,
        "metadata_log_bytes": overhead,
        "passes": free >= required and needed_output <= config.storage.max_output_bytes,
    }


def _verified_rows(config: Config) -> list[dict]:
    with State(config) as state:
        stale = reconcile(config, state)
        if stale:
            raise RuntimeError(
                "Incompatible or damaged artifacts:\n"
                + "\n".join(f"{key}: {error}" for key, error in stale.items())
            )
        return state.status()


def _check_production_inventory(config: Config, rows: list[dict]) -> None:
    manifest = json.loads(config.storage.manifest_path.read_text(encoding="utf-8"))
    if not isinstance(manifest, dict) or (
        manifest.get("bucket") != config.dataset.bucket
        or manifest.get("local_mirror", False) is not None
        or not isinstance(manifest.get("shards"), list)
    ):
        raise ValueError("Production requires the frozen remote dataset inventory")
    try:
        ref = {
            (s["shard_id"], s["source_version"], s["remote_path"], s["size_bytes"])
            for s in manifest["shards"]
        }
    except KeyError, TypeError:
        raise ValueError("Invalid frozen production inventory") from None
    current = {
        (r["shard_id"], r["source_version"], r["remote_path"], r["size_bytes"])
        for r in rows
    }
    if (
        ref != current
        or len(manifest["shards"]) != len(ref)
        or Counter(r["language"] for r in rows) != EXPECTED
        or not all(r["source_version"] for r in rows)
    ):
        raise ValueError(
            "Expected frozen versioned inventory of 401 Python and 38 TOML shards; check analyzer dataset info"
        )


def _supervise(
    config: Config,
    root: Path,
    args: argparse.Namespace,
    command: list[str],
    measurement: str,
) -> dict:
    script = [sys.executable, "-m", "analyzer.cli", "--config", str(args.config)]
    for setting in args.set:
        script.extend(("--set", setting))
    disk_cap = (
        config.storage.max_output_bytes
        + config.download.max_cache_bytes
        + REPORT_DISK_SETS * config.analytics.max_report_bytes
        + _temp_bytes(config.analytics.max_temp_directory_size)
        + GIB
    )
    report = profile(
        root,
        [*script, *command],
        disk_cap,
        args.memory_gib * GIB,
        config.storage.min_free_bytes,
    )
    _save(root / "measurements" / measurement, report)
    return report


@contextmanager
def _stop_signal():
    stopped = False

    def stop(*_):
        nonlocal stopped
        stopped = True

    previous = signal.signal(signal.SIGTERM, stop)
    try:
        yield lambda: stopped
    finally:
        signal.signal(signal.SIGTERM, previous)


def _locked_rows(config: Config, state: State) -> list[dict]:
    _check_production_inventory(config, state.status())
    stale = reconcile(config, state, preserve_completed=True)
    if stale:
        raise next(iter(stale.values()))
    return state.status()


def _budget(
    config: Config, root: Path, state: State, rows: list[dict], ratio: float
) -> dict:
    budget = disk_budget(config, root, rows, ratio)
    state.set_workflow(disk_budget=budget)
    _save(root / "measurements" / "disk-budget.json", budget)
    return budget


def _checkpoints(
    config: Config, root: Path, state: State, rows: list[dict]
) -> list[list[dict]]:
    """Check each immutable inventory prefix, even when it contains known holes."""
    prefixes = []
    published = state.workflow().get("checkpoints", {})
    measurement = state.workflow().get("last_dispatch")
    for language, target in CHECKPOINTS:
        selected = [row for row in rows if row["language"] == language][:target]
        label = f"{language.lower()}-{target:03d}"
        if not all(map(terminal, selected)):
            prefixes.append(selected)
            continue
        summary = counts(selected)
        status = "complete" if summary["completed"] == target else "incomplete"
        if published.get(label) == status:
            continue
        _save(
            root / "measurements" / f"{label}-checkpoint.json",
            {
                "language": language,
                "target": target,
                "status": status,
                **summary,
                "artifacts": [row["artifact_key"] for row in selected],
                "disk_budget": state.workflow().get("disk_budget"),
                "last_dispatch": measurement,
            },
        )
        published[label] = status
        state.set_workflow(checkpoints=published)
        event(state, config, "checkpoint", checkpoint=label, status=status, **summary)
    return prefixes


def _dispatch(config, root, args, state, due, stopping):
    token = uuid4().hex
    workers = min(
        config.processing.workers,
        state.workflow().get("workers") or config.processing.workers,
    )
    state.set_workflow(
        status="running",
        attempt_id=token,
        dispatch_started_at=time.time(),
        workers=workers,
        next_retry_at=None,
    )
    argv = [sys.executable, "-m", "analyzer.production", "--config", str(args.config)]
    for setting in args.set:
        argv.extend(("--set", setting))
    argv.extend(
        (
            "_ingest-step",
            "--workers",
            str(workers),
            "--token",
            token,
            "--lock-fd",
            str(state.lock_fd),
            *(r["artifact_key"] for r in due),
        )
    )
    last = float("-inf")

    def sample(metrics):
        nonlocal last
        now = time.monotonic()
        if now - last >= 5:
            last = now
            with suppress(OSError):
                _save(
                    root / "measurements" / "resources-live.json",
                    {"attempt_id": token, **metrics},
                )

    # Pre-existing unrelated files reduce available space, not the ingest quota.
    baseline = (
        disk_bytes(root)
        - disk_bytes(config.storage.output_dir)
        - disk_bytes(config.storage.cache_dir)
    )
    metrics = supervise_ingestion(
        root,
        argv,
        lock_fd=state.lock_fd,
        disk_limit=max(0, baseline)
        + config.storage.max_output_bytes
        + config.download.max_cache_bytes
        + config.ingestion.metadata_log_bytes,
        memory_limit=args.memory_gib * GIB,
        disk_reserve=config.storage.min_free_bytes,
        stopping=stopping,
        on_sample=sample,
    )
    with suppress(OSError):
        _save(
            root / "measurements" / "last-ingest.json", {"attempt_id": token, **metrics}
        )
    return token, metrics


def _step(config: Config, root: Path, args: argparse.Namespace) -> None:
    config = config.model_copy(
        update={
            "processing": config.processing.model_copy(
                update={"workers": args.workers}
            ),
        }
    )
    last = float("-inf")
    live = root / "measurements" / "ingest-live.json"

    def update(metrics):
        nonlocal last
        now = time.monotonic()
        if now - last >= 5:
            last = now
            with suppress(OSError):
                _save(live, {"attempt_id": args.token, **metrics})

    with _stop_signal() as stopping, State(config, lock_fd=args.lock_fd) as state:
        result = process_shards(
            config,
            state,
            only_keys=set(args.keys),
            automatic=True,
            stop=stopping,
            progress=update,
        )
    _save(
        live,
        {
            "attempt_id": args.token,
            **result.snapshot(),
            "blocked": result.blocked,
            "blocked_reason": result.blocked_reason,
        },
    )


def _recover_crashed_attempt(state: State, saved: dict, rows: list[dict]) -> None:
    started = saved.get("dispatch_started_at")
    if saved.get("status") not in {"crashed", "running"} or started is None:
        return
    for row in rows:
        if (
            row["status"] in {"PENDING", "DOWNLOADED"}
            and (row["last_attempt_at"] or 0) >= started
        ):
            state.fail(
                row["artifact_key"],
                ShardFailure(
                    FailureKind.WORKER_POOL,
                    "Previous ingestion process exited during this attempt",
                ),
                automatic=True,
            )


def _production(config: Config, root: Path, args: argparse.Namespace) -> Exit:
    if not config.storage.state_db.is_file():
        raise FileNotFoundError(
            "No production checkpoint; prepare the frozen inventory first"
        )
    toml = json.loads(args.toml_measurements.read_text(encoding="utf-8"))
    if (
        toml["bucket"] != config.dataset.bucket
        or len(toml["shards"]) != 3
        or not toml["reconciled"]
    ):
        raise ValueError(
            "Use a reconciled three-shard TOML validation report for this bucket"
        )
    ratio = toml["output_bytes"] / toml["input_bytes"]
    with _stop_signal() as stopping, State(config) as state:
        saved = state.workflow()
        if saved.get("pause_reason") and not args.budget_only:
            print(
                f"Paused: {saved['pause_reason']}. Resolve it, then use clear-pause.",
                flush=True,
            )
            return Exit.PAUSED
        try:
            rows = _locked_rows(config, state)
        except (StaleOutputsError, FileNotFoundError, ValueError) as exc:
            if args.budget_only:
                raise
            return pause(state, config, str(exc))
        budget = _budget(config, root, state, rows, ratio)
        print(json.dumps(budget, indent=2), flush=True)
        if not budget["passes"]:
            return (
                pause(
                    state,
                    config,
                    "Ingestion disk budget does not fit; see disk-budget.json",
                )
                if not args.budget_only
                else Exit.PAUSED
            )
        if args.budget_only:
            return Exit.COMPLETE
        _recover_crashed_attempt(state, saved, rows)
        rows = state.status()
        while not stopping():
            reason = classify_failures(state, config, rows, time.time())
            if reason:
                return pause(state, config, reason)
            rows = state.status()
            prefixes = _checkpoints(config, root, state, rows)
            if all(map(terminal, rows)):
                final = counts(rows)
                status = "incomplete" if final["failed"] else "complete"
                previous = state.workflow().get("status")
                state.set_workflow(status=status, final=final, next_retry_at=None)
                if previous != status:
                    event(state, config, status, notify=True, **final)
                return Exit.INCOMPLETE if final["failed"] else Exit.COMPLETE
            now = time.time()
            due = next(
                (
                    ready[:50]
                    for selected in prefixes
                    if (ready := [row for row in selected if eligible(row, now)])
                ),
                [],
            )
            if not due:
                deadlines = [
                    row["next_retry_at"]
                    for row in rows
                    if row["status"] == "FAILED"
                    and row["next_retry_at"] is not None
                    and not row["retry_exhausted"]
                ]
                if not deadlines:
                    raise RuntimeError("No eligible work or verified terminal state")
                deadline = min(deadlines)
                state.set_workflow(status="waiting_retry", next_retry_at=deadline)
                while not stopping() and (delay := deadline - time.time()) > 0:
                    time.sleep(min(delay, 1))
                continue
            for row in due:
                if row["status"] == "FAILED":
                    state.retry(row["artifact_key"])
            token, measured = _dispatch(config, root, args, state, due, stopping)
            blocked = measured["blocked_kind"]
            if blocked == "memory":
                decision = memory_guard(
                    state, config, token, measured["blocked"] or "Memory limit reached"
                )
                if decision is not None:
                    return decision
                if stopping() and measured.get("oom_killed"):
                    return Exit.UNEXPECTED
            elif blocked == "disk":
                return pause(
                    state, config, measured["blocked"] or "Disk budget exhausted"
                )
            elif stopping() or blocked == "shutdown":
                break
            elif measured["returncode"] != 0:
                raise RuntimeError(
                    f"Ingestion subprocess failed unexpectedly: {measured['returncode']}"
                )
            try:
                rows = _locked_rows(config, state)
            except (StaleOutputsError, FileNotFoundError, ValueError) as exc:
                return pause(state, config, str(exc))
            if blocked is None:
                live = json.loads(
                    (root / "measurements" / "ingest-live.json").read_text(
                        encoding="utf-8"
                    )
                )
                if live.get("attempt_id") != token:
                    raise RuntimeError(
                        "Ingestion subprocess did not publish its outcome"
                    )
                if live["blocked"] and not any(
                    row["status"] == "FAILED" and row["failure_kind"] in GLOBAL_FAILURES
                    for row in rows
                ):
                    return pause(
                        state,
                        config,
                        live["blocked_reason"]
                        or "Source cache or free disk reserve unavailable",
                    )
                state.set_workflow(
                    last_dispatch={"resources": measured, "throughput": live}
                )
            if not _budget(config, root, state, rows, ratio)["passes"]:
                return pause(
                    state,
                    config,
                    "Remaining ingestion disk budget does not fit; see disk-budget.json",
                )
        state.set_workflow(status="stopped")
        return Exit.STOPPED


def _toml_validation(config: Config, root: Path, args: argparse.Namespace) -> None:
    if config.dataset.local_dir or config.dataset.languages != ["TOML"]:
        raise ValueError("Use a fresh, TOML-only remote configuration for validation")
    path = root / "toml-validation-plan.json"
    if path.exists():
        plan = json.loads(path.read_text(encoding="utf-8"))
    else:
        candidates = sorted(
            discover(config), key=lambda s: (s.size_bytes, s.remote_path)
        )
        if len(candidates) != EXPECTED["TOML"]:
            raise RuntimeError(f"Expected 38 TOML shards, found {len(candidates)}")
        chosen = [candidates[0], candidates[len(candidates) // 2], candidates[-1]]
        plan = {
            "bucket": config.dataset.bucket,
            "total_source_bytes": sum(s.size_bytes for s in candidates),
            "shards": [asdict(s) for s in chosen],
        }
        _save(path, plan)
    if plan["bucket"] != config.dataset.bucket or len(plan["shards"]) != 3:
        raise RuntimeError("Invalid TOML validation plan")
    with State(config) as state:
        state.register([Shard(**s) for s in plan["shards"]], ["TOML"])
    rows = _verified_rows(config)
    if any(r["status"] == "FAILED" for r in rows):
        raise RuntimeError(
            "Inspect failed TOML shards and retry-failed only within the frozen validation config"
        )
    if any(r["status"] != "COMPLETED" for r in rows):
        measured = _supervise(
            config,
            root,
            args,
            ["resume", "--language", "TOML", "--limit-shards", "3"],
            "toml-ingest.json",
        )
        if measured["returncode"] or measured["blocked"]:
            raise RuntimeError(
                f"TOML validation paused: {measured['blocked'] or measured['returncode']}"
            )
    summary = _toml_metrics(config, root, plan)
    _save(root / "measurements" / "toml-validation.json", summary)
    print(json.dumps(summary, indent=2), flush=True)


def _toml_metrics(config: Config, root: Path, plan: dict) -> dict:
    rows = _verified_rows(config)
    with State(config) as state:
        invalid = state.verify_outputs()
        if invalid:
            raise RuntimeError(str(invalid))
    reports = []
    if len(rows) != 3 or any(r["status"] != "COMPLETED" for r in rows):
        raise RuntimeError("All three planned TOML shards must be completed")
    with duckdb.connect(config={"threads": "2", "memory_limit": "1GB"}) as db:
        for row in rows:
            path = row["manifest_path"]
            metadata = pq.read_metadata(path)
            provenance = json.loads(row["output_provenance"])
            if (
                metadata.num_rows != row["processed_rows"]
                or metadata.num_rows != provenance["source_rows"]
            ):
                raise RuntimeError(
                    f"Input and output row counts disagree: {row['remote_path']}"
                )
            status = db.execute(
                "SELECT parse_status, manifest_identity, count(*) FROM read_parquet(?) GROUP BY ALL ORDER BY ALL",
                [path],
            ).fetchall()
            if (
                sum(n for _, _, n in status) != metadata.num_rows
                or sum(
                    n for state, _, n in status if state not in {"success", "partial"}
                )
                != row["failed_rows"]
            ):
                raise RuntimeError(
                    f"Unusable row accounting differs: {row['remote_path']}"
                )
            categories = db.execute(
                "SELECT d.dependency_type, d.is_direct, count(*) FROM read_parquet(?), UNNEST(dependencies) AS u(d) GROUP BY ALL ORDER BY ALL",
                [path],
            ).fetchall()
            if any(identity not in (None, "structural") for _, identity, _ in status):
                raise RuntimeError("Pathless TOML cannot be path-confirmed")
            if any(
                (kind == "resolved" and direct is not None)
                or kind
                not in ("resolved", "runtime", "optional", "development", "build")
                for kind, direct, _ in categories
            ):
                raise RuntimeError("Unexpected TOML dependency evidence")
            reports.append(
                {
                    "path": row["remote_path"],
                    "source_version": row["source_version"],
                    "input_bytes": row["size_bytes"],
                    "input_rows": provenance["source_rows"],
                    "output_rows": metadata.num_rows,
                    "output_bytes": row["output_bytes"],
                    "row_groups": metadata.num_row_groups,
                    "processing_seconds": row["processing_seconds"],
                    "statuses_by_identity": status,
                    "dependencies_by_category": categories,
                    "explicitly_unusable_rows": row["failed_rows"],
                    "omitted_rows": 0,
                }
            )
    totals = {
        key: sum(r[key] for r in reports)
        for key in (
            "input_bytes",
            "input_rows",
            "output_rows",
            "output_bytes",
            "processing_seconds",
            "explicitly_unusable_rows",
        )
    }
    validation = json.loads(
        (root / "measurements" / "toml-ingest.json").read_text(encoding="utf-8")
    )
    return {
        **totals,
        "bucket": plan["bucket"],
        "reconciled": True,
        "shards": reports,
        "profile": validation,
        "parse_rows_per_second": totals["input_rows"] / totals["processing_seconds"],
        "estimated_output_bytes_38": int(
            plan["total_source_bytes"] * totals["output_bytes"] / totals["input_bytes"]
        ),
    }


def _require_cgroup_limit() -> None:
    group = next(
        (
            line.removeprefix("0::").strip().lstrip("/")
            for line in Path("/proc/self/cgroup").read_text().splitlines()
            if line.startswith("0::")
        ),
        "",
    )
    path = Path("/sys/fs/cgroup") / group
    for directory in (path, *path.parents):
        if directory == Path("/sys/fs"):
            break
        limit = directory / "memory.max"
        if limit.exists():
            value = limit.read_text().strip()
            if value.isdecimal() and int(value) <= 28 * GIB:
                return
    raise RuntimeError(
        "Start this operation in a cgroup with MemoryMax <= 28 GiB (see README)"
    )


def _status(config: Config, root: Path) -> dict:
    snapshot = State.snapshot(config)
    rows, workflow = snapshot["rows"], snapshot["workflow"]
    failures = [r for r in rows if r["status"] == "FAILED"]
    waiting = [
        r
        for r in failures
        if r["next_retry_at"] is not None and not r["retry_exhausted"]
    ]
    checkpoints = workflow.get("checkpoints", {})
    labels = [f"{language.lower()}-{target:03d}" for language, target in CHECKPOINTS]
    result = {
        "by_language": {
            language: counts([r for r in rows if r["language"] == language])
            for language in config.dataset.languages
        },
        "status": workflow.get("status", "not_started"),
        "workers": workflow.get("workers") or config.processing.workers,
        "pause_reason": workflow.get("pause_reason"),
        "checkpoints": checkpoints,
        "last_completed_checkpoint": next(
            (
                label
                for label in reversed(labels)
                if checkpoints.get(label) == "complete"
            ),
            None,
        ),
        "next_retry_at": min((r["next_retry_at"] for r in waiting), default=None),
        "waiting_retries": [
            {"path": r["remote_path"], "next_retry_at": r["next_retry_at"]}
            for r in waiting
        ],
        "recent_failures": [
            {
                k: r[k]
                for k in (
                    "remote_path",
                    "failure_kind",
                    "error",
                    "failure_details",
                    "automatic_attempts",
                    "last_attempt_at",
                    "next_retry_at",
                    "retry_exhausted",
                )
            }
            for r in sorted(
                failures, key=lambda r: r["last_attempt_at"] or 0, reverse=True
            )[:20]
        ],
        "available_free_bytes": shutil.disk_usage(root).free,
        "disk_budget": workflow.get("disk_budget"),
        "final": workflow.get("final"),
        "recent_events": workflow.get("events", [])[-10:],
    }
    for label, name in (
        ("throughput", "ingest-live.json"),
        ("resources", "resources-live.json"),
        ("last_measurement", "last-ingest.json"),
    ):
        try:
            sample = json.loads(
                (root / "measurements" / name).read_text(encoding="utf-8")
            )
        except FileNotFoundError:
            continue
        if label == "last_measurement" or (
            workflow.get("status") == "running"
            and sample.get("attempt_id") == workflow.get("attempt_id")
        ):
            result[label] = sample
    return result


def _service_exit(config: Config) -> None:
    reason = os.environ.get("SERVICE_RESULT")
    if (
        not reason
        or reason == "success"
        or (
            reason != "oom-kill" and os.environ.get("EXIT_STATUS") in {"20", "21", "22"}
        )
    ):
        return
    if not config.storage.state_db.is_file():
        return
    with State(config) as state:
        workflow = state.workflow()
        if workflow.get("pause_reason"):
            return
        if reason == "oom-kill":
            incident = (
                workflow.get("attempt_id")
                or os.environ.get("INVOCATION_ID")
                or uuid4().hex
            )
            memory_guard(state, config, incident, "systemd reported a cgroup OOM")
            return
        now = time.time()
        recent = [
            stamp for stamp in workflow.get("crashes", []) if stamp >= now - 1800
        ][-2:]
        state.set_workflow(status="crashed", crashes=[*recent, now])
        event(
            state,
            config,
            "unexpected_service_failure",
            notify=len(recent) >= 2,
            reason=reason,
            exit_status=os.environ.get("EXIT_STATUS"),
        )


def _clear_pause(config: Config) -> None:
    with State(config) as state:
        if not state.workflow().get("pause_reason"):
            raise ValueError("Ingestion is not paused")
        for row in state.status():
            if row["status"] == "FAILED" and row["failure_kind"] in GLOBAL_FAILURES:
                state.retry(row["artifact_key"])
        state.set_workflow(
            status="stopped", pause_reason=None, adapted=False, workers=None
        )
        event(state, config, "pause_cleared")


def main() -> None:
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--config", type=Path, required=True)
    cli.add_argument("--set", action="append", default=[])
    cli.add_argument("--memory-gib", type=int, default=26)
    commands = cli.add_subparsers(dest="command", required=True)
    commands.add_parser("validate-toml")
    production = commands.add_parser("ingest")
    production.add_argument("--toml-measurements", type=Path, required=True)
    production.add_argument("--budget-only", action="store_true")
    commands.add_parser(
        "status", help="Read production progress while ingestion is running"
    )
    pause_command = commands.add_parser(
        "pause", help="Persist an operator pause after stopping the unit"
    )
    pause_command.add_argument("reason", nargs="?", default="Paused by operator")
    commands.add_parser(
        "clear-pause", help="Clear an intentional pause after resolving its cause"
    )
    commands.add_parser("service-exit")
    step = commands.add_parser("_ingest-step")
    step.add_argument("--workers", type=int, required=True)
    step.add_argument("--token", required=True)
    step.add_argument("--lock-fd", type=int, required=True)
    step.add_argument("keys", nargs="+")
    reports = commands.add_parser("reports")
    reports.add_argument(
        "--mode", choices=("core", "extended", "diagnostic"), required=True
    )
    args = cli.parse_args()
    if args.memory_gib <= 0:
        cli.error("--memory-gib must be positive")
    try:
        if args.command in {"validate-toml", "reports"} or (
            args.command == "ingest" and not args.budget_only
        ):
            _require_cgroup_limit()
        config = load_config(args.config, args.set)
        root = _root(config)
        if args.command == "_ingest-step":
            _step(config, root, args)
            return
        if args.command == "status":
            print(json.dumps(_status(config, root), indent=2))
            return
        if args.command == "service-exit":
            _service_exit(config)
            return
        if args.command == "pause":
            with State(config) as state:
                pause(state, config, args.reason)
            return
        if args.command == "clear-pause":
            _clear_pause(config)
            return
        with (root / ".workflow.lock").open("a") as lock:
            flock(lock, LOCK_EX | LOCK_NB)
            if args.command == "validate-toml":
                _toml_validation(config, root, args)
            elif args.command == "reports":
                command = (
                    ["audit"]
                    if args.mode == "diagnostic"
                    else ["aggregate", "--mode", args.mode]
                )
                report = _supervise(
                    config, root, args, command, f"{args.mode}-reports.json"
                )
                print(json.dumps(report, indent=2))
                if report["returncode"] or report["blocked"]:
                    raise RuntimeError(
                        f"{args.mode} reports not published: {report['blocked'] or report['returncode']}"
                    )
            else:
                cli.exit(_production(config, root, args))
    except (OSError, RuntimeError, ValueError) as exc:
        code = (
            Exit.PAUSED
            if isinstance(
                exc, (StateLocked, BlockingIOError, FileNotFoundError, ValueError)
            )
            else Exit.UNEXPECTED
        )
        cli.exit(code, f"{exc}\n")


if __name__ == "__main__":
    main()
