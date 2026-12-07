"""Prepare or resume production ingestion; validate exactly three TOML sources."""

from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import sys
from collections import Counter
from dataclasses import asdict
from fcntl import LOCK_EX, LOCK_NB, flock
from pathlib import Path
from tempfile import NamedTemporaryFile

import duckdb
import pyarrow.parquet as pq

from analyzer.config import Config, load_config
from analyzer.dataset.discovery import discover
from analyzer.models import Shard
from analyzer.storage.recovery import reconcile
from analyzer.storage.state import State
from analyzer.validation import disk_bytes, profile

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
        ratio = max(
            base_ratio,
            sum(r["output_bytes"] for r in observed) / observed_size
            if observed_size
            else 0,
        )
        pending = sum(
            r["size_bytes"]
            for r in rows
            if r["language"] == language and r["status"] != "COMPLETED"
        )
        remaining[language] = int(pending * ratio * ESTIMATE_MARGIN)
    new_output = sum(remaining.values())
    existing_results = disk_bytes(config.storage.output_dir)
    analytics_bytes = disk_bytes(config.storage.analytics_dir)
    # A source transfer and analytics aren't run together. Reserve the larger
    # scratch allowance, including the report space still available on disk.
    report_budget = REPORT_DISK_SETS * config.analytics.max_report_bytes
    report_headroom = max(0, report_budget - analytics_bytes)
    temp = _temp_bytes(config.analytics.max_temp_directory_size)
    scratch = max(config.download.max_cache_bytes, temp + report_headroom)
    free = shutil.disk_usage(root).free
    reserve = config.storage.min_free_bytes
    required = new_output + scratch + reserve
    return {
        "remaining_output_bytes": remaining,
        "existing_result_bytes": existing_results,
        "required_free_bytes": required,
        "available_free_bytes": free,
        "min_free_bytes": reserve,
        "source_cache_limit_bytes": config.download.max_cache_bytes,
        "output_limit_bytes": config.storage.max_output_bytes,
        "report_limit_bytes": report_budget,
        "temp_limit_bytes": temp,
        "passes": free >= required
        and existing_results + new_output <= config.storage.max_output_bytes,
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
    if (
        manifest["bucket"] != config.dataset.bucket
        or manifest["local_mirror"] is not None
    ):
        raise RuntimeError("Production requires the frozen remote dataset inventory")
    ref = {
        (s["shard_id"], s["source_version"], s["remote_path"], s["size_bytes"])
        for s in manifest["shards"]
    }
    current = {
        (r["shard_id"], r["source_version"], r["remote_path"], r["size_bytes"])
        for r in rows
    }
    if (
        ref != current
        or Counter(r["language"] for r in rows) != EXPECTED
        or not all(r["source_version"] for r in rows)
    ):
        raise RuntimeError(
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


def _production(config: Config, root: Path, args: argparse.Namespace) -> None:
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
    rows = _verified_rows(config)
    _check_production_inventory(config, rows)
    budget = disk_budget(config, root, rows, ratio)
    print(json.dumps(budget, indent=2), flush=True)
    _save(root / "measurements" / "disk-budget.json", budget)
    if not budget["passes"]:
        raise RuntimeError(
            "Production disk budget does not fit; free space or adjust the configured output budget, then resume"
        )
    if args.budget_only:
        return
    for language, target in CHECKPOINTS:
        matching = [r for r in rows if r["language"] == language]
        done = sum(r["status"] == "COMPLETED" for r in matching)
        if done >= target:
            continue
        if any(r["status"] == "FAILED" for r in matching):
            raise RuntimeError(
                f"Failed {language} shards: inspect analyzer status and use retry-failed before resuming production"
            )
        label = f"{language.lower()}-{target:03d}"
        measured = _supervise(
            config,
            root,
            args,
            ["resume", "--language", language, "--limit-shards", str(target - done)],
            f"{label}-ingest.json",
        )
        if measured["returncode"] or measured["blocked"]:
            raise RuntimeError(
                f"Ingestion paused at {label}: {measured['blocked'] or 'see analyzer status'}"
            )
        old_rows = sum(
            r["processed_rows"] for r in matching if r["status"] == "COMPLETED"
        )
        rows = _verified_rows(config)
        _check_production_inventory(config, rows)
        new = [
            r for r in rows if r["language"] == language and r["status"] == "COMPLETED"
        ]
        if len(new) != target:
            raise RuntimeError(
                f"Checkpoint {label}: expected {target} completed shards, found {len(new)}"
            )
        budget = disk_budget(config, root, rows, ratio)
        result = {
            "shards": target,
            "language": language,
            "rows": sum(r["processed_rows"] for r in new),
            "ingestion": measured,
            "disk_budget": budget,
        }
        result["new_rows_per_second"] = (result["rows"] - old_rows) / measured[
            "seconds"
        ]
        _save(root / "measurements" / f"{label}-checkpoint.json", result)
        print(
            f"CHECKPOINT {label}: {result['new_rows_per_second']:.1f} rows/s",
            flush=True,
        )
        if not budget["passes"]:
            raise RuntimeError(
                "Remaining output and scratch no longer fit; free space and resume"
            )
        if args.core_at_checkpoints:
            try:
                core = _supervise(
                    config,
                    root,
                    args,
                    ["aggregate", "--mode", "core"],
                    f"{label}-core.json",
                )
                if core["returncode"] or core["blocked"]:
                    print(
                        f"Core analytics skipped/failed at {label}: {core['blocked'] or core['returncode']}; ingestion continues",
                        file=sys.stderr,
                    )
            except (OSError, RuntimeError) as exc:
                print(
                    f"Core analytics unavailable at {label}: {exc}; ingestion continues",
                    file=sys.stderr,
                )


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
    production.add_argument("--core-at-checkpoints", action="store_true")
    reports = commands.add_parser("reports")
    reports.add_argument(
        "--mode", choices=("core", "extended", "diagnostic"), required=True
    )
    args = cli.parse_args()
    if args.memory_gib <= 0:
        cli.error("--memory-gib must be positive")
    try:
        if args.command != "ingest" or not args.budget_only:
            _require_cgroup_limit()
        config = load_config(args.config, args.set)
        root = _root(config)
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
                _production(config, root, args)
    except (OSError, RuntimeError, ValueError) as exc:
        cli.exit(1, f"{exc}\n")


if __name__ == "__main__":
    main()
