"""Bounded measurements for individual stages of a controlled study."""

import argparse
import json
import os
import resource
import shutil
import signal
import statistics
import subprocess
from itertools import groupby
from pathlib import Path
from time import monotonic

import psutil

_GIB = 1024**3


def disk_bytes(directory: Path) -> int:
    """Allocated blocks for one study, counting hard-linked payloads once."""
    total = 0
    linked = set()
    for path, _, files in os.walk(directory):
        for file in files:
            try:
                info = (Path(path) / file).lstat()
            except FileNotFoundError:
                continue
            if info.st_nlink > 1:
                identity = info.st_dev, info.st_ino
                if identity in linked:
                    continue
                linked.add(identity)
            total += info.st_blocks * 512
    return total


def _memory(process: psutil.Process) -> tuple[int, int, int, int]:
    total_pss = total_rss = worker_rss = workers = 0
    try:
        children = process.children(recursive=True)
    except psutil.NoSuchProcess:
        return 0, 0, 0, 0
    for child in (process, *children):
        try:
            usage = child.memory_full_info()
            total_pss += getattr(usage, "pss", usage.rss)
            total_rss += usage.rss
            if "multiprocessing.spawn" in " ".join(child.cmdline()):
                worker_rss = max(worker_rss, usage.rss)
                workers += 1
        except psutil.NoSuchProcess:
            continue
    return total_pss, total_rss, worker_rss, workers


def _stop(process: subprocess.Popen) -> None:
    if process.poll() is None:
        os.killpg(process.pid, signal.SIGTERM)
        try:
            process.wait(timeout=8)
        except subprocess.TimeoutExpired:
            os.killpg(process.pid, signal.SIGKILL)
            process.wait()


def profile(
    study: Path,
    command: list[str],
    disk_limit: int,
    memory_limit: int,
    disk_reserve: int,
) -> dict:
    study.mkdir(parents=True, exist_ok=True)
    initial = disk_bytes(study)
    if initial > disk_limit or shutil.disk_usage(study).free < disk_reserve:
        raise RuntimeError("Not enough disk headroom to start the stage")
    stats = dict.fromkeys(
        (
            "peak_pss_bytes",
            "peak_rss_sum_bytes",
            "peak_worker_rss_bytes",
            "peak_workers",
            "peak_cache_bytes",
            "peak_results_bytes",
            "peak_spill_bytes",
            "peak_report_bytes",
        ),
        0,
    )
    stats["peak_study_bytes"] = initial
    start = monotonic()
    process = subprocess.Popen(command, start_new_session=True)
    try:
        measured = psutil.Process(process.pid)
    except psutil.NoSuchProcess:
        measured = None
    blocked = None
    finished = False
    try:
        while True:
            pss, rss, worker, count = (
                _memory(measured)
                if measured is not None and not finished
                else (0, 0, 0, 0)
            )
            for key, value in zip(
                tuple(stats)[:4], (pss, rss, worker, count), strict=True
            ):
                stats[key] = max(stats[key], value)
            for label, folder in (
                ("cache", "cache"),
                ("results", "results"),
                ("spill", "tmp"),
                ("report", "analytics"),
            ):
                key = f"peak_{label}_bytes"
                stats[key] = max(stats[key], disk_bytes(study / folder))
            used = disk_bytes(study)
            stats["peak_study_bytes"] = max(stats["peak_study_bytes"], used)
            if used > disk_limit or shutil.disk_usage(study).free < disk_reserve:
                blocked = "disk budget or host reserve reached"
            elif pss > memory_limit:
                blocked = "process-tree memory budget reached"
            if blocked:
                _stop(process)
                break
            if finished:
                break
            try:
                process.wait(timeout=0.6)
            except subprocess.TimeoutExpired:
                continue
            # Measure the final files once more after the child exits.
            finished = True
    finally:
        _stop(process)
    return {
        **stats,
        "initial_study_bytes": initial,
        "final_study_bytes": disk_bytes(study),
        "seconds": monotonic() - start,
        "returncode": process.returncode,
        "blocked": blocked,
    }


def _ranks(counts: dict[str, int], keys: set[str]) -> dict[str, float]:
    result = {}
    index = 1
    for _, group in groupby(
        sorted(keys, key=counts.__getitem__), key=counts.__getitem__
    ):
        tie = list(group)
        rank = index + (len(tie) - 1) / 2
        result.update(dict.fromkeys(tie, rank))
        index += len(tie)
    return result


def compare(left: dict[str, int], right: dict[str, int]) -> dict:
    shared = left.keys() & right.keys()
    a, b = _ranks(left, shared), _ranks(right, shared)
    rho = (
        statistics.correlation(list(a.values()), [b[p] for p in a])
        if len(set(a.values())) > 1 and len(set(b.values())) > 1
        else None
    )
    result = {"shared_packages": len(shared), "spearman_shared": rho}
    for cutoff in (20, 100):
        # Stable lexical tie-break at the requested cutoff; Spearman uses average ties.
        x = sorted(left, key=lambda p: (-left[p], p))[:cutoff]
        y = sorted(right, key=lambda p: (-right[p], p))[:cutoff]
        result[f"top_{cutoff}_overlap"] = len(set(x) & set(y))
        result[f"top_{cutoff}_sizes"] = [len(x), len(y)]
    return result


def _read_report(
    directory: Path, name: str
) -> tuple[dict[str, int], dict[str, float | None]]:
    import duckdb

    from analyzer.analytics.generation import report_directory

    path = report_directory(directory) / f"{name}.parquet"
    with duckdb.connect(config={"threads": "2"}) as db:
        rows = db.execute(
            """SELECT package, repository_count,
                            100.0 * repository_count / nullif(eligible_repository_count, 0)
                            FROM read_parquet(?)""",
            [str(path)],
        ).fetchall()
    return (
        {name: count for name, count, _ in rows},
        {name: pct for name, _, pct in rows},
    )


def main() -> None:
    cli = argparse.ArgumentParser(description=__doc__)
    sub = cli.add_subparsers(dest="action", required=True)
    compact = sub.add_parser("compact")
    compact.add_argument("source", type=Path)
    compact.add_argument("output", type=Path)
    compact.add_argument("--rows", type=int, default=32_768)
    compact.add_argument("--bytes", type=int, default=64 * 1024**2)
    measure = sub.add_parser("profile")
    measure.add_argument("--study", type=Path, required=True)
    measure.add_argument("--output", type=Path, required=True)
    measure.add_argument("--disk-gib", type=int, default=40)
    measure.add_argument("--memory-gib", type=int, default=27)
    measure.add_argument("--reserve-gib", type=int, default=15)
    measure.add_argument("command", nargs=argparse.REMAINDER)
    comparison = sub.add_parser("compare")
    comparison.add_argument("left", type=Path)
    comparison.add_argument("right", type=Path)
    comparison.add_argument(
        "--report",
        choices=(
            "top_third_party",
            "top_third_party_heuristic",
            "top_third_party_declared",
        ),
        default="top_third_party",
    )
    args = cli.parse_args()
    if args.action == "compact":
        from analyzer.storage.parquet import compact_file

        result = compact_file(
            args.source,
            args.output,
            row_group_rows=args.rows,
            row_group_bytes=args.bytes,
        )
        result["peak_rss_bytes"] = (
            resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024
        )
        result["temporary_output_allocated_bytes"] = args.output.stat().st_blocks * 512
    elif args.action == "profile":
        command = args.command[1:] if args.command[:1] == ["--"] else args.command
        if not command or min(args.disk_gib, args.memory_gib, args.reserve_gib) <= 0:
            cli.error("profile requires positive budgets and a command after --")
        result = profile(
            args.study,
            command,
            args.disk_gib * _GIB,
            args.memory_gib * _GIB,
            args.reserve_gib * _GIB,
        )
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
        print(json.dumps(result, sort_keys=True), flush=True)
        raise SystemExit(1 if result["returncode"] or result["blocked"] else 0)
    else:
        left, lp = _read_report(args.left, args.report)
        right, rp = _read_report(args.right, args.report)
        result = compare(left, right)
        leaders = set(sorted(left, key=lambda p: (-left[p], p))[:20]) | set(
            sorted(right, key=lambda p: (-right[p], p))[:20]
        )
        result["prevalence_pct"] = {
            p: {"left": lp.get(p), "right": rp.get(p)} for p in sorted(leaders)
        }
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
