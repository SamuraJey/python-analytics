"""Run only the four versioned checkpoints from a frozen 20-shard plan."""

import argparse
import json
import os
import sys
from pathlib import Path

from analyzer.analytics.audit import read_plan
from analyzer.config import load_config
from analyzer.storage.state import State
from analyzer.validation import profile

_GIB = 1024**3


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--study", required=True, type=Path)
    parser.add_argument("--plan", required=True, type=Path)
    parser.add_argument("--until", type=int, choices=(1, 5, 10, 20), default=20)
    parser.add_argument("--disk-gib", type=int, default=40)
    parser.add_argument("--memory-gib", type=int, default=26)
    parser.add_argument("--reserve-gib", type=int, default=15)
    parser.add_argument("--workers", type=int, default=24)
    parser.add_argument("--analytics-threads", type=int, default=6)
    args = parser.parse_args()
    if (
        min(
            args.disk_gib,
            args.memory_gib,
            args.reserve_gib,
            args.workers,
            args.analytics_threads,
        )
        < 1
    ):
        parser.error("budgets and worker counts must be positive")
    study = args.study.resolve()
    study.mkdir(parents=True, exist_ok=True)
    config_path = study / "config.toml"
    storage = {
        "cache_dir": study / "cache",
        "output_dir": study / "results",
        "state_db": study / "state.sqlite",
        "analytics_dir": study / "analytics",
        "manifest_path": study / "dataset_manifest.json",
    }
    storage_text = "\n".join(
        f"{key} = {json.dumps(str(path))}" for key, path in storage.items()
    )
    cfg = (
        '[dataset]\nlanguages = ["Python"]\n'
        f"[processing]\nworkers = {args.workers}\n"
        f"[storage]\n{storage_text}\n"
        f"[analytics]\nthreads = {args.analytics_threads}\nrepo_groups = 1\n"
        f"temp_directory = {json.dumps(str(study / 'tmp'))}\n"
        'memory_limit = "14GB"\nmax_temp_directory_size = "10GB"\n'
    )
    if config_path.exists():
        if config_path.read_text(encoding="utf-8") != cfg:
            parser.error(
                "study configuration differs; use the same settings or a fresh study"
            )
    else:
        with config_path.open("x", encoding="utf-8") as stream:
            stream.write(cfg)
    config = load_config(config_path, [])
    plan = read_plan(config, args.plan)
    checkpoints = [1, 5, 10, 20]
    identities = {(row["shard_id"], row["source_version"]) for row in plan["shards"]}
    if (
        plan["seed"] != 42
        or plan["checkpoints"] != checkpoints
        or len(plan["shards"]) != 20
        or len(identities) != 20
        or any(row["language"] != "Python" for row in plan["shards"])
    ):
        parser.error(
            "the experiment requires the frozen seed-42 plan of 20 distinct Python shards"
        )
    copied_plan = study / "plan.json"
    frozen = args.plan.read_bytes()
    if copied_plan.exists():
        if copied_plan.read_bytes() != frozen:
            parser.error("study already uses a different plan")
    else:
        copied_plan.write_bytes(frozen)
    analyzer = [sys.executable, "-m", "analyzer.cli", "--config", str(config_path)]
    budgets = (args.disk_gib * _GIB, args.memory_gib * _GIB, args.reserve_gib * _GIB)
    measurements = study / "measurements"
    measurements.mkdir(exist_ok=True)
    for stage in checkpoints[: checkpoints.index(args.until) + 1]:
        done = measurements / f"{stage:02d}-done.json"
        if done.exists():
            continue
        print(f"CHECKPOINT {stage}", flush=True)
        groups = {1: 1, 5: 2, 10: 4, 20: 8}[stage]
        jobs = {
            "register": ["audit-stage", str(copied_plan), "--checkpoint", str(stage)],
            "parse": ["run", "--language", "Python", "--limit-shards", str(stage)],
            "aggregate": ["--set", f"analytics.repo_groups={groups}", "aggregate"],
            "audit": ["audit", "--inventory", str(copied_plan)],
        }
        for name, command in jobs.items():
            if name == "parse":
                with State(config) as state:
                    failed = any(row["status"] == "FAILED" for row in state.status())
                if failed:
                    output = measurements / f"{stage:02d}-retry-{os.getpid()}.json"
                    retried = profile(
                        study,
                        [
                            *analyzer,
                            "retry-failed",
                            "--language",
                            "Python",
                            "--limit-shards",
                            str(stage),
                        ],
                        *budgets,
                    )
                    output.write_text(
                        json.dumps(retried, indent=2) + "\n", encoding="utf-8"
                    )
                    print(
                        f"MEASURE {stage} retry {json.dumps(retried, sort_keys=True)}",
                        flush=True,
                    )
                    if retried["blocked"] or retried["returncode"]:
                        raise SystemExit(1)
            measure = profile(study, [*analyzer, *command], *budgets)
            output = measurements / f"{stage:02d}-{name}.json"
            if output.exists():
                output.rename(
                    output.with_name(f"{output.stem}-previous-{os.getpid()}.json")
                )
            output.write_text(json.dumps(measure, indent=2) + "\n", encoding="utf-8")
            print(
                f"MEASURE {stage} {name} {json.dumps(measure, sort_keys=True)}",
                flush=True,
            )
            if measure["blocked"] or measure["returncode"]:
                raise SystemExit(1)
            if name == "parse":
                with State(config) as state:
                    registered = state.status()
                    if len(registered) != stage or any(
                        row["status"] != "COMPLETED" for row in registered
                    ):
                        raise RuntimeError("Not all shards in the checkpoint completed")
        from analyzer.analytics.generation import report_directory

        generation = report_directory(config.storage.analytics_dir)
        temporary = done.with_suffix(".tmp")
        temporary.write_text(
            json.dumps({"generation": generation.name}) + "\n", encoding="utf-8"
        )
        temporary.replace(done)
        print(f"DONE {stage} {generation.name}", flush=True)


if __name__ == "__main__":
    main()
