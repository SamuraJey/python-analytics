"""Compare cumulative checkpoints and disjoint blocks of their completed shards."""

import argparse
import json
from itertools import pairwise
from pathlib import Path

from analyzer.analytics._database import (
    database,
    parquet_source,
    select_repo_group,
    sql_string,
)
from analyzer.analytics.aggregation import _load_resolution_evidence
from analyzer.analytics.queries import GROUP_INPUTS, GROUP_TABLES
from analyzer.config import load_config
from analyzer.storage.state import State
from analyzer.validation import compare

_PACKAGES = (
    "django",
    "numpy",
    "typing-extensions",
    "pytest",
    "requests",
    "fastapi",
    "pydantic",
)


def counts_from_rows(records: list[tuple]) -> tuple[int, dict[str, int]]:
    repositories = next(count for package, count in records if package is None)
    return repositories, {
        package: count for package, count in records if package is not None
    }


def _snapshot(directory: Path) -> tuple[int, dict[str, int]]:
    import duckdb

    with duckdb.connect(config={"threads": "2"}) as db:
        rows = db.execute(f"""
            SELECT package, repository_count FROM read_parquet({sql_string(directory / "top_third_party.parquet")})
            UNION ALL
            SELECT NULL, count FROM read_parquet({sql_string(directory / "coverage.parquet")})
            WHERE section = 'repositories' AND status = 'python_eligible'
        """).fetchall()
    return counts_from_rows(rows)


def _subset(config, records: list[dict]) -> tuple[int, dict[str, int]]:
    groups = max(config.analytics.repo_groups, (len(records) + 2) // 3)
    paths = {
        "python": [Path(row["output_path"]) for row in records],
        "manifests": [Path(row["manifest_path"]) for row in records],
    }
    with database(config) as db:
        db.execute("SET preserve_insertion_order = false")
        for kind, files in paths.items():
            parquet_source(db, kind, files)
        _load_resolution_evidence(db)
        db.execute("CREATE TEMP TABLE counts(package VARCHAR, n BIGINT)")
        for group in range(groups):
            select_repo_group(db, group, groups)
            for view, sql in GROUP_INPUTS.items():
                db.execute(f"CREATE TEMP VIEW {view} AS {sql.format(sample_join='')}")
            # The resolver only needs the root and its relative flag, not symbol pairs.
            db.execute("""CREATE TEMP TABLE repo_imports AS
                SELECT DISTINCT repo_id, item.root_module AS root_module, item.is_relative AS is_relative
                FROM (SELECT repo_id, unnest(imports) AS item FROM repo_python
                      WHERE parse_status IN ('success', 'partial'))
                WHERE nullif(item.root_module, '') IS NOT NULL""")
            for name in ("repo_dependencies", "repo_resolution", "repo_packages"):
                db.execute(f"CREATE TEMP TABLE {name} AS {GROUP_TABLES[name]}")
            db.execute("""INSERT INTO counts
                SELECT package, count(*) FROM repo_packages GROUP BY package
                UNION ALL
                SELECT NULL, count(DISTINCT repo_id) FROM repo_python WHERE parse_status IN ('success', 'partial')""")
            for name in (
                "repo_packages",
                "repo_resolution",
                "repo_dependencies",
                "repo_imports",
            ):
                db.execute(f"DROP TABLE {name}")
            for view in GROUP_INPUTS:
                db.execute(f"DROP VIEW {view}")
        return counts_from_rows(
            db.execute(
                "SELECT package, sum(n)::BIGINT FROM counts GROUP BY package"
            ).fetchall()
        )


def comparison(left, right) -> dict:
    left_total, a = left
    right_total, b = right
    return {
        **compare(a, b),
        "left_eligible": left_total,
        "right_eligible": right_total,
        "prevalence_pct": {
            p: [
                100 * a[p] / left_total if p in a else None,
                100 * b[p] / right_total if p in b else None,
            ]
            for p in _PACKAGES
        },
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("study", type=Path)
    parser.add_argument("--disjoint", type=int, choices=(5, 10))
    args = parser.parse_args()
    study = args.study
    config = load_config(study / "config.toml", [])
    checkpoints = {}
    for marker in sorted((study / "measurements").glob("*-done.json")):
        size = int(marker.name.split("-", 1)[0])
        generation = json.loads(marker.read_text(encoding="utf-8"))["generation"]
        checkpoints[size] = _snapshot(
            config.storage.analytics_dir / "generations" / generation
        )
    stages = list(checkpoints)
    result = {
        "cumulative": {
            f"{x}_vs_{y}": comparison(checkpoints[x], checkpoints[y])
            for x, y in pairwise(stages)
        },
        "checkpoints": {
            stage: {
                "eligible_repositories": snapshot[0],
                "package_count": len(snapshot[1]),
            }
            for stage, snapshot in checkpoints.items()
        },
    }
    if (n := args.disjoint) is not None:
        if n not in checkpoints or 2 * n not in checkpoints:
            parser.error(
                f"complete checkpoints {n} and {2 * n} before comparing disjoint blocks"
            )
        plan = json.loads((study / "plan.json").read_text(encoding="utf-8"))
        selected = {row["shard_id"] for row in plan["shards"][n : 2 * n]}
        with State(config) as state:
            state.completed_outputs()  # Enforce compatibility before borrowing files.
            subset = [
                row
                for row in state.status()
                if row["shard_id"] in selected and row["status"] == "COMPLETED"
            ]
            if len(subset) != n:
                raise RuntimeError("Disjoint block is not fully processed")
            second = _subset(config, subset)
        result["disjoint"] = {
            f"1–{n} vs {n + 1}–{2 * n}": comparison(checkpoints[n], second)
        }
        result["qualification"] = (
            "Shard blocks are disjoint; repository IDs may overlap between blocks."
        )
    print(json.dumps(result, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
