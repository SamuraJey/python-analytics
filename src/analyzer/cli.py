import json
import os
import sqlite3
from dataclasses import asdict
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import Annotated, Literal

import psutil
import typer
from duckdb import Error as DuckDBError
from pydantic import ValidationError
from rich.console import Console
from rich.table import Table

from analyzer import analytics
from analyzer.analytics.audit import audit as run_audit
from analyzer.analytics.audit import create_plan, register_stage
from analyzer.analytics.generation import report_directory
from analyzer.benchmark import benchmark as worker_benchmark
from analyzer.benchmark import cleanup_scratch
from analyzer.config import Config, Language, load_config
from analyzer.dataset.discovery import discover
from analyzer.models import Shard
from analyzer.monitoring import Dashboard, bytes_label
from analyzer.pipeline.orchestrator import run as process_shards
from analyzer.storage.recovery import cleanup as clean_cache
from analyzer.storage.recovery import reconcile
from analyzer.storage.state import State

app = typer.Typer(no_args_is_help=True, pretty_exceptions_show_locals=False)
dataset_app = typer.Typer(no_args_is_help=True)
app.add_typer(
    dataset_app, name="dataset", help="Inspect the registered dataset snapshot."
)
console = Console()
errors = Console(stderr=True)
ShardLimit = Annotated[
    int | None,
    typer.Option(min=1, help="Maximum input shards this invocation may process."),
]
Workers = Annotated[
    int | None, typer.Option(min=1, help="Override the number of parser processes.")
]
OutputFormat = Literal["csv", "json", "parquet"]
ReportMode = Literal["core", "extended"]


@app.callback()
def configure(
    ctx: typer.Context,
    config: Annotated[
        Path | None, typer.Option(help="Read settings from this TOML file.")
    ] = None,
    overrides: Annotated[
        list[str] | None,
        typer.Option("--set", help="Override SECTION.FIELD=VALUE (repeatable)."),
    ] = None,
) -> None:
    """Analyze Python imports and dependencies by unique repository."""
    try:
        ctx.obj = load_config(config, overrides or [])
    except ValidationError as exc:
        summary = "; ".join(
            ".".join(map(str, item["loc"])) + ": " + item["msg"]
            for item in exc.errors()
        )
        raise typer.BadParameter(summary, param_hint="--config / --set") from None
    except (OSError, TypeError, ValueError) as exc:
        raise typer.BadParameter(str(exc), param_hint="--config / --set") from None


def publish_manifest(config: Config, shards: list[Shard]) -> None:
    path = config.storage.manifest_path
    path.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(
        mode="w", encoding="utf-8", dir=path.parent, delete=False
    ) as file:
        temporary = Path(file.name)
        try:
            json.dump(
                {
                    "bucket": config.dataset.bucket,
                    "local_mirror": str(config.dataset.local_dir)
                    if config.dataset.local_dir
                    else None,
                    "shards": [asdict(shard) for shard in shards],
                },
                file,
                indent=2,
            )
            file.write("\n")
            file.flush()
            os.fsync(file.fileno())
            temporary.replace(path)
        finally:
            temporary.unlink(missing_ok=True)


def shard_inventory(shards: list[Shard]) -> None:
    table = Table(title="Registered dataset snapshot")
    for name in ("Language", "Shards", "Source bytes"):
        table.add_column(name, justify="left" if name == "Language" else "right")
    languages = sorted({shard.language for shard in shards})
    for language in languages:
        sizes = [shard.size_bytes for shard in shards if shard.language == language]
        table.add_row(language, f"{len(sizes):,}", f"{sum(sizes):,}")
    console.print(table)


@app.command()
def init(ctx: typer.Context) -> None:
    """Discover selected partitions and reconcile the local checkpoint."""
    config: Config = ctx.obj
    with State(config) as state:
        cleanup_scratch(config)
        shards = discover(config)
        if not shards:
            raise RuntimeError("No Parquet shards found in the configured partitions")
        state.register(shards, config.dataset.languages)
        reconcile(config, state)
        inventory = state.list_shards()
        publish_manifest(config, inventory)
    shard_inventory(inventory)


@dataset_app.command()
def info(ctx: typer.Context) -> None:
    """List registered shard counts and source sizes without downloading."""
    with State(ctx.obj) as state:
        shards = state.list_shards()
    if not shards:
        raise RuntimeError("No registered shards; run analyzer init")
    shard_inventory(shards)


def execute(
    config: Config,
    language: Language | None,
    limit: int | None,
    workers: int | None,
    *,
    retry: bool = False,
) -> None:
    if workers is not None:
        config = config.model_copy(
            update={
                "processing": config.processing.model_copy(update={"workers": workers})
            }
        )
    selected = [language] if language else config.dataset.languages
    with State(config) as state:
        cleanup_scratch(config)
        if not any(shard.language in selected for shard in state.list_shards()):
            raise RuntimeError(
                "No registered shards for the selected languages; run analyzer init"
            )
        with Dashboard(console, config.download.max_cache_bytes) as dashboard:
            stats = process_shards(
                config,
                state,
                languages=selected,
                limit=limit,
                retry_failed=retry,
                progress=dashboard.update,
            )
    console.print(
        f"{stats.completed} shards completed, {stats.failed} failed; "
        f"{stats.rows:,} files ({stats.partial_rows:,} partial, {stats.failed_rows:,} errors/skips) in {stats.elapsed:.2f}s; "
        f"{bytes_label(stats.output_bytes)} written"
    )
    if stats.blocked:
        errors.print(
            f"Ingestion paused: {stats.blocked_reason or 'source cache or free disk reserve unavailable'}. Free space or adjust the budget and resume."
        )
    if stats.failed or stats.blocked:
        raise typer.Exit(code=1)


@app.command()
def run(
    ctx: typer.Context,
    language: Language | None = None,
    limit_shards: ShardLimit = None,
    workers: Workers = None,
) -> None:
    """Process pending shards. With no limit, process all selected registered shards."""
    execute(ctx.obj, language, limit_shards, workers)


@app.command()
def resume(
    ctx: typer.Context,
    language: Language | None = None,
    limit_shards: ShardLimit = None,
    workers: Workers = None,
) -> None:
    """Recover interrupted work and continue pending shards."""
    execute(ctx.obj, language, limit_shards, workers)


@app.command()
def retry_failed(
    ctx: typer.Context,
    language: Language | None = None,
    limit_shards: ShardLimit = None,
    workers: Workers = None,
) -> None:
    """Retry failed shards in the selected partitions."""
    execute(ctx.obj, language, limit_shards, workers, retry=True)


@app.command()
def status(ctx: typer.Context) -> None:
    """Inspect the durable pipeline checkpoint without taking the writer lock."""
    rows = State.snapshot(ctx.obj)["rows"]
    groups: dict[tuple[str, str], list[int]] = {}
    failures = []
    for row in rows:
        status_label = row["status"]
        if (
            status_label == "FAILED"
            and row["next_retry_at"] is not None
            and not row["retry_exhausted"]
        ):
            status_label = "WAITING_RETRY"
        totals = groups.setdefault((row["language"], status_label), [0, 0, 0])
        totals[0] += 1
        totals[1] += row["processed_rows"] or 0
        totals[2] += row["failed_rows"] or 0
        if row["status"] == "FAILED":
            failures.append(row)
    table = Table(title="Shard checkpoint")
    for name in ("Language", "Status", "Shards", "Files", "Errors / skips"):
        table.add_column(
            name,
            justify="right"
            if name in {"Shards", "Files", "Errors / skips"}
            else "left",
        )
    for (language, state_status), totals in sorted(groups.items()):
        table.add_row(language, state_status, *(f"{number:,}" for number in totals))
    console.print(table)
    for row in failures:
        console.print(
            f"{row['remote_path']} [{row['artifact_key']}]: {row['error'] or 'unclassified failure'}",
            markup=False,
        )


@app.command()
def verify(
    ctx: typer.Context,
    artifact_key: str | None = None,
    mode: ReportMode | None = None,
) -> None:
    """Rehash completed shard artifacts, or all reports in the requested generation."""
    if mode is not None:
        if artifact_key is not None:
            raise typer.BadParameter("Use either --mode or --artifact-key")
        with State(ctx.obj):
            path = report_directory(
                ctx.obj.storage.analytics_dir, mode=mode, verify=True
            )
        console.print(f"Verified {mode} generation {path.name}")
        return
    with State(ctx.obj) as state:
        invalid = state.verify_outputs(artifact_key)
    for key, reason in invalid.items():
        errors.print(f"{key}: {reason}", markup=False)
    if invalid:
        raise typer.Exit(1)
    console.print("Verified completed shard artifacts")


@app.command()
def requeue_invalid(ctx: typer.Context, artifact_key: str) -> None:
    """Archive the files of one invalid shard and requeue it. Valid files are refused."""
    with State(ctx.obj) as state:
        state.requeue_invalid(artifact_key)
    console.print(f"Requeued {artifact_key}; run analyzer resume")


@app.command()
def benchmark(
    ctx: typer.Context,
    workers: Annotated[
        str, typer.Option(help="Comma-separated parser process counts.")
    ] = "8,16,24,28,32",
    language: Language = "Python",
    limit_shards: Annotated[int, typer.Option(min=1, max=2)] = 2,
    max_ram_bytes: Annotated[
        int | None,
        typer.Option(
            min=1, help="Peak process-tree memory ceiling for the recommendation."
        ),
    ] = None,
) -> None:
    """Measure at most two fixed shards without changing production results."""
    try:
        counts = list(dict.fromkeys(int(value) for value in workers.split(",")))
        if min(counts) <= 0:
            raise ValueError
    except ValueError:
        raise typer.BadParameter(
            "expected comma-separated positive integers", param_hint="--workers"
        ) from None
    config: Config = ctx.obj
    memory_budget = (
        max_ram_bytes
        if max_ram_bytes is not None
        else psutil.virtual_memory().available * 3 // 4
    )
    with State(config) as state:
        reconcile(config, state)
        partition = sorted(
            (shard for shard in state.list_shards() if shard.language == language),
            key=lambda shard: shard.remote_path,
        )
        if not partition:
            raise RuntimeError(
                "No registered shards for the benchmark language; run analyzer init"
            )
        inputs = partition[:limit_shards]
        measures = worker_benchmark(config, inputs, counts)
    table = Table(title=f"Worker benchmark · {len(inputs)} fixed {language} shard(s)")
    for column in ("Workers", "Files", "Seconds", "Files/s", "Peak memory", "Output"):
        table.add_column(column, justify="right")
    for row in measures:
        table.add_row(
            str(row.workers),
            f"{row.files:,}",
            f"{row.elapsed:.3f}",
            f"{row.files_per_second:,.0f}",
            bytes_label(row.peak_memory),
            bytes_label(row.output_bytes),
        )
    console.print(table)
    eligible = [
        row for row in measures if row.files and row.peak_memory <= memory_budget
    ]
    if eligible:
        winner = max(
            eligible,
            key=lambda row: (row.files_per_second, -row.peak_memory, -row.workers),
        )
        console.print(
            f"Best measured under {bytes_label(memory_budget)}: {winner.workers} workers"
        )
        estimate = (
            winner.output_bytes
            * sum(shard.size_bytes for shard in partition)
            / sum(shard.size_bytes for shard in inputs)
        )
        console.print(
            f"Estimated {language} result size at observed compression ratio: {bytes_label(estimate)}"
        )
    else:
        console.print(
            f"No measured setting with parsed files stayed within {bytes_label(memory_budget)}"
        )


@app.command()
def sample(
    ctx: typer.Context,
    size: Annotated[int, typer.Option(min=1)] = 1_000_000,
    seed: int = 42,
    output: Path | None = None,
) -> None:
    """Materialize a deterministic sample from observed Python repositories."""
    config: Config = ctx.obj
    with State(config) as state:
        reconcile(config, state)
        if any(
            row["language"] == "Python" and row["status"] != "COMPLETED"
            for row in state.status()
        ):
            errors.print(
                "Python coverage is incomplete; this sample is from completed shards only."
            )
        path = analytics.sample(
            config,
            state,
            size=size,
            seed=seed,
            output=output or config.storage.analytics_dir / "sample.parquet",
        )
    console.print(str(path), markup=False)


@app.command()
def aggregate(
    ctx: typer.Context,
    sample_path: Annotated[
        Path | None, typer.Option("--sample", exists=True, dir_okay=False)
    ] = None,
    mode: ReportMode | None = None,
) -> None:
    """Build the full dashboard (core and extended), or only the requested mode."""
    config: Config = ctx.obj
    with State(config) as state:
        reconcile(config, state)
        for target in (mode,) if mode else ("core", "extended"):
            paths = analytics.aggregate(
                config, state, sample_path=sample_path, mode=target
            )
            console.print(
                f"Wrote {len(paths)} {target} reports to {config.storage.analytics_dir}",
                markup=False,
            )


@app.command()
def audit(
    ctx: typer.Context,
    reference: Annotated[
        Path | None, typer.Option(exists=True, file_okay=False)
    ] = None,
    inventory: Annotated[Path | None, typer.Option(exists=True, dir_okay=False)] = None,
) -> None:
    """Audit the completed results without downloading or modifying them."""
    with State(ctx.obj) as state:
        output = run_audit(ctx.obj, state, reference=reference, inventory=inventory)
    console.print(f"Audit reports: {output}", markup=False)


@app.command()
def audit_plan(ctx: typer.Context, output: Path, seed: int = 42) -> None:
    """Save a versioned 1/5/10/20-shard plan from bucket metadata only."""
    plan = create_plan(ctx.obj, output, seed)
    console.print(
        f"Seed {seed}; available shards {plan['available']}; saved {output}",
        markup=False,
    )


@app.command()
def audit_stage(
    ctx: typer.Context,
    plan: Annotated[Path, typer.Argument(exists=True, dir_okay=False)],
    checkpoint: Annotated[int, typer.Option(min=1)],
) -> None:
    """Register the selected prefix in an isolated study without downloading."""
    with State(ctx.obj) as state:
        register_stage(ctx.obj, state, plan, checkpoint)
    console.print(f"Registered the first {checkpoint} Python shards from the plan")


@app.command()
def export(
    ctx: typer.Context,
    format: OutputFormat = "csv",
    output_dir: Path | None = None,
    report: str | None = None,
    mode: ReportMode | None = None,
) -> None:
    """Export all reports or one exact report name."""
    with State(ctx.obj):
        paths = analytics.export(
            ctx.obj, format=format, output_dir=output_dir, report=report, mode=mode
        )
    console.print(f"Exported {len(paths)} {format.upper()} report(s)")


@app.command()
def cleanup(ctx: typer.Context) -> None:
    """Remove owned temporary files no longer needed for recovery."""
    with State(ctx.obj) as state:
        removed = cleanup_scratch(ctx.obj) + clean_cache(ctx.obj, state)
    console.print(f"Removed {removed} temporary file(s)")


def main() -> None:
    try:
        app()
    except (OSError, RuntimeError, ValueError, sqlite3.Error, DuckDBError) as exc:
        errors.print(str(exc), markup=False)
        raise SystemExit(1) from None


if __name__ == "__main__":
    main()
