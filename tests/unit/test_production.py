import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from analyzer import production
from analyzer.config import Config


def test_production_resume_uses_remaining_count_and_continues_after_analytics_failure(
    tmp_path, monkeypatch
):
    config = Config()
    config.storage.state_db = tmp_path / "state.sqlite"
    measurement = tmp_path / "toml.json"
    measurement.write_text(
        json.dumps(
            {
                "bucket": config.dataset.bucket,
                "shards": [1, 2, 3],
                "reconciled": True,
                "output_bytes": 12,
                "input_bytes": 1200,
            }
        )
    )
    args = SimpleNamespace(
        toml_measurements=measurement, budget_only=False, core_at_checkpoints=True
    )
    state_counts = {"Python": 51, "TOML": 0}
    calls = []

    def rows(_config):
        return [
            {
                "language": language,
                "status": "COMPLETED" if n < state_counts[language] else "PENDING",
                "processed_rows": 1,
            }
            for language, total in production.EXPECTED.items()
            for n in range(total)
        ]

    def supervisor(_config, _root, _args, command, _measurement):
        calls.append(command)
        if command[0] == "aggregate":
            return {
                "returncode": 1,
                "blocked": "DuckDB resource budget",
                "seconds": 2.0,
            }
        state_counts[command[2]] += int(command[4])
        return {"returncode": 0, "blocked": None, "seconds": 2.0}

    monkeypatch.setattr(production, "_verified_rows", rows)
    monkeypatch.setattr(production, "_check_production_inventory", lambda *_: None)
    monkeypatch.setattr(production, "disk_budget", lambda *_: {"passes": True})
    monkeypatch.setattr(production, "_supervise", supervisor)
    production._production(config, tmp_path, args)
    assert [(c[2], int(c[4])) for c in calls if c[0] == "resume"] == [
        ("Python", 49),
        ("Python", 100),
        ("Python", 201),
        ("TOML", 38),
    ]
    assert sum(c[0] == "aggregate" for c in calls) == 4
    result = json.loads(
        (tmp_path / "measurements/toml-038-checkpoint.json").read_text()
    )
    assert result["shards"] == 38 and result["new_rows_per_second"] == 19


def test_disk_budget_accounts_for_non_concurrent_scratch_and_result_growth(
    tmp_path, monkeypatch
):
    config = Config()
    config.storage.output_dir = tmp_path / "results"
    config.storage.analytics_dir = tmp_path / "analytics"
    config.storage.min_free_bytes = 50
    config.storage.max_output_bytes = 250
    config.download.max_cache_bytes = 100
    config.analytics.max_temp_directory_size = "200B"
    config.analytics.max_report_bytes = 25
    monkeypatch.setattr(production, "disk_bytes", lambda _: 0)
    rows = [{"language": "TOML", "status": "PENDING", "size_bytes": 1000}]
    monkeypatch.setattr(
        production.shutil, "disk_usage", lambda _: SimpleNamespace(free=474)
    )
    budget = production.disk_budget(config, tmp_path, rows, 0.1)
    assert budget["required_free_bytes"] == 475
    assert budget["remaining_output_bytes"]["TOML"] == 125
    assert not budget["passes"]
    monkeypatch.setattr(
        production.shutil, "disk_usage", lambda _: SimpleNamespace(free=475)
    )
    assert production.disk_budget(config, tmp_path, rows, 0.1)["passes"]
    config.storage.max_output_bytes = 124
    assert not production.disk_budget(config, tmp_path, rows, 0.1)["passes"]


def test_production_rejects_incompatible_storage_layout(tmp_path):
    config = Config()
    config.storage.state_db = tmp_path / "state.sqlite"
    config.storage.output_dir = Path("data/seed42-study/results")
    with pytest.raises(ValueError, match="for this supervised workflow"):
        production._root(config)
