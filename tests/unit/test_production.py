import json
import os
import signal
from hashlib import sha256
from pathlib import Path
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from analyzer import production
from analyzer.config import Config
from analyzer.dataset.downloader import DownloadReceipt, cache_witness
from analyzer.failures import FailureKind, ShardFailure
from analyzer.models import Shard
from analyzer.storage.state import State, artifact_key, cache_path, sync_directory
from analyzer.workflow import Exit, event


def _fixture(tmp_path, monkeypatch, labels):
    config_path = tmp_path / "local-config.toml"
    config_path.write_text(f"""
[storage]
state_db = "{tmp_path / "state.sqlite"}"
output_dir = "{tmp_path / "results"}"
cache_dir = "{tmp_path / "cache"}"
analytics_dir = "{tmp_path / "analytics"}"
manifest_path = "{tmp_path / "dataset_manifest.json"}"
min_free_bytes = 0
[processing]
workers = 1
[analytics]
temp_directory = "{tmp_path / "tmp"}"
""")
    config = production.load_config(config_path, [])
    totals = {language: labels.count(language) for language in set(labels)}
    monkeypatch.setattr(production, "EXPECTED", totals)
    monkeypatch.setattr(
        production,
        "CHECKPOINTS",
        tuple(
            (language, n)
            for language in sorted(totals)
            for n in range(1, totals[language] + 1)
        ),
    )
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
        config=config_path,
        set=[],
        memory_gib=128,
        toml_measurements=measurement,
        budget_only=False,
    )
    return config, args


def _register(config, shards):
    with State(config) as state:
        state.register(shards, config.dataset.languages)
    production._save(
        config.storage.manifest_path,
        {
            "bucket": config.dataset.bucket,
            "local_mirror": None,
            "shards": [production.asdict(shard) for shard in shards],
        },
    )


def test_production_delays_429_and_finishes_other_shards_without_analytics(
    tmp_path, monkeypatch
):
    config, args = _fixture(tmp_path, monkeypatch, ["Python"] * 3 + ["TOML"])
    shards = [
        Shard(
            f"id-{i}",
            f"contents/language={language}/part-{i}.parquet",
            language,
            1024,
            "version",
        )
        for i, language in enumerate(["Python", "Python", "Python", "TOML"])
    ]
    _register(config, shards)
    keys = [artifact_key(s) for s in shards]
    clock = [100.0]
    monkeypatch.setattr(production.time, "time", lambda: clock[0])
    monkeypatch.setattr(
        production.time, "sleep", lambda s: clock.__setitem__(0, clock[0] + s)
    )
    config.ingestion.retry_base_seconds = 1
    calls = []

    def dispatch(_config, root, _args, state, due, _stopping):
        for row in due:
            key = row["artifact_key"]
            state.begin_attempt(key)
            calls.append((key, clock[0]))
            if key == keys[0] and row["automatic_attempts"] == 0:
                state.fail(
                    key,
                    ShardFailure(FailureKind.RATE_LIMITED, "HTTP 429", retry_after=8),
                    automatic=True,
                )
            elif key == keys[1]:
                state.fail(
                    key,
                    ShardFailure(FailureKind.OVERSIZED_RECORD, "Too large"),
                    automatic=True,
                )
            else:
                state.transition(key, "COMPLETED")
        production._save(
            root / "measurements/ingest-live.json", {"attempt_id": "test", "blocked": 0}
        )
        return "test", {"blocked_kind": None, "returncode": 0}

    monkeypatch.setattr(production, "_locked_rows", lambda _, state: state.status())
    monkeypatch.setattr(production, "_dispatch", dispatch)
    assert production._production(config, tmp_path, args) == Exit.INCOMPLETE
    assert calls == [
        (keys[0], 100),
        (keys[1], 100),
        (keys[2], 100),
        (keys[3], 100),
        (keys[0], 108),
    ]
    checkpoint = json.loads(
        (tmp_path / "measurements/python-003-checkpoint.json").read_text()
    )
    assert (
        checkpoint["target"] == 3
        and checkpoint["completed"] == 2
        and checkpoint["status"] == "incomplete"
    )
    assert production._status(config, tmp_path)["final"]["failed"] == 1


def test_sigterm_while_waiting_retry_preserves_deadline_on_restart(
    tmp_path, monkeypatch
):
    config, args = _fixture(tmp_path, monkeypatch, ["Python"])
    shard = Shard("x", "x.parquet", "Python", 1024, "version")
    key = artifact_key(shard)
    _register(config, [shard])
    with State(config) as state:
        state.begin_attempt(key)
        state.fail(
            key, ShardFailure(FailureKind.NETWORK, "Network timeout"), automatic=True
        )
        state.schedule_retry(key, 110)
    clock = [100.0]
    monkeypatch.setattr(production.time, "time", lambda: clock[0])
    monkeypatch.setattr(
        production.time, "sleep", lambda _: os.kill(os.getpid(), signal.SIGTERM)
    )
    assert production._production(config, tmp_path, args) == Exit.STOPPED
    (saved,) = State.snapshot(config)["rows"]
    assert saved["automatic_attempts"] == 1 and saved["next_retry_at"] == 110
    clock[0] = 109

    def dispatch(_config, root, _args, state, due, _stopping):
        assert clock[0] >= 110
        assert [row["artifact_key"] for row in due] == [key]
        state.begin_attempt(key)
        state.transition(key, "COMPLETED")
        production._save(
            root / "measurements/ingest-live.json",
            {"attempt_id": "resume", "blocked": 0},
        )
        return "resume", {"blocked_kind": None, "returncode": 0}

    monkeypatch.setattr(
        production.time, "sleep", lambda s: clock.__setitem__(0, clock[0] + s)
    )
    monkeypatch.setattr(production, "_locked_rows", lambda _, state: state.status())
    monkeypatch.setattr(production, "_dispatch", dispatch)
    assert production._production(config, tmp_path, args) == Exit.COMPLETE
    assert State.snapshot(config)["rows"][0]["automatic_attempts"] == 2


def test_disk_pause_survives_restart_and_requires_explicit_clear(tmp_path, monkeypatch):
    config, args = _fixture(tmp_path, monkeypatch, ["Python"])
    _register(config, [Shard("x", "x.parquet", "Python", 1024, "version")])
    monkeypatch.setattr(production, "disk_budget", lambda *_: {"passes": False})
    assert production._production(config, tmp_path, args) == Exit.PAUSED
    monkeypatch.setattr(
        production,
        "disk_budget",
        lambda *_: pytest.fail("paused startup must not start or reconcile"),
    )
    assert production._production(config, tmp_path, args) == Exit.PAUSED
    assert "disk" in State.snapshot(config)["workflow"]["pause_reason"]
    production._clear_pause(config)
    assert State.snapshot(config)["workflow"]["pause_reason"] is None


def test_systemd_oom_latches_one_reduction_and_sigkill_is_not_oom(
    tmp_path, monkeypatch
):
    config, _ = _fixture(tmp_path, monkeypatch, ["Python"])
    config.processing.workers = 6
    with State(config) as state:
        state.set_workflow(attempt_id="one", workers=6)
    monkeypatch.setenv("SERVICE_RESULT", "signal")
    monkeypatch.setenv("EXIT_STATUS", "KILL")
    production._service_exit(config)
    assert State.snapshot(config)["workflow"]["workers"] == 6
    monkeypatch.setenv("SERVICE_RESULT", "oom-kill")
    production._service_exit(config)
    production._service_exit(config)
    assert State.snapshot(config)["workflow"]["workers"] == 4
    assert not State.snapshot(config)["workflow"].get("pause_reason")
    with State(config) as state:
        state.set_workflow(attempt_id="two")
    production._service_exit(config)
    assert "fallback exhausted" in State.snapshot(config)["workflow"]["pause_reason"]


def test_notification_failure_keeps_local_event(tmp_path, monkeypatch):
    config, _ = _fixture(tmp_path, monkeypatch, ["Python"])
    config.ingestion.notify_url_env = "TEST_NOTIFY_URL"
    monkeypatch.setenv("TEST_NOTIFY_URL", "https://example.invalid")
    import httpx

    def offline(*_, **__):
        raise httpx.ConnectError("offline")

    monkeypatch.setattr(httpx, "post", offline)
    with State(config) as state:
        event(state, config, "incomplete", notify=True)
    assert State.snapshot(config)["workflow"]["events"][-1]["event"] == "incomplete"


def test_production_child_process_ingests_only_two_verified_local_cache_files(
    tmp_path, monkeypatch
):
    config, args = _fixture(tmp_path, monkeypatch, ["Python", "TOML"])
    config.storage.cache_dir.mkdir()
    sources = [
        ("Python", "import pathlib"),
        ("TOML", '[project]\ndependencies=["packaging"]'),
    ]
    shards = []
    for language, text in sources:
        original = tmp_path / f"{language}.parquet"
        pq.write_table(
            pa.table(
                {
                    "content_id": [language],
                    "content": [text],
                    "repo_ids": [[1, 12]],
                    "size_bytes": [len(text)],
                }
            ),
            original,
        )
        shard = Shard(
            language,
            f"contents/language={language}/test.parquet",
            language,
            original.stat().st_size,
            "frozen",
        )
        shards.append(shard)
        original.replace(cache_path(config, shard))
    _register(config, shards)
    with State(config) as state:
        for shard in shards:
            path = cache_path(config, shard)
            state.downloading(artifact_key(shard), path)
            sync_directory(path.parent)
            state.downloaded(
                artifact_key(shard),
                DownloadReceipt(
                    sha256(path.read_bytes()).hexdigest(), False, cache_witness(path)
                ),
            )
    assert production._production(config, tmp_path, args) == Exit.COMPLETE
    with State(config) as state:
        assert len(state.completed_outputs()["manifests"]) == 2
        before = state.status()
    assert production._production(config, tmp_path, args) == Exit.COMPLETE
    with State(config) as state:
        assert [(r["attempts"], r["automatic_attempts"]) for r in state.status()] == [
            (1, 1),
            (1, 1),
        ]
        assert [r["output_integrity"] for r in state.status()] == [
            r["output_integrity"] for r in before
        ]
    assert not list(config.storage.cache_dir.iterdir())
    assert not config.storage.analytics_dir.exists()
    # A missing output is not mistaken for a fresh shard by supervised ingestion.
    python, toml = before
    Path(python["output_path"]).unlink()
    assert production._production(config, tmp_path, args) == Exit.PAUSED
    saved = State.snapshot(config)
    assert saved["rows"][0]["status"] == "COMPLETED"
    assert "missing artifact" in saved["workflow"]["pause_reason"]
    assert (
        Path(python["manifest_path"]).is_file()
        and Path(toml["manifest_path"]).is_file()
    )


def test_crash_after_final_automatic_attempt_does_not_retry_forever(
    tmp_path, monkeypatch
):
    config, args = _fixture(tmp_path, monkeypatch, ["Python"])
    shard = Shard("x", "x.parquet", "Python", 1024, "version")
    key = artifact_key(shard)
    _register(config, [shard])
    with State(config) as state:
        state.set_workflow(status="running", dispatch_started_at=0)
        for _ in range(config.ingestion.max_attempts):
            state.begin_attempt(key)
    assert production._production(config, tmp_path, args) == Exit.INCOMPLETE
    (row,) = State.snapshot(config)["rows"]
    assert row["failure_kind"] == FailureKind.WORKER_POOL and row["retry_exhausted"]
    assert row["automatic_attempts"] == config.ingestion.max_attempts


def test_inventory_mismatch_is_persistent_pause_without_rewriting_inventory(
    tmp_path, monkeypatch
):
    config, args = _fixture(tmp_path, monkeypatch, ["Python"])
    shard = Shard("x", "x.parquet", "Python", 1024, "version")
    _register(config, [shard])
    path = config.storage.manifest_path
    inventory = json.loads(path.read_text())
    inventory["shards"][0]["source_version"] = "changed"
    path.write_text(json.dumps(inventory))
    assert production._production(config, tmp_path, args) == Exit.PAUSED
    saved = State.snapshot(config)
    assert saved["rows"][0]["source_version"] == "version"
    assert "frozen" in saved["workflow"]["pause_reason"]
    assert json.loads(path.read_text()) == inventory


def test_disk_budget_accounts_for_non_concurrent_scratch_and_result_growth(
    tmp_path, monkeypatch
):
    config = Config()
    config.storage.output_dir = tmp_path / "results"
    config.storage.analytics_dir = tmp_path / "analytics"
    config.storage.min_free_bytes = 50
    config.storage.max_output_bytes = 250
    config.download.max_cache_bytes = 100
    config.ingestion.temporary_output_bytes = 25
    config.ingestion.metadata_log_bytes = 10
    config.analytics.max_temp_directory_size = "200B"
    config.analytics.max_report_bytes = 25
    monkeypatch.setattr(production, "disk_bytes", lambda _: 0)
    rows = [{"language": "TOML", "status": "PENDING", "size_bytes": 1000}]
    monkeypatch.setattr(
        production.shutil, "disk_usage", lambda _: SimpleNamespace(free=309, total=600)
    )
    budget = production.disk_budget(config, tmp_path, rows, 0.1)
    assert budget["required_free_bytes"] == 310
    assert budget["minimum_filesystem_capacity_bytes"] == 601
    assert budget["free_space_deficit_bytes"] == 1
    assert budget["remaining_output_bytes"]["TOML"] == 125
    assert not budget["passes"]
    monkeypatch.setattr(
        production.shutil, "disk_usage", lambda _: SimpleNamespace(free=310, total=600)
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
