import os
from base64 import b64encode
from dataclasses import replace
from hashlib import sha256

import httpx
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from analyzer.config import Config
from analyzer.dataset import downloader
from analyzer.dataset.discovery import discover
from analyzer.pipeline import scheduler
from analyzer.pipeline.orchestrator import run
from analyzer.storage.recovery import reconcile
from analyzer.storage.state import State, artifact_key, cache_path, sync_directory

SOURCES = {
    "Python": ("import goodpkg", "goodpkg", "evilpkg"),
    "TOML": ('[project]\ndependencies = ["good-pkg"]', "good-pkg", "evil-pkg"),
}


def _config(root, languages):
    return Config.model_validate(
        {
            "dataset": {"local_dir": root / "mirror", "languages": languages},
            "processing": {"workers": 1},
            "storage": {
                "cache_dir": root / "cache",
                "output_dir": root / "results",
                "state_db": root / "state.sqlite",
                "min_free_bytes": 0,
            },
        }
    )


def _source(config, language, name="source"):
    text, _, _ = SOURCES[language]
    source = config.dataset.local_dir / f"contents/language={language}/{name}.parquet"
    source.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(
        pa.table(
            {
                "content_id": [name],
                "content": [text],
                "size_bytes": [len(text)],
                "repo_ids": [[1]],
            }
        ),
        source,
        compression="none",
        use_dictionary=False,
        write_statistics=False,
    )
    return source


def _populate(config, state, shard):
    target = cache_path(config, shard)
    target.parent.mkdir(parents=True, exist_ok=True)
    key = artifact_key(shard)
    state.downloading(key, target)
    receipt = downloader.download(config, shard, target, lambda: None)
    sync_directory(target.parent)
    state.downloaded(key, receipt)
    return target


def _tamper(path, language):
    text, good, bad = SOURCES[language]
    original = path.read_bytes()
    assert original.count(good.encode()) == 1
    before = path.stat()
    modified = original.replace(good.encode(), bad.encode())
    footer_start = len(original) - 8 - int.from_bytes(original[-8:-4], "little")
    assert (
        len(modified) == len(original)
        and modified[footer_start:] == original[footer_start:]
    )
    path.write_bytes(modified)
    os.utime(path, ns=(before.st_atime_ns, before.st_mtime_ns))
    with pq.ParquetFile(path) as parquet:
        assert parquet.read(columns=["content"])[0][0].as_py() == text.replace(
            good, bad
        )


def _verify_clean_parse(state, language):
    report = "python" if language == "Python" else "manifests"
    (path,) = state.completed_outputs()[report]
    with pq.ParquetFile(path) as parquet:
        (row,) = parquet.read().to_pylist()
    if language == "Python":
        assert [item["root_module"] for item in row["imports"]] == ["goodpkg"]
    else:
        assert [item["package"] for item in row["dependencies"]] == ["good-pkg"]


@pytest.mark.parametrize("language", ["Python", "TOML"])
def test_resume_rejects_valid_parquet_with_changed_data_and_unchanged_footer(
    tmp_path, language
):
    config = _config(tmp_path, [language])
    _source(config, language, "a-completed")
    _source(config, language, "b-cached")
    a, b = sorted(discover(config), key=lambda shard: shard.remote_path)
    with State(config) as state:
        state.register([a, b], [language])
        assert run(config, state, limit=1).completed == 1
        preserved = {
            p: (p.stat().st_ino, p.read_bytes())
            for group in state.completed_outputs().values()
            for p in group
        }
        cached = _populate(config, state, b)
        state.transition(artifact_key(b), "PROCESSING")
    _tamper(cached, language)
    with State(config) as state:
        assert not reconcile(config, state)
        assert not cached.exists()
        assert state.status()[1]["status"] == "PENDING"
        assert state.status()[1]["cache_sha256"] is None
        assert run(config, state).completed == 1
        completed = state.status()[1]
        assert completed["attempts"] == 2 and completed["status"] == "COMPLETED"
        # Restrict the parse assertion to the affected shard, not the previous result.
        output = (
            completed["output_path"]
            if language == "Python"
            else completed["manifest_path"]
        )
        with pq.ParquetFile(output) as parquet:
            (row,) = parquet.read().to_pylist()
        field, name, expected = (
            ("imports", "root_module", "goodpkg")
            if language == "Python"
            else ("dependencies", "package", "good-pkg")
        )
        assert [item[name] for item in row[field]] == [expected]
        assert {p: (p.stat().st_ino, p.read_bytes()) for p in preserved} == preserved


@pytest.mark.parametrize("status", ["DOWNLOADED", "PROCESSING"])
def test_resume_reuses_verified_cache_and_does_not_redownload(
    tmp_path, monkeypatch, status
):
    config = _config(tmp_path, ["Python"])
    original = _source(config, "Python")
    (shard,) = discover(config)
    with State(config) as state:
        state.register([shard], ["Python"])
        _populate(config, state, shard)
        state.transition(artifact_key(shard), status)
        (row,) = state.status()
        assert row["cache_sha256"] == sha256(original.read_bytes()).hexdigest()
        assert (
            row["cache_digest_origin"] == "local_only"
            and row["source_version"] == shard.source_version
        )
    monkeypatch.setattr(
        scheduler, "download", lambda *_: pytest.fail("verified cache must be reused")
    )
    hashes = []
    file_digest = downloader.file_digest

    def record_hash(*args):
        hashes.append(1)
        return file_digest(*args)

    monkeypatch.setattr(downloader, "file_digest", record_hash)
    with State(config) as state:
        assert run(config, state).completed == 1
        assert state.status()[0]["attempts"] == 1
        _verify_clean_parse(state, "Python")
    assert hashes == [1]


def test_new_shard_version_cannot_inherit_a_cached_digest(tmp_path):
    config = _config(tmp_path, ["TOML"])
    original = _source(config, "TOML")
    (first,) = discover(config)
    with State(config) as state:
        state.register([first], ["TOML"])
        cached = _populate(config, state, first)
    info = original.stat()
    os.utime(original, ns=(info.st_atime_ns, info.st_mtime_ns + 10**9))
    (second,) = discover(config)
    assert (
        first.shard_id == second.shard_id
        and first.source_version != second.source_version
    )
    with State(config) as state:
        state.register([second], ["TOML"])
        assert not reconcile(config, state)
        (row,) = state.status()
        assert row["artifact_key"] == artifact_key(second)
        assert row["status"] == "PENDING" and row["cache_sha256"] is None
        assert not cached.exists()


def test_legacy_downloaded_without_digest_is_discarded(tmp_path):
    config = _config(tmp_path, ["TOML"])
    original = _source(config, "TOML")
    (shard,) = discover(config)
    cache = cache_path(config, shard)
    cache.parent.mkdir()
    cache.write_bytes(original.read_bytes())
    with State(config) as state:
        state.register([shard], ["TOML"])
        state.downloading(artifact_key(shard), cache)
        state.transition(artifact_key(shard), "DOWNLOADED")
    with State(config) as state:
        assert not reconcile(config, state)
        assert state.status()[0]["status"] == "PENDING" and not cache.exists()
        assert run(config, state).completed == 1
        assert state.status()[0]["attempts"] == 2
        _verify_clean_parse(state, "TOML")


def test_interruption_after_cache_rename_before_digest_commit(tmp_path, monkeypatch):
    config = _config(tmp_path, ["Python"])
    original = _source(config, "Python")
    (shard,) = discover(config)
    cache = cache_path(config, shard)

    def interrupt(self, key, receipt):
        assert key == artifact_key(shard)
        assert cache.read_bytes() == original.read_bytes()
        assert receipt.sha256 == sha256(original.read_bytes()).hexdigest()
        raise KeyboardInterrupt

    with monkeypatch.context() as fault, State(config) as state:
        state.register([shard], ["Python"])
        fault.setattr(State, "downloaded", interrupt)
        with pytest.raises(KeyboardInterrupt):
            run(config, state)
        (row,) = state.status()
        assert row["status"] == "DOWNLOADING" and row["cache_sha256"] is None
        assert cache.exists()
    with State(config) as state:
        assert not reconcile(config, state)
        assert state.status()[0]["status"] == "PENDING" and not cache.exists()
        assert run(config, state).completed == 1
        assert state.status()[0]["attempts"] == 2
        _verify_clean_parse(state, "Python")


def test_fresh_download_not_rehashed_and_detects_change_before_parser(
    tmp_path, monkeypatch
):
    config = _config(tmp_path, ["TOML"])
    _source(config, "TOML")
    (shard,) = discover(config)
    original = scheduler.download

    def tampered(*args, **kwargs):
        receipt = original(*args, **kwargs)
        _tamper(args[2], "TOML")
        return receipt

    monkeypatch.setattr(
        downloader,
        "file_digest",
        lambda *_: pytest.fail("fresh download must not be rehashed"),
    )
    with State(config) as state:
        state.register([shard], ["TOML"])
        monkeypatch.setattr(scheduler, "download", tampered)
        aborted = run(config, state)
        assert aborted.blocked == 1 and aborted.completed == 0
        assert state.status()[0]["status"] == "PENDING"
        monkeypatch.setattr(scheduler, "download", original)
        assert run(config, state).completed == 1
        _verify_clean_parse(state, "TOML")


@pytest.mark.parametrize("checksum", ["absent", "valid", "mismatch"])
def test_advertised_raw_http_sha256_is_checked_before_publication(
    tmp_path, monkeypatch, checksum
):
    config = _config(tmp_path, ["Python"])
    source = _source(config, "Python")
    (shard,) = discover(config)
    raw = source.read_bytes()
    version = "a" * 64
    shard = replace(shard, source_version=version)
    config.dataset.local_dir = None
    headers = {"x-xet-hash": version}
    if checksum != "absent":
        advertised = sha256(raw if checksum == "valid" else b"different bytes").digest()
        headers["content-digest"] = f"sha-256=:{b64encode(advertised).decode()}:"
    transport = httpx.MockTransport(
        lambda _: httpx.Response(200, headers=headers, stream=httpx.ByteStream(raw))
    )
    client = httpx.Client
    monkeypatch.setattr(
        downloader.httpx, "Client", lambda **kw: client(transport=transport, **kw)
    )
    target = tmp_path / "download.parquet"
    if checksum == "mismatch":
        with pytest.raises(downloader.DownloadError, match="upstream SHA-256"):
            downloader.download(config, shard, target, lambda: None)
        assert not target.exists() and not target.with_suffix(".parquet.part").exists()
    else:
        receipt = downloader.download(config, shard, target, lambda: None)
        assert receipt.sha256 == sha256(raw).hexdigest() and target.read_bytes() == raw
        assert receipt.upstream_verified is (checksum == "valid")
        with State(config) as state:
            state.register([shard], ["Python"])
            state.downloading(artifact_key(shard), target)
            sync_directory(target.parent)
            state.downloaded(artifact_key(shard), receipt)
            assert state.status()[0]["cache_digest_origin"] == (
                "upstream_sha256" if checksum == "valid" else "local_only"
            )
