import errno
import json
import os
import re
import select
import signal
import sqlite3
import subprocess
import sys
from collections import Counter
from hashlib import md5
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Thread
from time import sleep
from types import SimpleNamespace
from urllib.parse import unquote

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from typer.testing import CliRunner

from analyzer.analytics.generation import report_directory
from analyzer.analytics.queries import CORE_REPORT_NAMES, EXTENDED_REPORT_NAMES
from analyzer.cli import app
from analyzer.dataset import discovery, downloader
from analyzer.pipeline import worker


@pytest.fixture(scope="module")
def corpus(tmp_path_factory):
    root = tmp_path_factory.mktemp("corpus")
    records = {
        "Python": [
            (
                "shared",
                "import numpy\nimport pandas\nfrom sklearn.model_selection import train_test_split\nimport cv2",
                [10, 20, 20],
            ),
            (
                "overlap",
                (
                    "import numpy\nimport os\nfrom os import path, getenv\nimport os.path\n"
                    "from . import models\nimport UnknownLocal"
                ),
                [20, 30],
            ),
            ("empty", "pass", [40]),
            ("partial", "import json\nvalue = (", [50]),
            ("oversize", f"value = {'x' * 1100!r}", [60]),
            (
                "setup",
                "from setuptools import setup\nsetup(install_requires=['numpy>=2'])",
                [20],
            ),
            (
                "dynamic",
                (
                    "from importlib import import_module as load\nfrom typing import TYPE_CHECKING\n"
                    "import xml.etree\nif TYPE_CHECKING:\n    load('xml.etree')"
                ),
                [30],
            ),
        ],
        "TOML": [
            (
                "project",
                '[project]\ndependencies=["numpy>=2","opencv-python-headless","pandas"]',
                [10],
            ),
            (
                "dev",
                '[project]\ndependencies=["requests"]\n[dependency-groups]\ndev=["polars>=1"]',
                [30],
            ),
            (
                "lock",
                'version=1\nrequires-python=">=3.11"\n[[package]]\nname="pandas"\nversion="2.3.0"\nsource={registry="https://pypi.org/simple"}',
                [20],
            ),
            ("non-manifest", "[tool.ruff]\nline-length=100", [40]),
            ("broken", "[project\ndependencies=[", [50]),
        ],
    }
    for language, rows in records.items():
        path = root / "contents" / f"language={language}" / "part.parquet"
        path.parent.mkdir(parents=True)
        ids, sources, repos = zip(*rows, strict=True)
        pq.write_table(
            pa.table(
                {
                    "content_id": ids,
                    "content": sources,
                    "repo_ids": repos,
                    "size_bytes": [len(source.encode()) for source in sources],
                    "dedup_cluster": [1] * len(ids),
                }
            ),
            path,
            row_group_size=3,
        )
    return root


def options(root: Path) -> list[str]:
    return [
        arg
        for key, value in {
            "storage.state_db": root / "state.sqlite",
            "storage.cache_dir": root / "cache",
            "storage.output_dir": root / "results",
            "storage.analytics_dir": root / "analytics",
            "storage.manifest_path": root / "dataset_manifest.json",
            "analytics.temp_directory": root / "tmp",
            "analytics.threads": 2,
            "processing.workers": 2,
            "processing.batch_rows": 2,
            "processing.max_source_bytes": 1024,
            "processing.max_batch_bytes": 1024,
            "processing.max_inflight_batches": 2,
            "download.max_retries": 1,
        }.items()
        for arg in ("--set", f"{key}={value}")
    ]


def checkpoint(root):
    with sqlite3.connect(root / "state.sqlite") as db:
        db.row_factory = sqlite3.Row
        rows = {
            row["language"]: dict(row)
            for row in db.execute("SELECT * FROM shards WHERE active=1")
        }
    for row in rows.values():
        for field in ("output_path", "manifest_path", "cache_path"):
            if row[field] is not None:
                row[field] = str(root / row[field])
    return rows


def read_rows(path):
    return pq.ParquetFile(path).read().to_pylist()


def test_two_shard_pipeline(tmp_path, corpus, monkeypatch):
    requests = Counter()
    listed = []
    healthy = {"Python": True, "TOML": False}
    root = tmp_path / "study"
    args = options(root)

    def list_files(bucket, *, prefix, recursive):
        listed.append(prefix)
        assert recursive and bucket == "HuggingFaceCode/stack-v3-full"
        return (
            SimpleNamespace(
                type="file",
                path=file.relative_to(corpus).as_posix(),
                size=file.stat().st_size,
                xet_hash="v1",
            )
            for file in (corpus / prefix).glob("*.parquet")
        )

    class Bucket(BaseHTTPRequestHandler):
        def do_GET(self):
            relative = unquote(self.path.partition("/resolve/")[2])
            file = corpus / relative
            language = file.parent.name.removeprefix("language=")
            requests[language] += 1
            if not healthy[language]:
                self.send_error(403)
                return
            if language == "Python" and requests[language] == 1:
                self.send_response(429)
                self.send_header("Retry-After", "0")
                self.end_headers()
                return
            self.send_response(200)
            self.send_header("Content-Length", str(file.stat().st_size))
            self.send_header("X-Xet-Hash", "v1")
            self.end_headers()
            self.wfile.write(file.read_bytes())

        def log_message(self, *_):
            pass

    runner = CliRunner()

    def call(*command, code=0, overrides=()):
        result = runner.invoke(app, [*args, *overrides, *command])
        assert result.exit_code == code, (result.output, result.exception)
        return result.output

    monkeypatch.setattr(discovery, "list_bucket_tree", list_files)
    with ThreadingHTTPServer(("127.0.0.1", 0), Bucket) as server:
        serving = Thread(target=server.serve_forever, daemon=True)
        serving.start()
        try:
            monkeypatch.setattr(
                downloader, "ENDPOINT", f"http://127.0.0.1:{server.server_port}"
            )
            call("init")
            assert {x.rstrip("/") for x in listed} == {
                "contents/language=Python",
                "contents/language=TOML",
            }
            assert (
                len(json.loads((root / "dataset_manifest.json").read_text())["shards"])
                == 2
            )
            assert "Python" in call("dataset", "info")

            call(
                "run",
                "--language",
                "Python",
                "--limit-shards",
                "1",
                code=1,
                overrides=("--set", "download.max_cache_bytes=1"),
            )
            assert not requests
            call("run", "--language", "Python", "--limit-shards", "1")
            assert requests == {"Python": 2}
            call("run", "--language", "TOML", "--limit-shards", "1", code=1)
            assert checkpoint(root)["TOML"]["status"] == "FAILED"
            healthy["TOML"] = True
            call("retry-failed", "--language", "TOML", "--limit-shards", "1")
            rows = checkpoint(root)
            assert {row["status"] for row in rows.values()} == {"COMPLETED"}
            assert "COMPLETED" in call("status")
            assert not list((root / "cache").rglob("*.parquet*"))

            python_file = Path(rows["Python"]["output_path"])
            manifest = Path(rows["Python"]["manifest_path"])
            mtime = python_file.stat().st_mtime_ns
            manifest.replace(manifest.with_suffix(".parquet.tmp"))
            before = requests.copy()
            with sqlite3.connect(root / "state.sqlite") as db:
                db.execute(
                    "UPDATE shards SET status='COMMITTING' WHERE language='Python'"
                )
            call("resume", "--language", "Python", "--limit-shards", "1")
            assert requests == before
            assert checkpoint(root)["Python"]["status"] == "COMPLETED"
            assert manifest.is_file() and python_file.stat().st_mtime_ns == mtime
            call("init")
            call("run", "--limit-shards", "2")
            assert requests == before
            manifest.unlink()
            call("resume", "--language", "Python", "--limit-shards", "1")
            assert requests["Python"] == before["Python"] + 1
            call("cleanup")
            assert not list((root / "cache").rglob("*.parquet*"))

            result = {row["content_id"]: row for row in read_rows(python_file)}
            assert len(result) == 7
            assert result["empty"]["imports"] == []
            assert result["partial"]["parse_status"] == "partial"
            assert result["oversize"]["parse_status"] not in {"success", "partial"}
            assert any(
                row["is_dynamic"] and row["is_type_checking"]
                for row in result["dynamic"]["imports"]
            )
            assert "content" not in pq.ParquetFile(python_file).schema_arrow.names

            rank = call(
                "benchmark", "--limit-shards", "1", "--workers", "8,16,24,28,32"
            )
            assert "Best measured under" in rank
            print(rank)
            assert not list((root / "cache").rglob("*.parquet*"))
            assert checkpoint(root)["Python"]["status"] == "COMPLETED"
        finally:
            server.shutdown()
            serving.join()

    analytics_dir = root / "analytics"
    call("aggregate")
    reports = report_directory(analytics_dir)
    extended = report_directory(analytics_dir, mode="extended")
    imports = read_rows(reports / "python_imports.parquet")
    assert any(
        row["module_path"] == "xml.etree"
        and row["is_static"]
        and row["is_dynamic"]
        and row["is_type_checking"]
        and row["parser"] == "ast"
        and row["file_count"] == 1
        for row in imports
    )
    assert any(
        row["parser"] == "tree-sitter" and row["root_module"] == "json"
        for row in imports
    )
    assert (
        sum(row["file_count"] for row in imports if row["root_module"] == "numpy") == 2
    )
    assert sum(row["file_count"] for row in imports if row["root_module"] == "os") == 1
    assert any(
        row["module_path"] == "os.path" and row["file_count"] == 1 for row in imports
    )
    (xml,) = (row for row in imports if row["root_module"] == "xml")
    assert xml["file_count"] == 1 and xml["resolution"] == "stdlib"
    assert xml["is_static"] and xml["is_dynamic"] and xml["is_type_checking"]
    assert any(row["module_path"] == "." and row["is_relative"] for row in imports)
    assert {
        row["imported_symbol"]
        for row in read_rows(extended / "module_symbols.parquet")
        if row["module_path"] == "os"
    } == {"path", "getenv"}
    dependencies = read_rows(reports / "toml_dependencies.parquet")
    assert [
        (row["version"], row["observations"])
        for row in dependencies
        if row["package"] == "numpy"
    ] == [(">=2", 1)]
    assert any(
        row["manifest_type"] == "uv.lock" and row["version"] == "2.3.0"
        for row in dependencies
    )
    # Repo 20 has a setup.py and a lock, but no pyproject; it is not in the cohort.
    # The shared file belongs to repos with one and three files, not two.
    # Repeated repo IDs and multiple imports must not inflate either count.
    assert {
        tuple(row["python_file_counts"]): row["file_count"]
        for row in imports
        if row["root_module"] == "numpy"
    } == {(1, 3): 1, (2, 3): 1}
    assert {
        row["manifest_type"]: row["python_file_counts"]
        for row in dependencies
        if row["package"] == "pandas"
    } == {"pyproject.toml": [1], "uv.lock": [3]}
    assert read_rows(reports / "source_cohort.parquet") == [
        {"python_file_count": 1, "repository_count": 1},
        {"python_file_count": 2, "repository_count": 1},
    ]
    comparison = {
        (row["package"], row["python_file_count"]): (
            row["imports"],
            row["declarations"],
            row["matches"],
        )
        for row in read_rows(reports / "source_comparison.parquet")
    }
    assert comparison == {
        ("numpy", 1): (1, 1, 1),
        ("numpy", 2): (1, 0, 0),
        ("pandas", 1): (1, 1, 1),
        ("opencv-python-headless", 1): (1, 1, 1),
        ("scikit-learn", 1): (1, 0, 0),
        ("requests", 2): (0, 1, 0),
        ("polars", 2): (0, 1, 0),
    }
    assert {file.stem for file in extended.glob("*.parquet")} == set(
        EXTENDED_REPORT_NAMES
    )
    assert {file.stem for file in reports.glob("*.parquet")} == set(CORE_REPORT_NAMES)
    modules = {
        row["root_module"]: row for row in read_rows(reports / "top_modules.parquet")
    }
    assert modules["numpy"]["repository_count"] == 3
    assert modules["numpy"]["eligible_repository_count"] == 5
    assert "UnknownLocal" in modules
    assert "json" in {
        row["root_module"] for row in read_rows(reports / "top_stdlib.parquet")
    }
    third_party = {
        row["package"]: row["repository_count"]
        for row in read_rows(reports / "top_third_party.parquet")
    }
    assert third_party["opencv-python-headless"] == 1
    assert third_party["scikit-learn"] == 2
    assert "unknownlocal" not in third_party
    declared = {
        row["package"]: row["repository_count"]
        for row in read_rows(reports / "top_third_party_declared.parquet")
    }
    heuristic = {
        row["package"]: row["repository_count"]
        for row in read_rows(reports / "top_third_party_heuristic.parquet")
    }
    assert declared["opencv-python-headless"] == 1
    assert heuristic["scikit-learn"] == 2
    assert all(
        declared.get(package, 0) + heuristic.get(package, 0) == count
        for package, count in third_party.items()
    )
    assert any(
        row["package"] == "pandas"
        and row["dependency_type"] == "resolved"
        and row["is_direct"] is None
        for row in read_rows(reports / "top_declared.parquet")
    )
    assert any(
        row["package_a"] == "numpy"
        and row["package_b"] == "pandas"
        and row["repository_count"] == 2
        for row in read_rows(extended / "package_cooccurrence.parquet")
    )
    assert any(
        row["root_module"] == "cv2"
        and row["status"] == "ambiguous"
        and row["repository_count"] == 1
        for row in read_rows(extended / "dependency_mismatch.parquet")
    )
    coverage = {
        (row["scope"], row["status"]): row["count"]
        for row in read_rows(reports / "coverage.parquet")
        if row["section"] == "repositories"
    }
    assert coverage["completed_outputs", "python_observed"] == 6
    assert coverage["completed_outputs", "python_without_usable_parse"] == 1
    cohorts = {
        row["python_file_count"]: row
        for row in read_rows(reports / "python_file_counts.parquet")
    }
    assert cohorts[1]["python_observed"] == 4 and cohorts[1]["python_eligible"] == 3
    assert cohorts[2]["python_observed"] == cohorts[2]["python_eligible"] == 1
    assert cohorts[3]["python_observed"] == cohorts[3]["python_eligible"] == 1
    assert cohorts[3]["manifest_eligible"] == 1
    assert [
        (row["python_file_count"], row["repository_count"])
        for row in read_rows(reports / "top_declared_by_python_file_count.parquet")
        if row["package"] == "numpy"
    ] == [(1, 1), (3, 1)]

    ungrouped = {
        name: read_rows(reports / f"{name}.parquet") for name in CORE_REPORT_NAMES
    }
    progress = call("aggregate", overrides=("--set", "analytics.repo_groups=3"))
    assert "Aggregating core: 3/3 repository groups" in progress
    reports = report_directory(analytics_dir)
    for name in CORE_REPORT_NAMES:
        assert read_rows(reports / f"{name}.parquet") == ungrouped[name], name
    grouped_extended = report_directory(analytics_dir, mode="extended")
    for name in EXTENDED_REPORT_NAMES:
        assert read_rows(grouped_extended / f"{name}.parquet") == read_rows(
            extended / f"{name}.parquet"
        ), name
    for format in ("csv", "json", "parquet"):
        path = root / format
        call("export", "--format", format, "--output-dir", str(path))
        assert {file.stem for file in path.glob(f"*.{format}")} == set(
            CORE_REPORT_NAMES
        )
    call("verify")
    call("verify", "--mode", "core")
    call("verify", "--mode", "extended")

    for name, groups in (("sample-a", 1), ("sample-b", 3)):
        call(
            "sample",
            "--size",
            "3",
            "--seed",
            "42",
            "--output",
            str(root / f"{name}.parquet"),
            overrides=("--set", f"analytics.repo_groups={groups}"),
        )
    expected = sorted(
        range(10, 61, 10), key=lambda repo: md5(f"42:{repo}".encode()).hexdigest()
    )[:3]
    for name in ("sample-a", "sample-b"):
        assert [
            row["repo_id"] for row in read_rows(root / f"{name}.parquet")
        ] == expected
    call(
        "aggregate",
        "--sample",
        str(root / "sample-a.parquet"),
        overrides=("--set", "analytics.repo_groups=3"),
    )
    reports = report_directory(analytics_dir)
    assert all(
        row["repository_count"] <= 3
        for row in read_rows(reports / "top_modules.parquet")
    )
    sampled = {
        row["status"]: row["count"]
        for row in read_rows(reports / "coverage.parquet")
        if row["scope"] == "repository_sample"
    }
    assert sampled["python_observed"] == 3
    for name in ("source_files", "python_imports", "toml_dependencies"):
        assert read_rows(reports / f"{name}.parquet") == ungrouped[name]
    selected_cohorts = read_rows(reports / "python_file_counts.parquet")
    depths = [3 if repo == 20 else 2 if repo == 30 else 1 for repo in expected]
    assert {r["python_file_count"]: r["python_observed"] for r in selected_cohorts} == {
        depth: depths.count(depth) for depth in set(depths)
    }
    million = root / "million.parquet"
    call("sample", "--size", "1000000", "--output", str(million))
    assert {row["repo_id"] for row in read_rows(million)} == set(range(10, 61, 10))


def _crash_worker(*_):
    os._exit(71)


_normal_initialize_worker = worker._initialize_worker


def _problematic_parse(language, source):
    from analyzer.parsers import parse_source

    if source == "pass":
        os._exit(73)
    if source.startswith("import json"):
        signal.signal(signal.SIGALRM, signal.SIG_IGN)
        sleep(30)
    return parse_source(language, source)


def _problematic_initializer(*args):
    _normal_initialize_worker(*args)
    worker._parse_source = _problematic_parse


def test_crashed_or_timed_out_source_does_not_discard_other_files(
    tmp_path, corpus, monkeypatch
):
    root = tmp_path / "individual-failures"
    args = [
        *options(root),
        "--set",
        f"dataset.local_dir={corpus}",
        "--set",
        "processing.parse_timeout_seconds=0.2",
    ]
    runner = CliRunner()
    assert runner.invoke(app, [*args, "init"]).exit_code == 0
    monkeypatch.setattr(worker, "_initialize_worker", _problematic_initializer)
    result = runner.invoke(
        app, [*args, "run", "--language", "Python", "--limit-shards", "1"]
    )
    assert result.exit_code == 0, (result.output, result.exception)
    python = checkpoint(root)["Python"]
    assert python["status"] == "COMPLETED"
    rows = {row["content_id"]: row for row in read_rows(python["output_path"])}
    assert rows["empty"]["parse_status"] == "worker_error"
    assert rows["partial"]["parse_status"] == "timeout"
    assert (
        rows["overlap"]["parse_status"] == rows["dynamic"]["parse_status"] == "success"
    )
    assert len(rows) == 7


def test_broken_process_pool_retries_then_recovers(tmp_path, corpus, monkeypatch):
    root = tmp_path / "crashed-study"
    args = [*options(root), "--set", f"dataset.local_dir={corpus}"]
    runner = CliRunner()
    assert runner.invoke(app, [*args, "init"]).exit_code == 0
    with monkeypatch.context() as broken:
        broken.setattr(worker, "_initialize_worker", _crash_worker)
        failed = runner.invoke(
            app, [*args, "run", "--language", "Python", "--limit-shards", "1"]
        )
    assert failed.exit_code == 1, (failed.output, failed.exception)
    python = checkpoint(root)["Python"]
    assert python["status"] == "FAILED"
    assert "Parser process failed after one retry" in python["error"]
    assert not list((root / "results").rglob("*.parquet*"))
    recovered = runner.invoke(
        app, [*args, "retry-failed", "--language", "Python", "--limit-shards", "1"]
    )
    assert recovered.exit_code == 0, (recovered.output, recovered.exception)
    assert checkpoint(root)["Python"]["status"] == "COMPLETED"


def test_terminal_progress_on_same_corpus(tmp_path, corpus):
    root = tmp_path / "tty-study"
    args = [*options(root), "--set", f"dataset.local_dir={corpus}"]
    entrypoint = Path(sys.executable).with_name("analyzer")
    subprocess.run(
        [entrypoint, *args, "init"], capture_output=True, check=True, timeout=10
    )
    master, slave = os.openpty()
    try:
        child = subprocess.Popen(
            [entrypoint, *args, "run", "--language", "Python", "--limit-shards", "1"],
            stdout=slave,
            stderr=slave,
            env={**os.environ, "TERM": "xterm-256color"},
        )
    finally:
        os.close(slave)
    output = bytearray()
    try:
        while select.select([master], [], [], 10)[0]:
            try:
                output.extend(os.read(master, 65536))
            except OSError as exc:
                if exc.errno != errno.EIO:
                    raise
                break
        assert child.wait(timeout=5) == 0, output.decode(errors="replace")
        plain = re.sub(rb"\x1b\[[0-?]*[ -/]*[@-~]", b"", output)
        assert b"Python Ecosystem Analyzer" in plain
        assert b"1 shards completed" in plain
    finally:
        os.close(master)
        if child.poll() is None:
            child.kill()
            child.wait()
