from pathlib import Path

import duckdb
import pytest

from analyzer.analytics._database import parquet_source
from analyzer.analytics.aggregation import aggregate
from analyzer.analytics.audit import (
    _DISTRIBUTIONS,
    _ORACLE,
    _QUANTILES,
    _TOP_FILES,
    audit,
    package_audit,
)
from analyzer.analytics.export import write_outputs
from analyzer.analytics.generation import diagnostic_directory, report_directory
from analyzer.config import Analytics, Config, Storage


@pytest.mark.parametrize("groups", [1, 3])
def test_audit_expands_independently_and_only_drops_unsupported_repos(groups):
    with duckdb.connect(config={"threads": "2"}) as db:
        db.execute("""
            CREATE TABLE audit_files AS
            WITH roots AS (SELECT [
                {'root_module': 'django', 'is_relative': false},
                {'root_module': 'numpy', 'is_relative': false}
            ] AS roots)
            SELECT 'shared' AS content_id, 123::BIGINT AS size_bytes, 'success' AS parse_status,
                   range(1, 10002) AS repos, 10001::BIGINT AS fanout, roots FROM roots
            UNION ALL SELECT 'small', 42, 'success', [1, 2], 2, roots FROM roots
            """)
        assert db.execute(_ORACLE).fetchone() == (2, 132, 0)
        parquet_source(db, "manifests", [])
        package_audit(db, [2, 10_000], groups, reference=True)
        assert db.execute(
            "SELECT sum(repositories) FROM audit_root_counts WHERE root_module = 'django'"
        ).fetchone() == (10001,)
        rows = db.execute("""SELECT scenario, repository_count, eligible_baseline, eligible_filtered
                             FROM sensitivity WHERE package = 'django' ORDER BY scenario""").fetchall()
        assert rows == [
            ("baseline", 10001, 10001, 10001),
            ("max_10000", 2, 10001, 2),
            ("max_2", 2, 10001, 2),
        ]
        assert db.execute(
            f"SELECT repos FROM ({_TOP_FILES}) WHERE root_module = 'django' AND position = 1"
        ).fetchall() == [(10001,)]
        assert db.execute(
            f"SELECT p50, maximum FROM ({_QUANTILES}) WHERE metric = 'repos_per_file'"
        ).fetchall() == [(2, 10001)]
        assert db.execute(
            f"SELECT p50, maximum FROM ({_QUANTILES}) WHERE metric = 'files_per_repo'"
        ).fetchall() == [(1, 2)]
        assert db.execute(
            f"SELECT sum(observations) FROM ({_DISTRIBUTIONS}) WHERE metric = 'files_per_repo'"
        ).fetchone() == (10001,)


def test_audit_publication_pins_core_and_preserves_trajectory_after_pruning(
    tmp_path, monkeypatch
):
    root = tmp_path / "analytics"
    config = Config(
        storage=Storage(analytics_dir=root),
        analytics=Analytics(
            threads=1, retain_generations=1, temp_directory=tmp_path / "spill"
        ),
    )

    class CompletedShards:
        def __init__(self):
            self.python = []

        def completed_outputs(self):
            return {"python": self.python, "manifests": []}

        def completed_provenance(self):
            return [
                {"artifact_key": path.name, "source": {"language": "Python"}}
                for path in self.python
            ]

        def status(self):
            return [
                {
                    "language": "Python",
                    "status": "COMPLETED",
                    "processed_rows": 1,
                    "failed_rows": 0,
                }
                for _ in self.python
            ]

    state = CompletedShards()

    def checkpoint(index):
        shard = tmp_path / f"python-{index}.parquet"
        with duckdb.connect(config={"threads": "1"}) as connection:
            write_outputs(
                connection,
                {
                    shard: f"""
                    SELECT '{index}' AS content_id, 12::BIGINT AS size_bytes,
                           [{index}::BIGINT] AS repo_ids, 'success' AS parse_status, 'ast' AS parser,
                           [{{'root_module': 'numpy', 'module_path': 'numpy',
                              'is_dynamic': false, 'is_type_checking': false,
                              'imported_symbol': NULL::VARCHAR, 'is_relative': false}}] AS imports
                """
                },
                "parquet",
            )
        state.python.append(shard)
        aggregate(config, state)
        return report_directory(root)

    first_core = checkpoint(1)
    first = audit(config, state)
    second_core = checkpoint(2)
    original_replace = Path.replace

    def interrupt(path, target):
        if target == root / "DIAGNOSTICS_CURRENT":
            raise OSError("interrupted before activating diagnostics")
        return original_replace(path, target)

    with monkeypatch.context() as patch:
        patch.setattr(Path, "replace", interrupt)
        with pytest.raises(OSError, match="interrupted before activating diagnostics"):
            audit(config, state)
        assert diagnostic_directory(root, first_core, verify=True) == first
        with pytest.raises(FileNotFoundError, match="No diagnostics for core"):
            diagnostic_directory(root, second_core)

    second = audit(config, state)
    assert diagnostic_directory(root, second_core) == second
    assert not first.exists()
    third_core = checkpoint(3)
    third = audit(config, state)
    assert not second.exists()
    assert audit(config, state) == third
    assert diagnostic_directory(root, third_core, verify=True) == third
    with duckdb.connect(config={"threads": "1"}) as connection:
        assert connection.execute(
            """SELECT python_shards, repository_count FROM read_parquet(?)
               WHERE package = 'numpy' ORDER BY python_shards""",
            [str(third / "trajectory.parquet")],
        ).fetchall() == [(1, 1), (2, 2), (3, 3)]
