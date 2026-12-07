import duckdb
import pytest

from analyzer.analytics._database import parquet_source
from analyzer.analytics.audit import (
    _DISTRIBUTIONS,
    _ORACLE,
    _QUANTILES,
    _TOP_FILES,
    package_audit,
)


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
