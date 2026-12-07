import sys

import pytest

from analyzer.validation import compare, profile


def test_spearman_reranks_shared_packages_with_average_ties():
    result = compare(
        {"django": 20, "numpy": 20, "pytest": 10, "left_only": 500},
        {"django": 10, "numpy": 10, "pytest": 20, "right_only": 500},
    )
    assert result["shared_packages"] == 3
    assert result["spearman_shared"] == pytest.approx(-1)
    assert result["top_20_overlap"] == result["top_100_overlap"] == 3


def test_missing_or_constant_rank_is_not_negative_evidence():
    assert compare({"a": 3}, {"b": 3})["spearman_shared"] is None
    assert compare({"a": 3, "b": 3}, {"a": 9, "b": 1})["spearman_shared"] is None


def test_top_overlap_has_deterministic_cutoff_ties():
    left = {f"p{i:03d}": 1 for i in range(130)}
    right = {f"p{i:03d}": 1 for i in reversed(range(10, 140))}
    result = compare(left, right)
    assert result["top_20_overlap"] == 10
    assert result["top_100_overlap"] == 90


def test_profile_captures_final_disk_after_process_disappears(tmp_path):
    directory = tmp_path / "results"
    directory.mkdir()
    target = directory / "final.parquet"
    stats = profile(
        tmp_path,
        [
            sys.executable,
            "-c",
            "from pathlib import Path; import sys; Path(sys.argv[1]).write_bytes(bytes(4096))",
            str(target),
        ],
        2**20,
        2**30,
        0,
    )
    assert stats["returncode"] == 0 and stats["blocked"] is None
    assert stats["peak_results_bytes"] == 4096
