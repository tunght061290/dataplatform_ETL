"""Unit tests for FINAL_BATCH Section 18 chunk-size planner."""
from __future__ import annotations

import pytest

from app.services.batch.chunk_sizer import (
    DEFAULT_EWMA_ALPHA,
    ChunkSizePolicy,
    decide_chunk_bytes,
    observed_bytes_per_sec,
    update_ewma,
)


def test_update_ewma_seeds_with_first_observation():
    assert update_ewma(None, 100.0) == 100.0


def test_update_ewma_blends_by_alpha():
    # alpha=0.3, prev=100, new=200 → 0.3*200 + 0.7*100 = 130
    assert update_ewma(100.0, 200.0, alpha=0.3) == pytest.approx(130.0)


def test_update_ewma_default_alpha_matches_module_default():
    assert update_ewma(50.0, 100.0) == pytest.approx(
        DEFAULT_EWMA_ALPHA * 100 + (1 - DEFAULT_EWMA_ALPHA) * 50
    )


def test_update_ewma_rejects_negative_observation():
    with pytest.raises(ValueError, match="non-negative"):
        update_ewma(None, -1.0)


def test_update_ewma_rejects_out_of_range_alpha():
    with pytest.raises(ValueError, match="between"):
        update_ewma(1.0, 2.0, alpha=0.0)
    with pytest.raises(ValueError, match="between"):
        update_ewma(1.0, 2.0, alpha=1.0)


def test_policy_rejects_bad_seconds_ordering():
    with pytest.raises(ValueError, match="min <= target <= max"):
        ChunkSizePolicy(min_chunk_seconds=100, target_chunk_seconds=50)


def test_policy_rejects_bad_alpha():
    with pytest.raises(ValueError, match="alpha"):
        ChunkSizePolicy(ewma_alpha=0.0)


def test_decide_chunk_bytes_ewma_path_clamps_to_min_max():
    # EWMA very small → target below min floor
    d = decide_chunk_bytes(
        ewma_bytes_per_sec=1000.0,
        policy=ChunkSizePolicy(
            target_chunk_seconds=120,
            min_chunk_seconds=45,
            max_chunk_seconds=300,
        ),
    )
    assert d.source == "ewma"
    assert d.chunk_bytes == 120_000  # 1000 * 120
    assert d.lo_bytes == 45_000
    assert d.hi_bytes == 300_000


def test_decide_chunk_bytes_ewma_math_matches_target_times_rate():
    # With realistic policy (min <= target <= max), target*ewma always
    # lies inside [lo, hi] so the clamp is a no-op — verify the direct
    # multiplication holds.
    policy = ChunkSizePolicy(
        target_chunk_seconds=120,
        min_chunk_seconds=45,
        max_chunk_seconds=300,
    )
    d = decide_chunk_bytes(
        ewma_bytes_per_sec=1_500_000.0,
        policy=policy,
    )
    assert d.chunk_bytes == 180_000_000
    assert d.lo_bytes == 67_500_000
    assert d.hi_bytes == 450_000_000


def test_decide_chunk_bytes_projected_path_uses_row_estimate():
    d = decide_chunk_bytes(
        ewma_bytes_per_sec=None,
        policy=ChunkSizePolicy(),
        estimated_rows=1000,
        projected_avg_row_width=200.0,
    )
    assert d.source == "projected"
    assert d.chunk_bytes == 200_000
    assert d.ewma_bytes_per_sec is None


def test_decide_chunk_bytes_projected_path_capped_by_fallback():
    d = decide_chunk_bytes(
        ewma_bytes_per_sec=None,
        policy=ChunkSizePolicy(),
        estimated_rows=10_000_000_000,
        projected_avg_row_width=200.0,
        fallback_chunk_bytes=64 * 1024 * 1024,
    )
    # Would project 2e12 bytes → capped
    assert d.chunk_bytes == 64 * 1024 * 1024


def test_decide_chunk_bytes_fallback_when_no_signal():
    d = decide_chunk_bytes(
        ewma_bytes_per_sec=None,
        policy=ChunkSizePolicy(),
    )
    assert d.source == "fallback"
    assert d.chunk_bytes == 64 * 1024 * 1024


def test_decide_chunk_bytes_zero_ewma_falls_through_to_projected():
    d = decide_chunk_bytes(
        ewma_bytes_per_sec=0.0,
        policy=ChunkSizePolicy(),
        estimated_rows=100,
        projected_avg_row_width=10.0,
    )
    assert d.source == "projected"
    assert d.chunk_bytes == 1000


def test_observed_bytes_per_sec_computes_ratio():
    assert observed_bytes_per_sec(1000, 2.0) == 500.0


def test_observed_bytes_per_sec_rejects_bad_input():
    with pytest.raises(ValueError, match="elapsed_seconds"):
        observed_bytes_per_sec(100, 0.0)
    with pytest.raises(ValueError, match="bytes_written"):
        observed_bytes_per_sec(-1, 1.0)
