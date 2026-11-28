"""Unit tests for FINAL_BATCH Section 21+64 adaptive DOP state machine."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest

from app.services.batch.adaptive_dop import (
    AdaptiveDopPolicy,
    HealthObservation,
    next_dop,
)


NOW = datetime(2026, 8, 14, 12, 0, 0, tzinfo=timezone.utc)


def _default_policy(**overrides) -> AdaptiveDopPolicy:
    kwargs = dict(
        steps=(1, 2, 4),
        initial_dop=2,
        promote_after_healthy_samples=3,
        demote_after_bad_samples=1,
        cooldown_seconds=60,
        min_gain_pct=15.0,
    )
    kwargs.update(overrides)
    return AdaptiveDopPolicy(**kwargs)


# ── Policy invariants ────────────────────────────────────────────────


def test_policy_rejects_unordered_steps():
    with pytest.raises(ValueError, match="ascending"):
        AdaptiveDopPolicy(steps=(2, 1, 4), initial_dop=1)


def test_policy_rejects_initial_not_on_ladder():
    with pytest.raises(ValueError, match="initial_dop"):
        AdaptiveDopPolicy(steps=(1, 2, 4), initial_dop=3)


def test_policy_rejects_negative_cooldown():
    with pytest.raises(ValueError, match="cooldown_seconds"):
        AdaptiveDopPolicy(cooldown_seconds=-1)


# ── Demotion path ────────────────────────────────────────────────────


def test_demote_on_any_red_flag():
    obs = HealthObservation(source_cpu_ok=False)
    d = next_dop(
        current_dop=4,
        healthy_samples=2,
        last_change_at=None,
        observation=obs,
        policy=_default_policy(),
        now=NOW,
    )
    assert d.new_dop == 2
    assert d.healthy_samples == 0
    assert d.changed is True
    assert d.reason == "demote_bad_observation"


def test_demote_holds_at_min_step():
    obs = HealthObservation(minio_ok=False)
    d = next_dop(
        current_dop=1,
        healthy_samples=0,
        last_change_at=None,
        observation=obs,
        policy=_default_policy(),
        now=NOW,
    )
    assert d.new_dop == 1
    assert d.changed is False
    assert d.reason == "hold_bad_at_min"


def test_demotion_respects_cooldown():
    obs = HealthObservation(seatunnel_backpressure_ok=False)
    last = NOW - timedelta(seconds=30)  # inside cooldown_seconds=60
    d = next_dop(
        current_dop=4,
        healthy_samples=2,
        last_change_at=last,
        observation=obs,
        policy=_default_policy(),
        now=NOW,
    )
    assert d.new_dop == 4  # unchanged
    assert d.healthy_samples == 0  # bad sample resets counter still
    assert d.changed is False
    assert d.reason == "hold_bad_but_cooldown"


# ── Promotion path ───────────────────────────────────────────────────


def test_promote_needs_healthy_samples_threshold():
    obs = HealthObservation(gain_pct_vs_previous_step=30.0)
    # 1 healthy sample not enough (threshold=3)
    d = next_dop(
        current_dop=2,
        healthy_samples=0,
        last_change_at=None,
        observation=obs,
        policy=_default_policy(),
        now=NOW,
    )
    assert d.new_dop == 2
    assert d.healthy_samples == 1
    assert d.changed is False
    assert d.reason == "hold_accumulating_healthy"


def test_promote_fires_when_threshold_met():
    obs = HealthObservation(gain_pct_vs_previous_step=30.0)
    # 2 healthy samples + this one = 3 → promote
    d = next_dop(
        current_dop=2,
        healthy_samples=2,
        last_change_at=None,
        observation=obs,
        policy=_default_policy(),
        now=NOW,
    )
    assert d.new_dop == 4
    assert d.healthy_samples == 0  # reset after promotion
    assert d.changed is True
    assert d.reason == "promote_all_green"


def test_promote_holds_at_max_step():
    obs = HealthObservation(gain_pct_vs_previous_step=50.0)
    d = next_dop(
        current_dop=4,
        healthy_samples=2,
        last_change_at=None,
        observation=obs,
        policy=_default_policy(),
        now=NOW,
    )
    assert d.new_dop == 4
    assert d.healthy_samples == 3
    assert d.changed is False
    assert d.reason == "hold_promote_at_max"


def test_promote_blocked_by_low_gain():
    obs = HealthObservation(gain_pct_vs_previous_step=10.0)  # below 15% floor
    d = next_dop(
        current_dop=2,
        healthy_samples=2,
        last_change_at=None,
        observation=obs,
        policy=_default_policy(),
        now=NOW,
    )
    assert d.new_dop == 2
    assert d.healthy_samples == 0  # reset — don't carry stale healthy count
    assert d.changed is False
    assert d.reason == "hold_gain_below_threshold"


def test_promotion_respects_cooldown():
    obs = HealthObservation(gain_pct_vs_previous_step=40.0)
    last = NOW - timedelta(seconds=30)
    d = next_dop(
        current_dop=2,
        healthy_samples=2,
        last_change_at=last,
        observation=obs,
        policy=_default_policy(),
        now=NOW,
    )
    assert d.new_dop == 2
    assert d.changed is False
    assert d.reason == "hold_promote_but_cooldown"


def test_promotion_allowed_after_cooldown():
    obs = HealthObservation(gain_pct_vs_previous_step=40.0)
    last = NOW - timedelta(seconds=120)  # well past cooldown
    d = next_dop(
        current_dop=2,
        healthy_samples=2,
        last_change_at=last,
        observation=obs,
        policy=_default_policy(),
        now=NOW,
    )
    assert d.new_dop == 4
    assert d.changed is True


def test_gain_none_is_ignored_only_first_promotion_step():
    """No prior data (gain=None) shouldn't block promotion off the
    initial DOP — otherwise a fresh table can never grow."""
    obs = HealthObservation(gain_pct_vs_previous_step=None)
    d = next_dop(
        current_dop=1,
        healthy_samples=2,
        last_change_at=None,
        observation=obs,
        policy=_default_policy(),
        now=NOW,
    )
    assert d.new_dop == 2
    assert d.changed is True


def test_non_ladder_dop_snaps_to_next_lower_step():
    """Defensive: if ops manually set dop=3 (not on ladder), controller
    should still work — demote to 2, promote to 4."""
    obs = HealthObservation(seatunnel_backpressure_ok=False)
    d = next_dop(
        current_dop=3,
        healthy_samples=0,
        last_change_at=None,
        observation=obs,
        policy=_default_policy(),
        now=NOW,
    )
    # idx of 3 snaps to 2's index (=1); demote to steps[0]=1
    assert d.new_dop == 1
    assert d.changed is True
