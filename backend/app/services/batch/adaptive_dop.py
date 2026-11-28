"""FINAL_BATCH Section 21 + 64 — adaptive DOP (degree-of-parallelism)
controller.

Pure state machine: given the current DOP state for one source table
and a fresh health observation from the most-recent run, return what
DOP the NEXT run should use.  Callers are responsible for reading the
prior state from `batch_ingest_state` and persisting the decision back.

Doc's promotion / demotion contract:

  start DOP = 1 or 2
  steps = [1, 2, 4]
  sample after each completed run (~30s bucket)
  if any health flag red     → demote 1 step
  if all healthy + gain >=15% → healthy_samples++
    when healthy_samples >= promote_after → promote 1 step
  respect cooldown: no change within `cooldown_seconds` of last change

Never resize a running SeaTunnel job (Section 21 §4) — every decision
applies to the *next* attempt / run, not the current one.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Optional


DEFAULT_STEPS: tuple[int, ...] = (1, 2, 4)
DEFAULT_INITIAL_DOP = 2
DEFAULT_PROMOTE_AFTER_HEALTHY = 3
DEFAULT_DEMOTE_AFTER_BAD = 1
DEFAULT_COOLDOWN_SECONDS = 60
DEFAULT_MIN_GAIN_PCT = 15.0


@dataclass(frozen=True)
class AdaptiveDopPolicy:
    """Knobs for one planning call.

    `steps` must be sorted ascending; the controller walks up / down
    one index at a time.  `min_gain_pct` is a percentage (e.g. 15.0 for
    15%) — throughput below that vs the previous step is treated as
    "not worth the extra pressure" and blocks promotion.
    """
    steps: tuple[int, ...] = DEFAULT_STEPS
    initial_dop: int = DEFAULT_INITIAL_DOP
    promote_after_healthy_samples: int = DEFAULT_PROMOTE_AFTER_HEALTHY
    demote_after_bad_samples: int = DEFAULT_DEMOTE_AFTER_BAD
    cooldown_seconds: float = DEFAULT_COOLDOWN_SECONDS
    min_gain_pct: float = DEFAULT_MIN_GAIN_PCT

    def __post_init__(self) -> None:
        if not self.steps or list(self.steps) != sorted(set(self.steps)):
            raise ValueError(
                "steps must be a non-empty ascending sequence of unique ints"
            )
        if self.initial_dop not in self.steps:
            raise ValueError("initial_dop must be one of steps")
        if self.promote_after_healthy_samples < 1:
            raise ValueError("promote_after_healthy_samples must be >= 1")
        if self.demote_after_bad_samples < 1:
            raise ValueError("demote_after_bad_samples must be >= 1")
        if self.cooldown_seconds < 0:
            raise ValueError("cooldown_seconds must be >= 0")


@dataclass(frozen=True)
class HealthObservation:
    """Health flags harvested from the last completed run.

    Every flag is boolean and defaults to healthy so a partial reporter
    doesn't accidentally cause a demotion.  `gain_pct_vs_previous_step`
    is optional — planner uses it to gate promotion (Section 64 §
    "throughput gain from previous step >= 15%").
    """
    source_cpu_ok: bool = True
    source_io_ok: bool = True
    business_query_p95_ok: bool = True
    no_blocking_wait_alarm: bool = True
    network_ok: bool = True
    minio_ok: bool = True
    seatunnel_backpressure_ok: bool = True
    gain_pct_vs_previous_step: Optional[float] = None

    @property
    def all_green(self) -> bool:
        return all(
            (
                self.source_cpu_ok,
                self.source_io_ok,
                self.business_query_p95_ok,
                self.no_blocking_wait_alarm,
                self.network_ok,
                self.minio_ok,
                self.seatunnel_backpressure_ok,
            )
        )


@dataclass(frozen=True)
class AdaptiveDopDecision:
    """New state the caller must persist.  `changed` tells the caller
    whether to bump `last_dop_change_at` — critical for cooldown."""
    new_dop: int
    healthy_samples: int
    last_gain_pct: Optional[float]
    changed: bool
    reason: str  # short human-readable code for audit/logs


def _step_index(dop: int, steps: tuple[int, ...]) -> int:
    try:
        return steps.index(dop)
    except ValueError:
        # DOP not on the ladder — snap to the highest step <= dop.
        below = [i for i, s in enumerate(steps) if s <= dop]
        if not below:
            return 0
        return below[-1]


def _in_cooldown(
    last_change_at: Optional[datetime],
    now: datetime,
    cooldown_seconds: float,
) -> bool:
    if last_change_at is None or cooldown_seconds <= 0:
        return False
    return now - last_change_at < timedelta(seconds=cooldown_seconds)


def next_dop(
    *,
    current_dop: int,
    healthy_samples: int,
    last_change_at: Optional[datetime],
    observation: HealthObservation,
    policy: AdaptiveDopPolicy,
    now: Optional[datetime] = None,
) -> AdaptiveDopDecision:
    """Pure decision.  See module docstring for the contract."""
    if now is None:
        now = datetime.now(timezone.utc)

    idx = _step_index(current_dop, policy.steps)
    cooldown = _in_cooldown(last_change_at, now, policy.cooldown_seconds)

    # ── Demotion path — health flag red overrides everything (safety) ──
    if not observation.all_green:
        # Respect cooldown for BAD samples too — jittery health signals
        # shouldn't yo-yo the setting.  Ops can force demote by clearing
        # the timestamp manually if they must.
        if cooldown:
            return AdaptiveDopDecision(
                new_dop=current_dop,
                healthy_samples=0,  # bad sample resets counter
                last_gain_pct=None,
                changed=False,
                reason="hold_bad_but_cooldown",
            )
        if idx == 0:
            return AdaptiveDopDecision(
                new_dop=current_dop,
                healthy_samples=0,
                last_gain_pct=None,
                changed=False,
                reason="hold_bad_at_min",
            )
        return AdaptiveDopDecision(
            new_dop=policy.steps[idx - 1],
            healthy_samples=0,
            last_gain_pct=None,
            changed=True,
            reason="demote_bad_observation",
        )

    # ── Promotion path — all green + gain gate ────────────────────────
    gain = observation.gain_pct_vs_previous_step
    gain_ok = gain is None or gain >= policy.min_gain_pct

    if not gain_ok:
        # Healthy but not enough headroom — hold + reset counter so we
        # don't promote from stale healthy samples once headroom returns.
        return AdaptiveDopDecision(
            new_dop=current_dop,
            healthy_samples=0,
            last_gain_pct=gain,
            changed=False,
            reason="hold_gain_below_threshold",
        )

    new_healthy = healthy_samples + 1

    if new_healthy < policy.promote_after_healthy_samples:
        return AdaptiveDopDecision(
            new_dop=current_dop,
            healthy_samples=new_healthy,
            last_gain_pct=gain,
            changed=False,
            reason="hold_accumulating_healthy",
        )

    if cooldown:
        return AdaptiveDopDecision(
            new_dop=current_dop,
            healthy_samples=new_healthy,
            last_gain_pct=gain,
            changed=False,
            reason="hold_promote_but_cooldown",
        )

    if idx >= len(policy.steps) - 1:
        return AdaptiveDopDecision(
            new_dop=current_dop,
            healthy_samples=new_healthy,
            last_gain_pct=gain,
            changed=False,
            reason="hold_promote_at_max",
        )

    # Promote one step + reset healthy counter (new baseline).
    return AdaptiveDopDecision(
        new_dop=policy.steps[idx + 1],
        healthy_samples=0,
        last_gain_pct=gain,
        changed=True,
        reason="promote_all_green",
    )
