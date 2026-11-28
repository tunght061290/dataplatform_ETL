"""FINAL_BATCH Section 18 — bytes-based work-unit sizing.

Pure computation utilities: given historical throughput and a target
per-chunk duration, decide how many bytes (and therefore roughly how
many rows) the next work unit should extract.  No DB, no I/O — the
planner layer wires this together with `IngestThroughputEwmaRepo`.

Contract:

  next_chunk_bytes = clamp(
      EWMA(bytes_per_sec) * target_chunk_seconds,
      lo = EWMA(bytes_per_sec) * min_chunk_seconds,
      hi = EWMA(bytes_per_sec) * max_chunk_seconds,
  )

The EWMA is updated on every completed extract:

  new_ewma = alpha * observed + (1 - alpha) * prev_ewma

`alpha` defaults to 0.3 — favours recent samples enough to react to a
source-load change within ~3 runs, but not so hot that a single outlier
run derails the estimate.

Fallback path — when no EWMA is available yet (first run of a new
table), planner projects bytes from an estimated row width; a
`ProjectedThroughput` helper is provided.
"""
from __future__ import annotations

from dataclasses import dataclass


# Sensible defaults if the caller doesn't supply overrides.  Keep in
# sync with Section 18 spec block.
DEFAULT_TARGET_CHUNK_SECONDS = 120
DEFAULT_MIN_CHUNK_SECONDS = 45
DEFAULT_MAX_CHUNK_SECONDS = 300
DEFAULT_WORK_UNITS_PER_READER_TARGET = 8
DEFAULT_EWMA_ALPHA = 0.3


@dataclass(frozen=True)
class ChunkSizePolicy:
    """Runtime knobs for one planning decision.

    Kept as a small immutable value so a caller can construct one from
    `settings` once and pass it around without shipping the whole config
    everywhere.
    """
    target_chunk_seconds: float = DEFAULT_TARGET_CHUNK_SECONDS
    min_chunk_seconds: float = DEFAULT_MIN_CHUNK_SECONDS
    max_chunk_seconds: float = DEFAULT_MAX_CHUNK_SECONDS
    work_units_per_reader_target: int = DEFAULT_WORK_UNITS_PER_READER_TARGET
    ewma_alpha: float = DEFAULT_EWMA_ALPHA

    def __post_init__(self) -> None:
        # Cheap invariants so an operator can't set nonsense in .env.
        if not (0 < self.ewma_alpha < 1):
            raise ValueError("ewma_alpha must be strictly between 0 and 1")
        if not (
            0 < self.min_chunk_seconds
            <= self.target_chunk_seconds
            <= self.max_chunk_seconds
        ):
            raise ValueError(
                "chunk seconds must satisfy 0 < min <= target <= max"
            )
        if self.work_units_per_reader_target < 1:
            raise ValueError("work_units_per_reader_target must be >= 1")


@dataclass(frozen=True)
class ChunkSizeDecision:
    """Result of one sizing call.  Callers should log this verbatim so
    ops can trace why a particular chunk-bytes was picked."""
    chunk_bytes: int
    lo_bytes: int
    hi_bytes: int
    ewma_bytes_per_sec: float | None
    source: str  # "ewma" | "projected" | "fallback"


def update_ewma(
    previous_ewma: float | None,
    observed: float,
    *,
    alpha: float = DEFAULT_EWMA_ALPHA,
) -> float:
    """Exponentially-weighted moving average.  `previous_ewma=None`
    seeds the series with `observed` so the first sample is trusted
    fully — a Bayesian would prefer a prior, but for throughput series
    with no obvious prior this is the most operator-legible seed."""
    if observed < 0:
        raise ValueError("observed sample must be non-negative")
    if previous_ewma is None:
        return float(observed)
    if not (0 < alpha < 1):
        raise ValueError("alpha must be strictly between 0 and 1")
    return alpha * observed + (1.0 - alpha) * previous_ewma


def decide_chunk_bytes(
    *,
    ewma_bytes_per_sec: float | None,
    policy: ChunkSizePolicy,
    projected_avg_row_width: float | None = None,
    estimated_rows: int | None = None,
    fallback_chunk_bytes: int = 64 * 1024 * 1024,  # 64 MiB
) -> ChunkSizeDecision:
    """Pick the next chunk-bytes.

    Priority:
      1. EWMA — if we have historical throughput, size = EWMA * target
         clamped to [EWMA * min, EWMA * max].
      2. Projected — if we know estimated_rows + avg_row_width, use
         min(projected total bytes, target chunk bytes at some safe
         throughput assumption). Currently reduces to a heuristic of
         `estimated_rows * width` when the total fits, otherwise the
         fallback.
      3. Fallback — a fixed 64 MiB when we know nothing.  The planner
         will still fetch samples on this run and next call will use
         EWMA.

    All three paths return the same ChunkSizeDecision shape so the
    caller can log it uniformly.
    """
    if ewma_bytes_per_sec is not None and ewma_bytes_per_sec > 0:
        target = ewma_bytes_per_sec * policy.target_chunk_seconds
        lo = ewma_bytes_per_sec * policy.min_chunk_seconds
        hi = ewma_bytes_per_sec * policy.max_chunk_seconds
        clamped = max(lo, min(hi, target))
        return ChunkSizeDecision(
            chunk_bytes=int(clamped),
            lo_bytes=int(lo),
            hi_bytes=int(hi),
            ewma_bytes_per_sec=ewma_bytes_per_sec,
            source="ewma",
        )

    if (
        estimated_rows is not None
        and projected_avg_row_width is not None
        and estimated_rows > 0
        and projected_avg_row_width > 0
    ):
        projected_bytes = int(estimated_rows * projected_avg_row_width)
        # Cap projected at fallback ceiling so a huge first-time table
        # doesn't launch a monster chunk on projection alone.
        return ChunkSizeDecision(
            chunk_bytes=min(projected_bytes, fallback_chunk_bytes),
            lo_bytes=min(projected_bytes, fallback_chunk_bytes),
            hi_bytes=min(projected_bytes, fallback_chunk_bytes),
            ewma_bytes_per_sec=None,
            source="projected",
        )

    return ChunkSizeDecision(
        chunk_bytes=fallback_chunk_bytes,
        lo_bytes=fallback_chunk_bytes,
        hi_bytes=fallback_chunk_bytes,
        ewma_bytes_per_sec=None,
        source="fallback",
    )


def observed_bytes_per_sec(bytes_written: int, elapsed_seconds: float) -> float:
    """Convert one raw sample into a throughput number.  Rejects zero-
    or-negative elapsed since that either means an aborted job or a
    clock-skew bug — planner should not learn from those."""
    if elapsed_seconds <= 0:
        raise ValueError("elapsed_seconds must be positive")
    if bytes_written < 0:
        raise ValueError("bytes_written must be non-negative")
    return float(bytes_written) / float(elapsed_seconds)
