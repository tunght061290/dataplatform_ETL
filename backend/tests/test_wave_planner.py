"""Packing a pipeline's tables into waves that fit the source's session budget.

Zeta starts every source vertex at once, so a job holds one session per table
at minimum. Oracle caps SESSIONS_PER_USER at 5 on one of our sources, which is
why twelve tables could not be one pipeline: the run died with ORA-02391 after
the targets were already truncated. Waves let the pipeline stay one object and
still respect the ceiling.
"""
from __future__ import annotations

import json
from types import SimpleNamespace
from uuid import uuid4

import pytest

from app.models.connection import Connection
from app.models.pipeline import Pipeline
from app.models.pipeline_table import PipelineTable
from app.services.codegen import wave_planner as wp
from app.services.codegen.seatunnel_generator import generate_seatunnel_waves


def _t(name: str) -> SimpleNamespace:
    return SimpleNamespace(source_table=name)


def _widths(waves, plan):
    width = {id(t): w for t, w in plan}
    return [sum(width[id(t)] for t in wave) for wave in waves]


# ─── Packing ─────────────────────────────────────────────────────────────
def test_everything_fitting_stays_one_wave() -> None:
    plan = [(_t("a"), 2), (_t("b"), 2), (_t("c"), 1)]

    assert len(wp.pack_waves(plan, budget=5)) == 1


def test_twelve_single_reader_tables_split_by_the_budget() -> None:
    """The live shape: TTS cũ, twelve tables, Oracle allows five sessions."""
    plan = [(_t(f"t{i}"), 1) for i in range(12)]

    waves = wp.pack_waves(plan, budget=5)

    assert [len(w) for w in waves] == [5, 5, 2]
    assert sum(len(w) for w in waves) == 12


def test_no_wave_exceeds_the_budget() -> None:
    plan = [(_t("heavy"), 4), (_t("mid"), 3), (_t("a"), 1), (_t("b"), 1)]

    waves = wp.pack_waves(plan, budget=5)

    assert all(width <= 5 for width in _widths(waves, plan))


def test_a_wide_table_shares_a_wave_when_there_is_room() -> None:
    """Widest-first must still fill a wave, not reserve one per big table."""
    plan = [(_t("a"), 1), (_t("b"), 1), (_t("wide"), 3)]

    waves = wp.pack_waves(plan, budget=5)

    assert len(waves) == 1
    assert {t.source_table for t in waves[0]} == {"a", "b", "wide"}


def test_widest_first_never_needs_more_waves_than_declared_order() -> None:
    """First-fit on a descending order is the reason to sort at all."""
    plan = [(_t("a"), 2), (_t("b"), 3), (_t("c"), 3), (_t("d"), 2)]

    def first_fit_in_order(items, budget):
        waves, loads = [], []
        for table, width in items:
            for i, load in enumerate(loads):
                if load + width <= budget:
                    waves[i].append(table)
                    loads[i] = load + width
                    break
            else:
                waves.append([table])
                loads.append(width)
        return waves

    assert len(wp.pack_waves(plan, budget=5)) <= len(
        first_fit_in_order(plan, 5)
    )


def test_a_table_wider_than_the_budget_still_gets_a_wave() -> None:
    """Refusing an impossible config is the reader guard's job, not ours."""
    plan = [(_t("huge"), 9), (_t("small"), 1)]

    waves = wp.pack_waves(plan, budget=5)

    assert sum(len(w) for w in waves) == 2
    assert any(len(w) == 1 and w[0].source_table == "huge" for w in waves)


def test_every_table_appears_exactly_once() -> None:
    plan = [(_t(f"t{i}"), (i % 4) + 1) for i in range(20)]

    waves = wp.pack_waves(plan, budget=6)
    seen = [t.source_table for wave in waves for t in wave]

    assert sorted(seen) == sorted(t.source_table for t, _ in plan)
    assert len(seen) == len(set(seen))


@pytest.mark.parametrize("budget", [0, -1])
def test_a_nonsense_budget_falls_back_to_one(budget: int) -> None:
    plan = [(_t("a"), 1), (_t("b"), 1)]

    assert len(wp.pack_waves(plan, budget=budget)) == 2


# ─── Ordering ────────────────────────────────────────────────────────────
def test_each_wave_returns_to_the_declared_table_order() -> None:
    """`src_t0` must mean the same table between two runs of one config."""
    tables = [_t("a"), _t("b"), _t("c"), _t("d")]
    plan = [(tables[0], 1), (tables[1], 4), (tables[2], 1), (tables[3], 1)]

    waves = wp.restore_table_order(wp.pack_waves(plan, budget=5), tables)

    for wave in waves:
        names = [t.source_table for t in wave]
        assert names == sorted(names)


# ─── Budget resolution ───────────────────────────────────────────────────
def test_the_source_profile_outranks_the_configured_pool() -> None:
    conn = SimpleNamespace(max_pool_size=20)

    assert wp.effective_session_budget(conn, 20, profile_limit=5) == 4


def test_a_hard_profile_ceiling_keeps_a_session_in_reserve() -> None:
    """Planning to the exact limit assumes nothing else touches the account.

    When that assumption breaks the run does not merely slow down: ORA-02391
    lands after the targets are truncated, so the serving tables are already
    empty. One spare session costs at most one extra wave.
    """
    conn = SimpleNamespace(max_pool_size=20)

    assert wp.effective_session_budget(conn, 20, profile_limit=5) == 5 - 1
    assert wp.effective_session_budget(conn, 20, profile_limit=2) == 1


def test_the_reserve_never_drives_the_budget_below_one() -> None:
    conn = SimpleNamespace(max_pool_size=20)

    assert wp.effective_session_budget(conn, 20, profile_limit=1) == 1


def test_the_smallest_ceiling_wins() -> None:
    conn = SimpleNamespace(max_pool_size=4)

    assert wp.effective_session_budget(conn, 20, profile_limit=10) == 4
    assert wp.effective_session_budget(conn, 2, profile_limit=10) == 2


def test_no_profile_limit_leaves_the_local_settings_in_charge() -> None:
    conn = SimpleNamespace(max_pool_size=6)

    assert wp.effective_session_budget(conn, 20, profile_limit=None) == 6


# ─── End to end through the generator ────────────────────────────────────
def _conn(max_pool_size: int, limit) -> Connection:
    return Connection(
        name="tts_cu", slug="tts", db_type="oracle", host="h", port=1521,
        database_name="ttsdb", username="TTS_COE_view",
        encrypted_password=b"x", password_iv=b"x", ssl_enabled=False,
        conn_timeout=10, max_pool_size=max_pool_size, roles=["source"],
        last_test_status="untested",
        extra={"source_sessions_per_user": limit},
    )


def _pipe() -> Pipeline:
    return Pipeline(
        name="tts_all", description=None, source_connection_id=uuid4(),
        source_schema="QLSCDV", source_table="T0", sink_database="raw_daily",
        sink_schema=None, sink_table="TTS_T0", sync_mode="full_load",
        watermark_column=None, field_mappings=[], where_filter=None,
        batch_size=5000, partition_column=None, parallelism=1,
        error_handling="abort_job", schedule_type="manual", cron_expression=None,
        retry_count=0, retry_interval_minutes=5, status="draft", version=1,
    )


def _tables(n: int) -> list[PipelineTable]:
    return [
        PipelineTable(
            source_schema="QLSCDV", source_table=f"T{i}", sink_table=f"TTS_T{i}",
            field_mappings=[], where_filter=None, sync_mode="full_load",
            delete_handling="none", ordinal=i,
        )
        for i in range(n)
    ]


def test_twelve_tables_on_a_five_session_source_render_as_waves() -> None:
    """This exact configuration used to be impossible to run at all."""
    hocons = generate_seatunnel_waves(
        _pipe(), _conn(20, 5), _tables(12), use_iceberg=False,
    )

    assert len(hocons) > 1
    for raw in hocons:
        cfg = json.loads(raw)
        readers = sum(int(s.get("parallelism") or 1) for s in cfg["source"])
        # Strictly under the profile ceiling, not merely at it: see
        # `test_a_hard_profile_ceiling_keeps_a_session_in_reserve`.
        assert readers < 5


def test_all_twelve_tables_are_still_loaded_exactly_once() -> None:
    hocons = generate_seatunnel_waves(
        _pipe(), _conn(20, 5), _tables(12), use_iceberg=False,
    )

    sinks = [
        sink["table"]
        for raw in hocons
        for sink in json.loads(raw)["sink"]
    ]
    assert sorted(sinks) == sorted(f"TTS_T{i}" for i in range(12))


def test_a_pipeline_that_fits_renders_a_single_unchanged_job() -> None:
    """The existing production path must not change shape for small pipelines."""
    from app.services.codegen.seatunnel_generator import (
        generate_seatunnel_hocon_for_tables,
    )

    conn, pipe, tables = _conn(20, None), _pipe(), _tables(3)
    waves = generate_seatunnel_waves(pipe, conn, tables, use_iceberg=False)
    single = generate_seatunnel_hocon_for_tables(
        pipe, conn, tables, use_iceberg=False
    )

    assert len(waves) == 1
    assert waves[0] == single


# ─── Which side effects a later wave must not repeat ─────────────────────
def _source_lines() -> list[str]:
    from pathlib import Path

    import orchestration.assets.seatunnel as mod

    return Path(mod.__file__).read_text().split("\n")


def _guarded_line_for(needle: str) -> str:
    """Return the `if` line that gates the statement containing `needle`.

    Reads the source rather than executing the op: `_run_ingest` needs a live
    Dagster context, SeaTunnel and two databases, so the property worth pinning
    cheaply is that these destructive steps sit behind the first-wave gate.
    """
    lines = _source_lines()
    index = next(i for i, line in enumerate(lines) if needle in line)
    for candidate in range(index, max(0, index - 12), -1):
        if "is_first_wave" in lines[candidate]:
            return lines[candidate]
    return lines[index]


def test_truncate_only_runs_on_the_first_wave() -> None:
    """The wave test lost 21.5M rows when wave 2 truncated them away."""
    assert "is_first_wave" in _guarded_line_for(
        "if (truncate_targets or legacy_full_load)"
    )


def test_range_staging_is_created_only_on_the_first_wave() -> None:
    """Recreating the staging table in wave 2 would drop what wave 1 staged."""
    assert "is_first_wave" in _guarded_line_for("range_mapping = await _range_replace.prepare(")


@pytest.mark.parametrize(
    "needle",
    [
        "await db.mark_running(cfg.pipeline_run_id)",
        "added = await prepare_singlestore_targets(",
        "capacity = await check_singlestore_pretruncate_health()",
    ],
)
def test_run_level_setup_only_happens_once(needle: str) -> None:
    """Marking the run started or reshaping targets is per run, not per wave."""
    assert "is_first_wave" in _guarded_line_for(needle)


def _enclosing_if(needle: str) -> str:
    """The nearest `if` above the statement containing `needle`."""
    lines = _source_lines()
    index = next(i for i, line in enumerate(lines) if needle in line)
    for candidate in range(index, max(0, index - 20), -1):
        if lines[candidate].lstrip().startswith("if "):
            return lines[candidate]
    raise AssertionError(f"no enclosing `if` found for {needle!r}")


def test_an_intermediate_wave_does_not_release_the_runs_targets() -> None:
    """A wave handing off is not a crash, and must not be cleaned up as one.

    The release in `finally` exists for a worker that dies mid-load. A
    successful non-last wave reaches it too, on the way to letting the next
    wave run, and used to stamp every target the run still owned as failed —
    clearing ownership, so the final promote (which matches on ownership)
    skipped them. Observed on TTS_CU_FULLLOAD_ALL: the run reported success
    while four serving tables silently kept the previous day's load.
    """
    guard = _enclosing_if("Full-load worker exited before target reached READY")

    assert "handing_off_to_next_wave" in guard


def test_the_handoff_flag_is_set_where_the_wave_hands_off() -> None:
    """The guard above is only worth anything if the flag is actually set."""
    lines = _source_lines()
    flag = next(
        i for i, line in enumerate(lines)
        if line.strip() == "handing_off_to_next_wave = True"
    )
    following = "\n".join(lines[flag:flag + 30])

    assert "is_last_wave" in "\n".join(lines[max(0, flag - 6):flag])
    assert "wave_table_metrics" in following


def test_a_run_that_never_promotes_marks_those_tables_unfinished() -> None:
    """Transport success is not the same as the serving table being updated.

    A guarded rebuild loads into `<table>_vN` and is only done once that
    candidate is renamed over the serving table. The failure branch never
    reaches the promote, so leaving those table-runs on 'success' told both
    the operator and the retry planner — which selects exactly on that column
    — that there was nothing left to do. The tables then stayed stale until
    some later run happened to succeed end to end.
    """
    lines = _source_lines()
    starts = [
        i for i, line in enumerate(lines)
        if "raw_terminal_status=" in line and '"success"' not in line
    ]
    # Timeout, user cancel and job failure all skip the promote.
    assert len(starts) == 3, f"terminal branches moved: {starts}"

    for start in starts:
        terminal = next(
            i for i, line in enumerate(lines[start:], start=start)
            if "db.mark_terminal(" in line
        )
        between = "\n".join(lines[start:terminal])
        assert "_mark_unpromoted_rebuilds_unfinished(" in between, (
            f"branch at line {start + 1} marks the run terminal without "
            "demoting candidates it never promoted"
        )


def test_every_table_gets_a_job_id_so_run_totals_cover_all_waves() -> None:
    """A wave test loaded 40,039,222 rows and the run reported 1,957.

    `terminal_metrics_from_table_runs` only trusts the per-table sums when
    every row carries a job id. Tables finished by an earlier wave are skipped
    by the finalizer, so without a backfill they keep a NULL id and the run
    total silently falls back to the last wave's own counters.
    """
    from pathlib import Path

    import orchestration.assets._singlestore_run_metrics as mod

    source = Path(mod.__file__).read_text()
    assert "SET seatunnel_job_id=$1" in source
    assert "WHERE run_id=$2::uuid AND seatunnel_job_id IS NULL" in source


def test_deleting_a_chain_head_explains_itself() -> None:
    """It used to fail in the database and surface as an opaque 500."""
    from pathlib import Path

    import app.services.pipeline_service as mod

    source = Path(mod.__file__).read_text()
    assert "Pipeline.depends_on_pipeline_id == pipeline_id" in source
    assert "còn pipeline chạy sau nó" in source


# ── numeric guard corrections reach every wave (re-audit 2026-09-23) ─────

@pytest.mark.asyncio
async def test_guard_patches_the_wave_it_is_given_and_reports_the_fix(monkeypatch):
    """The guard used to patch `cfg.seatunnel_config` whatever wave was
    running; on a waved run that field is wave 0 only, so the later waves were
    submitted with the casts the guard had just proven wrong."""
    import json
    from types import SimpleNamespace

    from app.services.codegen import numeric_profile as np_svc
    from orchestration.assets import seatunnel as st

    plan = {"conn": {}, "tables": [{"schema": "S", "table": "T", "cols": {"AMT": [10, 2]}}]}
    cfg = SimpleNamespace(seatunnel_config="WHOLE RUN", numeric_guard=json.dumps(plan))
    monkeypatch.setattr(np_svc, "build_guard_sql", lambda *a, **k: "SELECT 1")
    monkeypatch.setattr(np_svc, "run_guard_sync", lambda *a, **k: (1,))
    monkeypatch.setattr(np_svc, "parse_guard_row", lambda row, cols: [{"column": "AMT", "max_int_digits": 12}])
    monkeypatch.setattr(np_svc, "best_fit_for_violation", lambda v: ((14, 2), False))
    monkeypatch.setattr(
        np_svc, "patch_hocon_casts",
        lambda hocon, col, old, new: f"{hocon}|{col}:{old}->{new}",
    )
    ctx = SimpleNamespace(log=SimpleNamespace(info=lambda *_: None, warning=lambda *_: None))
    applied: list = []
    hocon, err = await st._run_numeric_guard(ctx, cfg, "WAVE 0", applied)
    assert err == ""
    assert hocon == "WAVE 0|AMT:(10, 2)->(14, 2)"
    assert applied == [("AMT", (10, 2), (14, 2))]


@pytest.mark.asyncio
async def test_every_wave_receives_the_same_guard_corrections(monkeypatch):
    from types import SimpleNamespace

    from orchestration.assets import seatunnel as st

    seen: list = []

    async def fake_ingest(context, cfg, **kw):
        seen.append(kw["guard_patches"])
        if kw["wave_index"] == 0:
            kw["guard_patches"].append(("AMT", (10, 2), (14, 2)))
        return {"rows_read": 1, "rows_written": 1, "rows_errored": 0,
                "bytes_read": 0, "bytes_written": 0, "wave_table_metrics": {}}

    monkeypatch.setattr(st, "_run_ingest", fake_ingest)
    from unittest.mock import AsyncMock
    monkeypatch.setattr(st.db, "run_still_open", AsyncMock(return_value="running"))
    cfg = SimpleNamespace(seatunnel_waves=["W0", "W1", "W2"], seatunnel_config="W0")
    ctx = SimpleNamespace(log=SimpleNamespace(info=lambda *_: None))
    # The wave loop itself; `_run_all_waves` adds the run's flag writes.
    await st._load_all_waves(ctx, cfg)
    assert len(seen) == 3 and all(p is seen[0] for p in seen)
    assert seen[2] == [("AMT", (10, 2), (14, 2))]


# ── one table per wave, marked running only in its turn (25/09) ──────────

def test_a_split_pipeline_reads_one_table_per_wave_in_declared_order() -> None:
    """Packing put three TTS tables in one wave; one refused reader or one
    refused publish took all three down, and all read as "running"."""
    hocons = generate_seatunnel_waves(
        _pipe(), _conn(20, 5), _tables(12), use_iceberg=False,
    )

    assert len(hocons) == 12
    assert [json.loads(h)["sink"][0]["table"] for h in hocons] == [
        f"TTS_T{i}" for i in range(12)
    ]


def test_every_wave_marks_only_its_own_tables_running() -> None:
    lines = _source_lines()
    call = next(i for i, line in enumerate(lines) if "await db.mark_table_runs_started(" in line)
    block = "\n".join(lines[call - 8:call + 8])
    assert "wave_sink_tables" in block and "sink_tables=" in block
    # At the function body's own level: it runs for every wave, not only the
    # first one.
    line = lines[call]
    assert len(line) - len(line.lstrip()) == 4, line
