"""Write-audit-publish for batch loads into the Iceberg lake.

This is the Iceberg counterpart of the SingleStore ``_vN`` rename publish and
``_range_replace`` staging, and exists for the same reason: a reader of the
serving table must never see it empty, half loaded, or short of a range while
a run is in flight, and a run that fails must leave it exactly as it was.

- **Stage** (before a wave is submitted): every sink of the wave that writes
  into a table that already has data gets a branch, forked off ``main`` and
  prepared for its load (`_iceberg_branch_ops.fork`), and its sink block is
  pointed at the branch with ``APPEND_DATA``. The intent row is written first,
  so a crash anywhere after it leaves something the healer can settle.
- **Verify** (after the table's wave finished and post-mortem called it a
  success): the branch holds only appends since the fork; their row count
  equals SeaTunnel's sink counter when SeaTunnel attributed one; a full load's
  branch holds exactly those rows; a range reload's branch holds exactly those
  rows inside the range, counted by StarRocks — the engine whose MAX() becomes
  the next cursor.
- **Publish**: one compare-and-swap of ``main`` onto the verified head. A
  refusal at any step drops the branch and fails that table only.
"""
from __future__ import annotations

import asyncio
import dataclasses
import json
import time
from typing import Any, Optional

import structlog

from orchestration.assets import _iceberg_branch_ops as ops
from orchestration.assets import _iceberg_publish_intents as intents
from orchestration.assets._iceberg_publish_verify import (
    PublishRefused,
    check_range_fork,
    starrocks_session_zone,
    verify,
)

logger = structlog.get_logger(__name__)

# Tables staged or published at once: each is a handful of catalog commits,
# independent of the others, so a 40-table wave need not pay them in series.
_CONCURRENCY = 8


def plan_targets(
    hocon: str, fanout_targets: list[tuple[str, str]], range_slices: list[Any],
) -> dict[tuple[str, str], tuple[str, Any]]:
    """``{(namespace, table): (kind, range slice)}`` for the wave's Iceberg sinks.

    Every current generator renders the job as JSON. A free-form legacy HOCON
    cannot be rewritten safely and keeps its historical direct load.
    """
    try:
        document = json.loads(hocon)
    except (TypeError, ValueError):
        if any(getattr(s, "source_set", None) for s in range_slices):
            # A source set is never loaded unchecked into its target.
            raise PublishRefused("Job của bảng gộp không đọc được (không phải JSON); dừng thay vì nạp thẳng")
        logger.warning("wap_hocon_not_json_direct_load")
        return {}
    fanout = {(ns, t.casefold()) for ns, t in fanout_targets}
    ranges = {s.table_name.casefold(): s for s in range_slices}
    plan: dict[tuple[str, str], tuple[str, Any]] = {}
    for sink in document.get("sink") or []:
        if sink.get("plugin_name") != "Iceberg":
            continue
        namespace, table = str(sink.get("namespace") or ""), str(sink.get("table") or "")
        if not namespace or not table:
            raise PublishRefused("Khối sink Iceberg thiếu namespace/table")
        key = table.casefold()
        if sink.get("data_save_mode") == "DROP_DATA" or (namespace, key) in fanout:
            plan[(namespace, table)] = ("full", None)
        elif key in ranges:
            kind = "source_set" if getattr(ranges[key], "source_set", None) else "range"
            plan[(namespace, table)] = (kind, ranges[key])
        else:
            plan.setdefault((namespace, table), ("append", None))
    return plan


def redirect_to_branches(hocon: str, staged: dict[str, str]) -> str:
    """Point every sink block of a staged table at its branch, appending."""
    if not staged:
        return hocon
    document = json.loads(hocon)
    wanted = {table.casefold(): branch for table, branch in staged.items()}
    seen: set[str] = set()
    for sink in document.get("sink") or []:
        key = str(sink.get("table") or "").casefold()
        if sink.get("plugin_name") == "Iceberg" and key in wanted:
            sink["iceberg.table.commit-branch"] = wanted[key]
            sink["data_save_mode"] = "APPEND_DATA"
            seen.add(key)
    missing = sorted(set(wanted) - seen)
    if missing:
        raise PublishRefused(
            "Không tìm thấy khối sink cho " + ", ".join(missing)
            + "; dừng lại thay vì ghi thẳng vào bảng đang phục vụ"
        )
    return json.dumps(document, ensure_ascii=False, indent=2)


async def stage_wave(
    run_id: str,
    hocon: str,
    *,
    fanout_targets: list[tuple[str, str]],
    range_slices: list[Any],
) -> tuple[str, dict[str, str]]:
    """Fork a branch for every existing table this wave writes.

    Returns the rewritten job config and ``{table: branch}``. A table that has
    no data yet loads straight into ``main``, as before. Tables are staged
    concurrently (each is a few catalog commits); any failure fails the wave.
    """
    branch = ops.identity_for(run_id).branch_name
    gate = asyncio.Semaphore(_CONCURRENCY)
    plan = plan_targets(hocon, fanout_targets, range_slices)
    zone = (
        await starrocks_session_zone()
        if any(kind in ("range", "source_set") for kind, _s in plan.values()) else None
    )

    async def stage(namespace: str, table: str, kind: str, range_slice: Any) -> Optional[str]:
        async with gate:
            if await asyncio.to_thread(ops.main_head, namespace, table) is None:
                if kind == "source_set":
                    # A new target loads into main like any new table, but
                    # is still checked member by member before the run calls
                    # it done, and dropped again if it fails (`_iceberg_source_set`).
                    await intents.upsert(
                        run_id, namespace, table, branch="", tag="",
                        detail={
                            "kind": "source_set_first", "range": dataclasses.asdict(range_slice),
                            "staged_at_ms": int(time.time() * 1000), "range_predicate": "1=1",
                        },
                    )
                return None  # nothing serves from this table yet: load into main
            detail: dict[str, Any] = {"kind": kind}
            if range_slice is not None:
                detail["range"] = dataclasses.asdict(range_slice)
            intent_id = await intents.upsert(
                run_id, namespace, table,
                branch=branch,
                tag=ops.rollback_tag_for(run_id) if kind != "append" else "",
                detail=detail,
            )
            info = await asyncio.to_thread(
                ops.fork, namespace, table, run_id=run_id, kind=kind,
                range_slice=range_slice, zone=zone,
            )
            if info is None:
                await intents.set_phase(
                    intent_id, "abandoned", detail={"direct": True, "tag_removed": "never-created"}
                )
                return None
            await intents.merge_detail(intent_id, {**info, "session_zone": zone})
            if kind in ("range", "source_set"):
                base_in_range = await check_range_fork(info, namespace, table)
                await intents.merge_detail(intent_id, {"base_in_range": base_in_range})
            return info["branch"]

    # Let every table settle before failing: the caller abandons the run's
    # intents next, and must not miss one a sibling task was still opening.
    branches = await asyncio.gather(*[
        stage(namespace, table, kind, range_slice)
        for (namespace, table), (kind, range_slice) in plan.items()
    ], return_exceptions=True)
    for outcome in branches:
        if isinstance(outcome, BaseException):
            raise outcome
    staged = {
        table: staged_branch
        for (_namespace, table), staged_branch in zip(plan, branches)
        if staged_branch is not None
    }
    return redirect_to_branches(hocon, staged), staged


async def staged_tables(run_id: str) -> set[str]:
    """Casefolded tables of this run still waiting on a branch."""
    return {
        row["base_table"].casefold()
        for row in await intents.open_for_run(run_id, phases=("pending",))
        if row["detail"].get("kind") != "source_set_first"
    }


async def _certify_first_load(intent: dict[str, Any], run_row: Optional[dict], metrics: dict) -> dict:
    """A source set's first load, already on main of the table it created."""
    from orchestration.assets import _iceberg_source_set as sset
    from orchestration.assets._iceberg_publish_verify import _sink_count

    if run_row is None or run_row["status"] != "success":
        raise PublishRefused("bảng không nạp thành công")
    if int(run_row.get("rows_errored") or 0):
        raise PublishRefused(f"{run_row['rows_errored']} dòng lỗi khi nạp")
    detail, table = intent["detail"], intent["base_table"]
    ev = await asyncio.to_thread(
        sset.first_load_evidence, intent["database_name"], table, int(detail["staged_at_ms"]),
    )
    written = _sink_count(metrics, table)
    if written is not None and written != ev["added"]:
        raise PublishRefused(f"SeaTunnel ghi {written} dòng nhưng bảng nhận {ev['added']}")
    if ev["head_total"] is not None and ev["head_total"] != ev["added"]:
        raise PublishRefused(f"bảng có {ev['head_total']} dòng, lần nạp ghi {ev['added']}")
    checked = {**ev, "sink_count": written}
    checked.update(await sset.check(intent, int(ev["verified_head"]), added=ev["added"], base_ref=None))
    await intents.set_phase(intent["id"], "base_moved", detail=checked)
    intent["detail"].update(checked)
    await sset.record_state(intent, checked)
    try:
        await sset.correct_table_run_rows(
            intent["run_id"], table, int(ev["added"]),
            source_rows=sset.counted_source_rows(sset.slice_source_set(detail)),
        )
    except Exception as exc:  # noqa: BLE001 — the count shown, not the data
        logger.warning("source_set_row_count_not_corrected", table=table, error=str(exc))
    await intents.set_phase(intent["id"], "published", validated_rows=int(ev["added"]))
    await intents.set_phase(intent["id"], "resolved", detail={"cleanup": "done", "tag_removed": "never-created"})
    return {"rows": ev["added"], "outcome": "first_load"}


async def _publish_one(intent: dict[str, Any], run_row: Optional[dict], metrics: dict) -> dict:
    if intent["detail"].get("kind") == "source_set_first":
        return await _certify_first_load(intent, run_row, metrics)
    checked = await verify(intent, run_row, metrics)
    await intents.set_phase(intent["id"], "base_moved", detail=checked)
    # From here a lost response may still have moved main: settle_unpublished
    # must see the verified head to recognise that.
    intent["detail"].update(checked)
    outcome = await asyncio.to_thread(
        ops.publish, intent["database_name"], intent["base_table"],
        run_id=intent["run_id"],
        base_snapshot_id=int(intent["detail"]["base_snapshot_id"]),
        verified_head=int(checked["verified_head"]),
    )
    await intents.set_phase(intent["id"], "published", validated_rows=int(checked["added"]))
    if intent["detail"].get("kind") == "source_set":
        from orchestration.assets import _iceberg_source_set as sset

        try:
            await sset.record_state(intent, checked)
        except Exception as exc:  # noqa: BLE001 — main moved; the month reloads next run
            logger.error("source_set_state_not_recorded", table=intent["base_table"], error=str(exc))
    await _tidy(intent, "resolved")
    return {"rows": checked["added"], "outcome": outcome}


async def _tidy(intent: dict[str, Any], phase: str) -> None:
    """Close the intent; ref clean-up that fails is left to the sweep."""
    if intent["detail"].get("kind") == "source_set_first":
        await _tidy_first_load(intent, phase)
        return
    published = phase == "resolved"
    tag = (intent["backup_table"] or None) if published else None
    try:
        await asyncio.to_thread(
            ops.finish, intent["database_name"], intent["base_table"],
            branch=intent["candidate_table"],
            tag=tag,
            tag_snapshot_id=int(intent["detail"].get("base_snapshot_id") or 0) or None,
        )
        cleanup = "done"
    except Exception as exc:  # noqa: BLE001
        cleanup = "pending"
        logger.warning("wap_ref_cleanup_deferred", table=intent["base_table"], error=str(exc))
    extra: dict[str, Any] = {"cleanup": cleanup}
    if not published:
        extra["tag_removed"] = "never-created"
    await intents.set_phase(intent["id"], phase, detail=extra)


async def _tidy_first_load(intent: dict[str, Any], phase: str) -> None:
    """A first load that is not certified leaves no table behind."""
    from orchestration.assets import _iceberg_source_set as sset

    extra: dict[str, Any] = {"cleanup": "done", "tag_removed": "never-created"}
    if phase == "abandoned":
        try:
            extra["table"] = await asyncio.to_thread(
                sset.drop_first_load, intent["database_name"], intent["base_table"],
                int(intent["detail"].get("staged_at_ms") or 0),
            )
        except Exception as exc:  # noqa: BLE001 — the sweep retries
            extra["cleanup"] = "pending"
            logger.warning("source_set_first_load_drop_deferred", table=intent["base_table"], error=str(exc))
    await intents.set_phase(intent["id"], phase, detail=extra)


async def settle_unpublished(intent: dict[str, Any], reason: str) -> str:
    """Drop the branch of an intent that will not be published.

    A publish whose response was lost may have moved ``main`` after all; that
    is recorded as published, never undone.
    """
    verified = intent["detail"].get("verified_head")
    if verified is not None and intent["detail"].get("kind") == "source_set_first":
        main = await asyncio.to_thread(ops.main_head, intent["database_name"], intent["base_table"])
        if main == int(verified):
            await _tidy(intent, "resolved")
            return "resolved"
    elif verified is not None:
        main = await asyncio.to_thread(
            ops.main_head, intent["database_name"], intent["base_table"]
        )
        if main == int(verified):
            await _tidy(intent, "resolved")
            return "resolved"
    await intents.merge_detail(intent["id"], {"reason": reason[:600]})
    await _tidy(intent, "abandoned")
    return "abandoned"


async def publish_staged(
    run_id: str, table_metrics: dict[str, dict[str, Any]], *, only_tables: Optional[list[str]] = None,
) -> dict[str, Any]:
    """Publish this run's branches — only while the run is still its worker's
    (a reaped run's branches are settled by the healer), with the run's
    heartbeat kept up through verification (see `_liveness`)."""
    from orchestration.assets import _liveness

    await _liveness.assert_owned(run_id)
    async with _liveness.keep_alive(run_id):
        return await _publish_staged_unfenced(run_id, table_metrics, only_tables=only_tables)

async def _publish_staged_unfenced(
    run_id: str, table_metrics: dict[str, dict[str, Any]], *, only_tables: Optional[list[str]] = None,
) -> dict[str, Any]:
    """Verify and publish this run's loaded branches; fail the refused tables."""
    open_rows = await intents.open_for_run(run_id, tables=only_tables, phases=("pending",))
    if not open_rows:
        return {"published": {}, "failures": {}}
    runs = await intents.table_runs(run_id)
    published: dict[str, Any] = {}
    failures: dict[str, str] = {}
    gate = asyncio.Semaphore(_CONCURRENCY)

    async def one(intent: dict[str, Any]) -> None:
        table = intent["base_table"]
        run_row = runs.get(table.casefold())
        async with gate:
            try:
                published[table] = await _publish_one(intent, run_row, table_metrics)
                return
            except Exception as exc:  # noqa: BLE001 — one table's refusal only
                reason = str(exc)[:600]
            try:
                settled = await settle_unpublished(intent, reason)
            except Exception as settle_exc:  # noqa: BLE001 — the healer drops it
                settled = "unsettled"
                logger.warning("wap_settle_deferred", table=table, error=str(settle_exc))
        if settled == "resolved":
            published[table] = {"rows": intent["detail"].get("added"), "outcome": "healed"}
        elif run_row is not None and run_row["status"] == "success":
            failures[table] = reason

    await asyncio.gather(*[one(intent) for intent in open_rows])
    if failures:
        for table, reason in failures.items():
            await intents.demote(
                run_id, [table], status="failed",
                message=f"Nạp xong vào nhánh tạm nhưng không publish: {reason}. "
                        "Bảng đang phục vụ giữ nguyên dữ liệu lần trước.",
            )
    return {"published": published, "failures": failures}


async def abandon_staged(
    run_id: str, reason: str, *, status: str = "failed", only_tables: Optional[list[str]] = None,
) -> list[str]:
    """Drop every unpublished branch of a run that did not finish cleanly."""
    dropped: list[str] = []
    for intent in await intents.open_for_run(run_id, tables=only_tables):
        if await settle_unpublished(intent, reason) == "abandoned":
            dropped.append(intent["base_table"])
    if dropped:
        await intents.demote(
            run_id, dropped, status=status,
            message=f"{reason} — nhánh tạm đã bỏ, bảng đang phục vụ giữ nguyên dữ liệu lần trước.",
        )
    return dropped
