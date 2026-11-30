"""The audit step of the Iceberg write-audit-publish (see `_iceberg_publish`).

A branch is published only when it is provably what the source sent: nothing
but appends since the fork, SeaTunnel's sink counter (when it attributed one)
equal to what those appends added, a full load's branch holding exactly those
rows, and a range reload's branch holding exactly those rows inside the range
as StarRocks counts them — StarRocks is the engine whose MAX() becomes the
next cursor, so its reading of the range is the one that has to hold.
"""
from __future__ import annotations

import asyncio
from datetime import datetime
from typing import Any, Optional

import structlog

from app.core.config import settings
from orchestration.assets import _iceberg_branch_ops as ops

logger = structlog.get_logger(__name__)

_SR_ATTEMPTS = 3
_SR_RETRY_SEC = 5
# A ref StarRocks has not loaded yet is not an outage: without the REFRESH
# privilege the catalog cache catches up on its own refresh cycle (~60 s by
# default), so that one error waits longer before the publish is refused.
_SR_STALE_REF_WAIT_SEC = 120
_SR_STALE_REF_RETRY_SEC = 10
_STALE_REF_MARKERS = ("cannot find snapshot with reference name", "cannot find snapshot")


class PublishRefused(RuntimeError):
    """The branch is not provably what the source sent; main is untouched."""


async def _starrocks_scalar(sql: str, refresh_sql: Optional[str] = None) -> Any:
    """First column of the first row, on the same kind of session the
    watermark reader uses (so the same time zone). Retried, then refused.

    ``refresh_sql`` (a ``REFRESH EXTERNAL TABLE``) runs first on every attempt:
    StarRocks caches Iceberg metadata, and a branch the writer created seconds
    ago answered "Cannot find snapshot with reference name" through all three
    retries — the load was refused although the branch was complete (QA
    30/11/2026, rolling-window reload of a PostgreSQL table)."""
    import aiomysql

    from app.core.starrocks_dsn import parse_starrocks_dsn

    cfg = parse_starrocks_dsn(settings.STARROCKS_URL)
    last: Optional[Exception] = None
    attempt = 0
    stale_waited = 0
    while True:
        try:
            conn = await aiomysql.connect(
                **cfg.aiomysql_kwargs(connect_timeout=10), autocommit=True,
            )
            try:
                async with conn.cursor() as cur:
                    await cur.execute(f"SET CATALOG `{settings.STARROCKS_ICEBERG_CATALOG}`")
                    if refresh_sql:
                        try:
                            await cur.execute(refresh_sql)
                        except Exception as exc:  # noqa: BLE001 — the query decides
                            logger.info("starrocks_refresh_failed", error=str(exc)[:200])
                    await cur.execute(sql)
                    row = await cur.fetchone()
                    return row[0] if row else None
            finally:
                conn.close()
        except Exception as exc:  # noqa: BLE001 — retried, then surfaced
            last = exc
            if any(m in str(exc).lower() for m in _STALE_REF_MARKERS):
                if stale_waited < _SR_STALE_REF_WAIT_SEC:
                    logger.info("starrocks_ref_not_loaded_yet", waited_s=stale_waited, error=str(exc)[:200])
                    await asyncio.sleep(_SR_STALE_REF_RETRY_SEC)
                    stale_waited += _SR_STALE_REF_RETRY_SEC
                    continue
                raise PublishRefused(
                    "StarRocks chưa nhận ra nhánh tạm sau "
                    f"{_SR_STALE_REF_WAIT_SEC} giây (cache metadata Iceberg): {exc}"
                ) from exc
            attempt += 1
            if attempt < _SR_ATTEMPTS:
                await asyncio.sleep(_SR_RETRY_SEC)
                continue
            break
    raise PublishRefused(f"StarRocks không trả lời: {last}")


async def _starrocks_count(
    namespace: str, table: str, version: str | int, where: Optional[str],
) -> int:
    """COUNT(*) of a branch/tag (name) or a snapshot (id) of the table."""
    ref = str(int(version)) if isinstance(version, int) else f"'{version}'"
    sql = f"SELECT COUNT(*) FROM `{namespace}`.`{table}` FOR VERSION AS OF {ref}"
    if where:
        sql += f" WHERE {where}"
    # A named ref (staging branch, rollback tag) is usually seconds old; make
    # StarRocks reload the table's refs before it is asked about one.
    refresh = (
        f"REFRESH EXTERNAL TABLE `{namespace}`.`{table}`"
        if not isinstance(version, int) else None
    )
    return int(await _starrocks_scalar(sql, refresh) or 0)


async def starrocks_session_zone() -> str:
    """The zone StarRocks renders ``timestamptz`` in — and so the zone of every
    watermark it handed back. Not the application's zone: on this lake the
    session runs in UTC, and assuming +07 deleted seven hours too much."""
    return str(await _starrocks_scalar("SELECT @@time_zone") or "UTC")


async def check_range_fork(intent_detail: dict[str, Any], namespace: str, table: str) -> int:
    """After the range delete on the branch: nothing outside the range went.

    PyIceberg and StarRocks each read the range; if they disagree, the delete
    removed rows StarRocks places outside it and the reload never brings them
    back. Returns StarRocks' count of the range on the base snapshot.
    """
    base_in_range = await _starrocks_count(
        namespace, table, int(intent_detail["base_snapshot_id"]),
        intent_detail["range_predicate"],
    )
    base_total = intent_detail.get("base_total_records")
    kept = intent_detail.get("kept_records")
    if base_total is not None and kept is not None and int(kept) != int(base_total) - base_in_range:
        raise PublishRefused(
            f"xoá dải trên nhánh lệch: còn {kept} dòng, cần {int(base_total) - base_in_range} "
            f"({base_in_range} dòng trong dải theo StarRocks) — kiểu hoặc múi giờ cột "
            "watermark được hiểu khác nhau; không nạp để tránh mất dữ liệu ngoài dải"
        )
    return base_in_range


# More distinct values than this in a range are a cursor's, not periods.
_PERIOD_CAP = 1000


def vanished_message(column: str, gone: list[tuple[str, int]]) -> str:
    shown = ", ".join(v for v, _ in gone[:5]) + (f" và {len(gone) - 5} giá trị khác" if len(gone) > 5 else "")
    return (
        f"nguồn không còn dữ liệu {column} = {shown} ({sum(n for _, n in gone):,} dòng đang phục vụ) — "
        "nguồn đã xoá các kỳ này (vd chỉ giữ 90 ngày); giữ nguyên dữ liệu đích, không thay dải"
    )


async def check_no_period_vanishes(namespace: str, table: str, detail: dict[str, Any], branch: str) -> None:
    """A reload of a bounded range never empties a period the table serves.

    A source that returns nothing for a day it used to have has purged it:
    BI keeps about 90 days of DWB_PROD_SBRP, and on 21/10/2026 a reload of
    22-23/07 replaced both days with 23/07 alone (30,031,362 rows lost on
    SingleStore). A period that only shrank still replaces. An open tail and
    a cursor's timestamps are left alone: there rows move between values.
    """
    rng = detail.get("range") or {}
    column = rng.get("watermark_column")
    if not column or rng.get("hi") is None or rng.get("scope_all") or rng.get("scope_values"):
        return
    from orchestration.assets._iceberg_source_set import _rows

    def per_value(ref: str) -> str:
        return (
            f"SELECT `{column}`, COUNT(*) FROM `{namespace}`.`{table}` FOR VERSION AS OF {ref} "
            f"WHERE {detail['range_predicate']} GROUP BY `{column}` LIMIT {_PERIOD_CAP + 1}"
        )

    held = await _rows(per_value(str(int(detail["base_snapshot_id"]))))
    if not held or len(held) > _PERIOD_CAP or any(isinstance(v, datetime) for v, _ in held):
        return
    staged = {str(v) for v, _ in await _rows(per_value(f"'{branch}'"))}
    gone = [(str(v), int(n)) for v, n in held if str(v) not in staged]
    if gone:
        raise PublishRefused(vanished_message(column, gone))


def _sink_count(metrics: dict[str, dict[str, Any]], table: str) -> Optional[int]:
    item = metrics.get(table.casefold()) or {}
    if not item.get("sink_attributed"):
        return None
    return int(item.get("rows_written") or 0)


async def verify(intent: dict[str, Any], run_row: Optional[dict], metrics: dict) -> dict:
    detail, table = intent["detail"], intent["base_table"]
    if run_row is None or run_row["status"] != "success":
        raise PublishRefused("bảng không nạp thành công")
    if int(run_row.get("rows_errored") or 0):
        raise PublishRefused(f"{run_row['rows_errored']} dòng lỗi khi nạp")
    ev = await asyncio.to_thread(
        ops.evidence, intent["database_name"], table,
        intent["candidate_table"], int(detail["fork_snapshot_id"]),
    )
    if ev.foreign_operations:
        raise PublishRefused("nhánh có thao tác lạ: " + ", ".join(ev.foreign_operations))
    if ev.main != int(detail["base_snapshot_id"]):
        raise PublishRefused("bảng phục vụ đã bị ghi bởi tiến trình khác trong lúc nạp")
    written = _sink_count(metrics, table)
    if written is not None and written != ev.added:
        raise PublishRefused(f"SeaTunnel ghi {written} dòng nhưng nhánh nhận {ev.added}")
    checked: dict[str, Any] = {"verified_head": ev.head, "added": ev.added,
                               "commits": ev.commits, "sink_count": written}
    kind = detail.get("kind")
    if kind == "full":
        if ev.head_total is not None and ev.head_total != ev.added:
            raise PublishRefused(f"nhánh có {ev.head_total} dòng, lần nạp ghi {ev.added}")
        try:
            checked["starrocks_count"] = await _starrocks_count(
                intent["database_name"], table, intent["candidate_table"], None
            )
        except PublishRefused as exc:  # metadata already proves the count
            checked["starrocks_count"] = None
            logger.warning("wap_starrocks_count_unavailable", table=table, error=str(exc))
        if checked["starrocks_count"] not in (None, ev.added):
            raise PublishRefused(
                f"StarRocks đếm {checked['starrocks_count']} dòng trên nhánh, cần {ev.added}"
            )
    elif kind in ("range", "source_set"):
        in_range = await _starrocks_count(
            intent["database_name"], table, intent["candidate_table"], detail["range_predicate"]
        )
        checked["starrocks_in_range"] = in_range
        if in_range != ev.added:
            raise PublishRefused(
                f"trong dải có {in_range} dòng nhưng lần nạp ghi {ev.added} — "
                "dải cũ chưa xoá hết hoặc có dòng nằm ngoài dải"
            )
        base_total, base_in_range = detail.get("base_total_records"), detail.get("base_in_range")
        if None not in (ev.head_total, base_total, base_in_range):
            outside, expected = ev.head_total - in_range, int(base_total) - int(base_in_range)
            if outside != expected:
                raise PublishRefused(
                    f"ngoài dải còn {outside} dòng, trước khi nạp có {expected} — "
                    "không publish để tránh mất hoặc nhân đôi dữ liệu ngoài dải"
                )
        if kind == "range":
            await check_no_period_vanishes(
                intent["database_name"], table, detail, intent["candidate_table"],
            )
        if kind == "source_set":
            # Every member the plan expected, with its counted rows, and the
            # months loaded before compared with what main serves.
            from orchestration.assets import _iceberg_source_set as sset

            try:
                checked.update(await sset.check(
                    intent, intent["candidate_table"], added=ev.added,
                    base_ref=int(detail["base_snapshot_id"]),
                ))
            except sset.SourceSetRefused as exc:
                raise PublishRefused(str(exc)) from exc
    elif kind == "append":
        base_total = detail.get("base_total_records")
        if None not in (ev.head_total, base_total) and ev.head_total != int(base_total) + ev.added:
            raise PublishRefused(
                f"nhánh có {ev.head_total} dòng, cần {int(base_total) + ev.added} "
                f"({base_total} sẵn có + {ev.added} mới)"
            )
    return checked
