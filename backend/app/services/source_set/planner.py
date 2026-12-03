"""Everything a run needs to load its source-set tables.

Called by ``PipelineRunService.trigger`` for a pipeline whose tables are
source sets. For each table: which months are owed, which member tables the
source dictionary lists for them, whether they look finished (a heuristic:
every chosen member exists, the newest is older than ``min_age_minutes``, and
— for closed periods — each member is counted now and must give exactly that
many rows to the read), one column list against the target, and the reader
SELECTs in the source's dialect. The result also carries the staging slice the worker publishes and
the evidence the run page shows.
"""
from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any, Optional
from zoneinfo import ZoneInfo

import structlog

from app.core.config import settings
from app.core.exceptions import ValidationException
from app.services.source_set import contract as ct
from app.services.source_set import dialects as dl
from app.services.source_set import discovery as disc
from app.services.source_set import periods as per
from app.services.source_set.config import SourceSetConfig, parse_config

logger = structlog.get_logger(__name__)

# Triggers that come from the platform, not a person: they respect the window
# and load only what is owed.
_AUTOMATIC = {"schedule", "reconcile", "auto_retry", "event"}


class SourceSetNothingDue(ValidationException):
    """No table of the run loads now — not a failure.

    ``quiet``: every table was simply not owed (or the run fell outside the
    batch window): the queued run is dropped without a trace. Otherwise (a
    source not ready, a blocked table) the run is closed as canceled with the
    reason, so the run page says why nothing loaded.
    """

    def __init__(self, message: str, *, quiet: bool = False, detail=None):
        super().__init__(message, detail=detail)
        self.quiet = quiet


@dataclass
class TablePlan:
    table: Any  # PipelineTable
    cfg: SourceSetConfig
    periods: list[per.DuePeriod]
    contract: ct.Contract
    members: list[disc.MemberObject]
    readers: list[str]
    counts: dict[str, int]  # "OWNER.TABLE" → COUNT(*) when counted
    unregistered: list[str]
    warnings: list[str]
    discovery_ms: int
    count_ms: int
    # Members whose count must hold exactly even when the set is not
    # counted: statistics said they were empty, or they were read as NULL
    # because they had no rows.
    exact: list[str] = field(default_factory=list)

    @property
    def sink(self) -> str:
        return self.table.sink_table

    @property
    def scope_values(self) -> list[str]:
        return [self.cfg.period_value(d.period) for d in self.periods]

    def slice(self, physical_table: str, today: str) -> dict[str, Any]:
        cfg = self.cfg
        expected: dict[str, dict[str, int]] = {}
        for m in self.members:
            key = cfg.period_value(m.period) if m.period else "*"
            expected.setdefault(key, {})[m.code] = int(self.counts.get(f"{m.owner}.{m.table}", -1))
        source_set = {
            "kind": cfg.kind,
            "pipeline_table_id": str(self.table.id),
            "member_column": cfg.member_column,
            "period_column": cfg.period_column,
            "expected": expected,
            "compare": [cfg.period_value(d.period) for d in self.periods if d.compare],
            "periods": {cfg.period_value(d.period): d.period for d in self.periods},
            "cycle": per.cycle_unit(cfg),
            "today": today,
            "counted": cfg.counts_rows,
            "exact": sorted({m.code for m in self.members if m.key in set(self.exact)}),
        }
        if cfg.kind == "snapshot":
            return {
                "table_name": physical_table, "state_key": self.sink,
                "watermark_column": "", "lo": "*", "hi": "*",
                "scope": {"all": True}, "source_set": source_set,
            }
        values = self.scope_values
        return {
            "table_name": physical_table, "state_key": self.sink,
            "watermark_column": cfg.period_column, "lo": values[0], "hi": values[-1],
            "lower_inclusive": True, "upper_inclusive": True,
            "scope": {"values": values}, "source_set": source_set,
        }

    def window(self) -> dict[str, Any]:
        if self.cfg.kind == "snapshot":
            return {"mode": "source_set", "kind": "snapshot"}
        values = self.scope_values
        return {
            "mode": "source_set", "kind": "periodic",
            "watermark_column": self.cfg.period_column,
            "lo": values[0], "hi": values[-1], "values": values,
            "periods": [{"period": d.period, "reason": d.reason} for d in self.periods],
        }

    def manifest(self) -> dict[str, Any]:
        cfg = self.cfg
        by_period: dict[str, list[str]] = {}
        for m in self.members:
            by_period.setdefault(m.period or "*", []).append(m.code)
        return {
            "source": cfg.label,
            "kind": cfg.kind,
            "periods": [{"period": d.period, "value": cfg.period_value(d.period), "reason": d.reason,
                         "loads_before": d.loads, "compare": d.compare} for d in self.periods],
            "members": {k: sorted(v) for k, v in by_period.items()},
            "member_count": len({m.code for m in self.members}),
            "counts": self.counts,
            "rows_expected": sum(v for v in self.counts.values() if v >= 0) if self.counts else None,
            "unregistered": self.unregistered,
            "warnings": self.warnings,
            "columns": len(self.contract.columns),
            "columns_added": self.contract.added,
            "columns_target_only": self.contract.target_only,
            "checked_columns": self.contract.checked_columns,
            "readers": len(self.readers),
            "discovery_ms": self.discovery_ms,
            "count_ms": self.count_ms,
        }


@dataclass
class RunPlan:
    tables: list[TablePlan]
    skipped: list[dict[str, Any]] = field(default_factory=list)

    @property
    def columns_by_table(self) -> dict[tuple[str, str], list[dict[str, Any]]]:
        return {
            (tp.table.source_schema or "", tp.table.source_table): tp.contract.snapshot()
            for tp in self.tables
        }

    @property
    def rowcounts(self) -> dict[tuple[str, str], int]:
        return {
            (tp.table.source_schema or "", tp.table.source_table): (
                sum(v for v in tp.counts.values() if v >= 0) if tp.counts
                else sum(m.num_rows or 0 for m in tp.members)
            )
            for tp in self.tables
        }

    def manifest(self) -> dict[str, Any]:
        return {
            "tables": {tp.sink: tp.manifest() for tp in self.tables},
            "skipped": self.skipped,
        }


def _iceberg_target_columns(table: str) -> Optional[list[ct.TargetColumn]]:
    from pyiceberg.exceptions import NoSuchTableError
    from pyiceberg.types import (
        BinaryType, BooleanType, DateType, DecimalType, DoubleType, FixedType, FloatType,
        IntegerType, LongType, StringType, TimestampType, TimestamptzType, TimeType,
    )

    from app.integrations.iceberg_client import get_iceberg_catalog
    from app.services.source_set import lake_namespace

    try:
        tbl = get_iceberg_catalog().load_table((lake_namespace(), table))
    except NoSuchTableError:
        return None
    out: list[ct.TargetColumn] = []
    for f in tbl.schema().fields:
        t = f.field_type
        precision = scale = None
        if isinstance(t, DecimalType):
            data_type, column_type, precision, scale = "decimal", f"decimal({t.precision},{t.scale})", t.precision, t.scale
        elif isinstance(t, LongType):
            data_type = column_type = "bigint"
        elif isinstance(t, IntegerType):
            data_type = column_type = "int"
        elif isinstance(t, (DoubleType, FloatType)):
            data_type = column_type = "double"
        elif isinstance(t, StringType):
            # Iceberg strings have no length: the source's own width decides.
            data_type, column_type = "varchar", "string"
        elif isinstance(t, DateType):
            data_type = column_type = "date"
        elif isinstance(t, (TimestampType, TimestamptzType)):
            data_type, column_type = "datetime", str(t)
        elif isinstance(t, TimeType):
            data_type = column_type = "time"
        elif isinstance(t, (BinaryType, FixedType)):
            data_type, column_type = "varbinary", str(t)
        elif isinstance(t, BooleanType):
            data_type = column_type = "boolean"
        else:
            data_type = column_type = str(t)
        out.append(ct.TargetColumn(
            name=f.name, data_type=data_type, column_type=column_type,
            precision=precision, scale=scale, char_length=None, nullable=not f.required,
        ))
    return out


async def fetch_target_columns(table: str) -> Optional[list[ct.TargetColumn]]:
    """The serving Iceberg table's columns, or None when it does not exist."""
    import asyncio

    return await asyncio.to_thread(_iceberg_target_columns, table)


def _local_now() -> datetime:
    return datetime.now(ZoneInfo(settings.APP_TIMEZONE))


async def plan_table(
    table: Any,
    source_conn: Any,
    *,
    now: datetime,
    triggered_by: str,
    session_budget: int,
    target_columns=fetch_target_columns,
) -> tuple[Optional[TablePlan], Optional[dict[str, Any]]]:
    """``(plan, None)`` to load the table now, or ``(None, skip)`` with why not."""
    try:
        cfg = parse_config(table.source_set)
    except ValueError as exc:
        raise ValidationException(f"Cấu hình gộp bảng của {table.sink_table} không hợp lệ: {exc}") from exc
    sink = table.sink_table
    state = getattr(table, "source_set_state", None) or {}
    automatic = triggered_by in _AUTOMATIC
    blocked = state.get("blocked")
    if blocked:
        return None, {"table": sink, "reason": "blocked",
                      "message": f"Lần công bố trước chưa rõ kết quả, cần kiểm tra: {blocked.get('message', '')}"}
    params = disc.source_params(source_conn)
    try:
        dialect = dl.for_db(params["db_type"])
    except ValueError as exc:
        raise ValidationException(str(exc)) from exc
    if automatic and not cfg.inside_window(now.hour * 60 + now.minute):
        return None, {"table": sink, "reason": "outside_window",
                      "message": f"Ngoài khung giờ {cfg.window}; lượt sau sẽ nạp."}
    today = now.date()
    if cfg.kind == "periodic":
        due = per.due_periods(cfg, state, today, forced=not automatic)
        if not due:
            return None, {"table": sink, "reason": "nothing_due",
                          "message": "Các kỳ đã nạp đủ, chưa đến lượt nạp lại."}
        periods: list[Optional[str]] = [d.period for d in due]
    else:
        if not per.snapshot_due(state, today, forced=not automatic, every=cfg.snapshot_every):
            when = "hôm nay" if cfg.snapshot_every == "day" else "tháng này"
            return None, {"table": sink, "reason": "nothing_due",
                          "message": f"Đã chụp hiện trạng {when}."}
        due = []
        periods = [None]

    try:
        found = await asyncio.to_thread(disc.discover_sync, params, cfg, periods)
    except Exception as exc:  # noqa: BLE001 — reported with the source's words
        raise ValidationException(
            f"Không đọc được từ điển nguồn cho {sink} ({cfg.label}): {str(exc)[:300]}"
        ) from exc

    expected = cfg.expected_codes()
    excluded = {c.casefold() for c in cfg.exclude}
    unregistered: set[str] = set()
    members: list[disc.MemberObject] = []
    missing: list[str] = []
    unreadable: list[str] = []
    for period in periods:
        here = {m.code.casefold(): m for m in found.found if m.period == period}
        if cfg.member_in in ("schema", "table"):
            unregistered |= {
                m.code for m in here.values() if not cfg.taken(m.code) and m.code.casefold() not in excluded
            }
        label = f" kỳ {cfg.period_value(period)}" if period else ""
        for code in expected:
            member = here.get(code.casefold())
            if member is None:
                missing.append(f"{cfg.source_name(code, period)}{label}")
            elif member.status != "VALID":
                unreadable.append(f"{member.owner}.{member.table} ({member.status})")
            else:
                members.append(member)
    if missing or unreadable:
        parts = []
        if missing:
            parts.append(f"thiếu {len(missing)} bảng: " + ", ".join(missing[:8]) + (" …" if len(missing) > 8 else ""))
        if unreadable:
            parts.append("không đọc được: " + ", ".join(unreadable[:8]))
        return None, {"table": sink, "reason": "source_not_ready", "message": "Nguồn chưa sẵn sàng — " + "; ".join(parts),
                      "unregistered": sorted(unregistered)}
    if found.source_now is not None and cfg.min_age_minutes and members:
        newest = max((m.created for m in members if m.created is not None), default=None)
        if newest is not None and found.source_now - newest < timedelta(minutes=cfg.min_age_minutes):
            return None, {"table": sink, "reason": "source_not_ready",
                          "message": f"Bảng nguồn mới tạo lúc {newest:%H:%M %d/%m}, chờ đủ {cfg.min_age_minutes} phút."}

    member_columns = {m.key: m.columns for m in members}
    try:
        target = await target_columns(sink)
        contract = ct.build_contract(cfg, member_columns, target, dialect)
    except ct.ContractBlocked as exc:
        raise ValidationException(f"Không gộp được {sink}: {exc}") from exc

    counts: dict[str, int] = {}
    count_ms = 0
    warnings: list[str] = []
    exact: list[str] = []
    if not cfg.counts_rows:
        # A member the statistics call empty (or a table never analysed) is
        # counted, so an empty read is checked rather than refused; one read
        # as NULL must really be empty.
        exact = sorted(
            m.key for m in members
            if m.key in contract.must_be_empty
            or (m.object_type == "TABLE" and (m.num_rows or 0) == 0)
        )
        if exact:
            chosen = [m for m in members if m.key in set(exact)]
            try:
                raw = await asyncio.to_thread(disc.count_members_sync, params, cfg, chosen)
            except Exception as exc:  # noqa: BLE001
                raise ValidationException(f"Không đếm được dòng nguồn của {sink}: {str(exc)[:300]}") from exc
            counts.update({f"{o}.{t}": n for (o, t), n in raw.items()})
    if cfg.counts_rows:
        started = asyncio.get_running_loop().time()
        try:
            raw = await asyncio.to_thread(disc.count_members_sync, params, cfg, members)
        except Exception as exc:  # noqa: BLE001
            raise ValidationException(f"Không đếm được dòng nguồn của {sink}: {str(exc)[:300]}") from exc
        counts.update({f"{o}.{t}": n for (o, t), n in raw.items()})
        count_ms = int((asyncio.get_running_loop().time() - started) * 1000)
    empty = sorted(m.key for m in members if counts.get(m.key) == 0)
    if empty:
        warnings.append(
            "Bảng nguồn không có dòng nào: " + ", ".join(empty[:8]) + (" …" if len(empty) > 8 else "")
        )

    holding = sorted(
        f"{key} ({', '.join(cols)})" for key, cols in contract.must_be_empty.items() if counts.get(key, 1) != 0
    )
    if holding:
        raise ValidationException(
            f"Không gộp được {sink}: các bảng sau khai cột khác kiểu đích và đang có dữ liệu — "
            + "; ".join(holding[:8]) + ". Cần quyết định cách chuyển kiểu trước khi nạp."
        )
    selects: dict[str, str] = {}
    weights: dict[str, int] = {}
    for m in members:
        key = m.key
        selects[key] = ct.member_select(
            cfg, contract, owner=m.owner, table=m.table, code=m.code, period=m.period,
            member_columns=m.columns, table_ordinal=int(getattr(table, "ordinal", 0) or 0),
            dialect=dialect,
        )
        weights[key] = counts.get(key, m.num_rows or 0) * max(1, len(contract.columns))
    readers = max(1, min(cfg.readers, session_budget, len(members)))
    groups = ct.pack_readers(weights, readers)
    reader_sql = [" UNION ALL ".join(selects[k] for k in group) for group in groups]
    warnings = list(contract.warnings) + warnings
    if unregistered:
        warnings.append("Có thành viên mới chưa đưa vào: " + ", ".join(sorted(unregistered)))
    changing = per.still_changing(state)
    if changing:
        warnings.append("Kỳ vẫn thay đổi sau nhiều lần nạp: " + ", ".join(changing))
    if contract.target_only:
        warnings.append("Cột đích không có ở nguồn, để trống: " + ", ".join(contract.target_only))
    return TablePlan(
        table=table, cfg=cfg, periods=due, contract=contract, members=members,
        readers=reader_sql, counts=counts, unregistered=sorted(unregistered),
        warnings=warnings, discovery_ms=found.elapsed_ms, count_ms=count_ms, exact=exact,
    ), None


async def plan_run(
    tables: list[Any],
    source_conn: Any,
    *,
    triggered_by: str,
    session_budget: int,
    now: Optional[datetime] = None,
) -> RunPlan:
    """Plans for every table that loads now; the others with the reason."""
    now = now or _local_now()
    plans: list[TablePlan] = []
    skipped: list[dict[str, Any]] = []
    for table in tables:
        plan, skip = await plan_table(
            table, source_conn, now=now, triggered_by=triggered_by,
            session_budget=session_budget,
        )
        if plan is not None:
            plans.append(plan)
        elif skip is not None:
            skipped.append(skip)
    logger.info(
        "source_set_run_planned",
        tables=[p.sink for p in plans],
        skipped=[(s["table"], s["reason"]) for s in skipped],
    )
    return RunPlan(tables=plans, skipped=skipped)
