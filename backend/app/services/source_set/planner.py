"""Everything a run needs to load its source-set tables.

Called by ``PipelineRunService.trigger`` for a pipeline whose tables are
source sets. For each table: which months are owed, which member tables the
source dictionary lists for them, whether they look finished (a heuristic:
every chosen member exists, the newest is older than ``min_age_minutes``, and
— for closed months — each member is counted now and must give exactly that
many rows to the read), one column list against the target, and the reader
SELECTs. The result also carries the staging slice the worker publishes and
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
            "expected_empty": sorted(set(cfg.expected_empty)),
            "compare": [cfg.period_value(d.period) for d in self.periods if d.compare],
            "periods": {cfg.period_value(d.period): d.period for d in self.periods},
            "today": today,
            "counted": cfg.counts_rows,
            # Members whose count must hold exactly even when the set is not
            # counted: they were read as NULL because they had no rows.
            "exact": sorted(
                m.code for m in self.members if f"{m.owner}.{m.table}" in self.contract.must_be_empty
            ),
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


def _expected_codes(cfg: SourceSetConfig) -> list[str]:
    if cfg.schema_prefix:
        return [c for c in cfg.include if c not in cfg.exclude]
    return [cfg.member_code(o) for o in cfg.schemas if cfg.member_code(o) not in cfg.exclude]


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
    from app.services.codegen.numeric_profile import conn_params_from_connection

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
    if automatic and not cfg.inside_window(now.hour * 60 + now.minute):
        return None, {"table": sink, "reason": "outside_window",
                      "message": f"Ngoài khung giờ {cfg.window}; lượt sau sẽ nạp."}
    today = now.date()
    if cfg.kind == "periodic":
        due = per.due_periods(cfg, state, today, forced=not automatic)
        if not due:
            return None, {"table": sink, "reason": "nothing_due",
                          "message": "Các kỳ đã nạp đủ trong tháng này."}
        periods: list[Optional[str]] = [d.period for d in due]
    else:
        if not per.snapshot_due(state, today, forced=not automatic):
            return None, {"table": sink, "reason": "nothing_due",
                          "message": "Đã chụp hiện trạng trong tháng này."}
        due = []
        periods = [None]

    params = conn_params_from_connection(source_conn)
    try:
        found = await asyncio.to_thread(disc.discover_sync, params, cfg, periods)
    except Exception as exc:  # noqa: BLE001 — reported with the source's words
        raise ValidationException(
            f"Không đọc được từ điển nguồn cho {sink} ({cfg.label}): {str(exc)[:300]}"
        ) from exc

    expected = _expected_codes(cfg)
    unregistered: set[str] = set()
    members: list[disc.MemberObject] = []
    missing: list[str] = []
    unreadable: list[str] = []
    for period in periods:
        here = {m.code: m for m in found.found if m.period == period}
        if cfg.schema_prefix:
            unregistered |= {c for c in here if c not in cfg.include and c not in cfg.exclude}
        label = f" kỳ {cfg.period_value(period)}" if period else ""
        for code in expected:
            member = here.get(code)
            if member is None:
                missing.append(f"{cfg.owner_of(code)}.{cfg.table_for(period)}{label}")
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

    member_columns = {f"{m.owner}.{m.table}": m.columns for m in members}
    try:
        target = await target_columns(sink)
        contract = ct.build_contract(cfg, member_columns, target)
    except ct.ContractBlocked as exc:
        raise ValidationException(f"Không gộp được {sink}: {exc}") from exc

    counts: dict[str, int] = {}
    count_ms = 0
    must_be_empty = [m for m in members if f"{m.owner}.{m.table}" in contract.must_be_empty]
    if must_be_empty and not cfg.counts_rows:
        raw = await asyncio.to_thread(disc.count_members_sync, params, cfg, must_be_empty)
        counts.update({f"{o}.{t}": n for (o, t), n in raw.items()})
    if cfg.counts_rows:
        started = asyncio.get_running_loop().time()
        try:
            raw = await asyncio.to_thread(disc.count_members_sync, params, cfg, members)
        except Exception as exc:  # noqa: BLE001
            raise ValidationException(f"Không đếm được dòng nguồn của {sink}: {str(exc)[:300]}") from exc
        counts.update({f"{o}.{t}": n for (o, t), n in raw.items()})
        count_ms = int((asyncio.get_running_loop().time() - started) * 1000)
        empty = sorted(
            f"{m.owner}.{m.table}" for m in members
            if counts.get(f"{m.owner}.{m.table}") == 0 and m.code not in cfg.expected_empty
        )
        if empty:
            return None, {"table": sink, "reason": "source_not_ready",
                          "message": "Bảng nguồn còn rỗng: " + ", ".join(empty[:8])}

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
        key = f"{m.owner}.{m.table}"
        selects[key] = ct.member_select(
            cfg, contract, owner=m.owner, table=m.table, code=m.code, period=m.period,
            member_columns=m.columns, table_ordinal=int(getattr(table, "ordinal", 0) or 0),
        )
        weights[key] = counts.get(key, m.num_rows or 0) * max(1, len(contract.columns))
    readers = max(1, min(cfg.readers, session_budget, len(members)))
    groups = ct.pack_readers(weights, readers)
    reader_sql = [" UNION ALL ".join(selects[k] for k in group) for group in groups]
    warnings = list(contract.warnings)
    if unregistered:
        warnings.append(
            "Có schema mới chưa đưa vào: " + ", ".join(sorted(cfg.owner_of(c) for c in unregistered))
        )
    changing = per.still_changing(state)
    if changing:
        warnings.append("Kỳ vẫn thay đổi sau nhiều lần nạp: " + ", ".join(changing))
    if contract.target_only:
        warnings.append("Cột đích không có ở nguồn, để trống: " + ", ".join(contract.target_only))
    return TablePlan(
        table=table, cfg=cfg, periods=due, contract=contract, members=members,
        readers=reader_sql, counts=counts, unregistered=sorted(unregistered),
        warnings=warnings, discovery_ms=found.elapsed_ms, count_ms=count_ms,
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
