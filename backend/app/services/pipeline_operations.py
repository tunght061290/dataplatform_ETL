"""Reviewable batch configuration and bounded, explicit recovery plans."""

from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from fastapi.encoders import jsonable_encoder
from sqlalchemy import select, func
from app.core.exceptions import ValidationException
from app.models.pipeline_operations import PipelineRevision, PipelineOperationPolicy
from app.models.pipeline_run import PipelineRun
from app.models.pipeline_table import PipelineTable, PipelineTableRun
from app.repositories.pipeline_table_repository import (
    PipelineTableRepository,
    PipelineTableRunRepository,
)
from app.schemas.pipeline import PipelineUpdate, PipelineTableCreate


def normalize_configuration(values):
    """SingleStore schemas are database aliases, including old raw snapshots."""
    from app.core.config import settings

    values = dict(values)
    if settings.DATALAKE_DIALECT.lower() == "singlestore":
        values["sink_schema"] = values.get("sink_database")
    return values


def configuration(pipe, tables):
    values = {
        name: getattr(pipe, name)
        for name in PipelineUpdate.model_fields
        if name not in {"expected_version", "status", "tables", "snapshot_config"}
        and hasattr(pipe, name)
    }
    values["tables"] = []
    for table in tables:
        row = {
            name: getattr(table, name)
            for name in PipelineTableCreate.model_fields
            if hasattr(table, name)
        }
        row["numeric_overrides"] = {
            name: {
                "p": value["p"],
                "s": value["s"],
                "rounding_accepted": value.get("rounding_accepted", False),
            }
            for name, value in (table.numeric_profile or {}).get("columns", {}).items()
            if value.get("origin") == "business" and "p" in value and "s" in value
        } or None
        values["tables"].append(row)
    if not tables:
        values.pop("tables")
    return normalize_configuration(jsonable_encoder(values))


async def record_revision(session, pipe):
    found = await session.scalar(
        select(PipelineRevision.id).where(
            PipelineRevision.pipeline_id == pipe.id,
            PipelineRevision.version == pipe.version,
        )
    )
    if found is None and pipe.snapshot_config is None:
        tables = await PipelineTableRepository(session).list_by_pipeline(pipe.id)
        session.add(
            PipelineRevision(
                pipeline_id=pipe.id,
                version=pipe.version,
                config=configuration(pipe, tables),
            )
        )
        await session.flush()


def backfill_plan(tables, requested):
    by_id = {str(t.id): t for t in tables}
    plan = []
    seen = set()
    for item in requested:
        key = str(item.table_id)
        table = by_id.get(key)
        if (
            key in seen
            or table is None
            or table.sync_mode != "incremental"
            or not table.watermark_column
        ):
            raise ValidationException(
                "Mỗi bảng phải duy nhất, thuộc pipeline và có cấu hình incremental."
            )
        seen.add(key)
        lo, hi = (item.backfill_from or "").strip(), (item.backfill_to or "").strip()
        kind = item.partition_by
        value_kind = table.watermark_value_kind
        listed = getattr(item, "values", None)
        if listed or kind == "slice":
            from app.services import backfill_slices as slices
            from app.templating.sql_render import SqlRenderError

            try:
                windows = (
                    slices.listed_parts(listed, value_kind)
                    if listed
                    else slices.slice_parts(table, lo, hi)
                )
            except (ValueError, SqlRenderError) as exc:
                raise ValidationException(f"Bảng {table.source_table}: {exc}") from exc
        elif kind == "range":
            from app.services.pipeline_run_service import _BACKFILL_VALUE_RE

            if not _BACKFILL_VALUE_RE.fullmatch(lo) or not _BACKFILL_VALUE_RE.fullmatch(
                hi
            ):
                raise ValidationException("Giá trị watermark không hợp lệ.")
            # Range order must follow the column's declared semantics.
            if value_kind in {"yyyymmdd", "yyyymm"}:
                fmt = "%Y%m%d" if value_kind == "yyyymmdd" else "%Y%m"
                try:
                    left, right = datetime.strptime(lo, fmt), datetime.strptime(hi, fmt)
                    valid = (
                        left <= right
                        and left.strftime(fmt) == lo
                        and right.strftime(fmt) == hi
                    )
                except ValueError:
                    valid = False
            elif value_kind in {"integer", "number"}:
                try:
                    left, right = Decimal(lo), Decimal(hi)
                    valid = left.is_finite() and right.is_finite() and left <= right
                    if value_kind == "integer":
                        valid = (
                            valid
                            and left == left.to_integral_value()
                            and right == right.to_integral_value()
                        )
                except InvalidOperation:
                    valid = False
            elif value_kind in {"iso_date", "iso_datetime"}:
                try:
                    valid = datetime.fromisoformat(lo) <= datetime.fromisoformat(hi)
                except (ValueError, TypeError):
                    valid = False
            else:
                raise ValidationException(
                    "Hãy xác nhận định dạng watermark trong cấu hình trước khi lập kế hoạch backfill."
                )
            if not valid:
                raise ValidationException("Mốc từ phải nhỏ hơn hoặc bằng mốc đến.")
            windows = [(lo, hi)]
        else:
            formats = {
                "day": {"yyyymmdd": "%Y%m%d", "iso_date": "%Y-%m-%d", "iso_datetime": "%Y-%m-%d"},
                "month": {"yyyymm": "%Y%m"},
            }
            windows = []
            try:
                if kind == "value":
                    if value_kind != "integer":
                        raise ValueError()
                    start, end = int(lo), int(hi)
                    if start > end or end - start >= 200:
                        raise ValueError()
                    windows = [(str(v), str(v)) for v in range(start, end + 1)]
                else:
                    fmt = formats.get(kind, {}).get(value_kind)
                    if not fmt:
                        raise ValueError()
                    current, end = datetime.strptime(lo, fmt), datetime.strptime(
                        hi, fmt
                    )
                    if current > end:
                        raise ValueError()
                    while current <= end:
                        if len(windows) >= 200:
                            raise ValueError()
                        value = current.strftime(fmt)
                        windows.append((value, value))
                        current = (
                            (current + timedelta(days=1))
                            if kind == "day"
                            else current.replace(
                                year=current.year + (current.month == 12),
                                month=current.month % 12 + 1,
                            )
                        )
            except (ValueError, OverflowError):
                raise ValidationException(
                    "Khoảng backfill phải đúng định dạng watermark, theo thứ tự tăng và tối đa 200 phần."
                )
        plan.extend(
            {
                "table_id": key,
                "source_table": table.source_table,
                "sink_table": table.sink_table,
                "backfill_from": a,
                "backfill_to": b,
            }
            for a, b in windows
        )
        if len(plan) > 200:
            raise ValidationException(
                "Một đợt backfill tối đa 200 phần; hãy chia thành nhiều đợt."
            )
    return plan


async def data_health(session, pipe):
    policy = await session.get(PipelineOperationPolicy, pipe.id)
    # Freshness is the oldest successful load among current tables, not the
    # most recent success of an unrelated subset retry.
    rows = (
        await session.execute(
            select(PipelineTable.id, func.max(PipelineRun.finished_at))
            .outerjoin(
                PipelineTableRun,
                (PipelineTableRun.pipeline_table_id == PipelineTable.id)
                & (PipelineTableRun.status == "success"),
            )
            .outerjoin(PipelineRun, PipelineRun.id == PipelineTableRun.run_id)
            .where(PipelineTable.pipeline_id == pipe.id)
            .group_by(PipelineTable.id)
        )
    ).all()
    known = [finished for _, finished in rows if finished is not None]
    oldest = min(known) if known and len(known) == len(rows) else None
    age = (
        max(0, int((datetime.now(timezone.utc) - oldest).total_seconds() / 60))
        if oldest
        else None
    )
    limit = policy.freshness_minutes if policy else None
    statuses = await PipelineTableRunRepository(session).latest_terminal_per_ordinal(
        pipe.id
    )
    unavailable = sum(
        1
        for row in statuses
        if row["refresh_state"] in {"maintenance", "loading", "verifying", "failed"}
    )
    state = (
        "unavailable"
        if unavailable
        else (
            "unknown"
            if oldest is None
            else "late" if limit and age > limit else "ready"
        )
    )
    return {
        "state": state,
        "total_tables": len(rows),
        "verified_tables": len(known),
        "unavailable_tables": unavailable,
        "oldest_success_at": oldest,
        "age_minutes": age,
        "freshness_minutes": limit,
        # [2026-09-07] Whether anyone has answered the late-load question yet.
        # `freshness_minutes` is NULL both for "nobody ever set a threshold"
        # and for "an operator deliberately turned the alert off", and the
        # wizard has to treat those differently: the first should arrive
        # pre-filled from the schedule, the second must stay off. A policy row
        # only exists once someone has saved an answer, so its presence is the
        # distinction.
        "freshness_configured": policy is not None,
    }
