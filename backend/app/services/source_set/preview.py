"""What the wizard shows before a source set is saved.

Lists the member tables the source dictionary has for one period (or the
snapshot), which of them the configuration takes, which it would miss and
which are new, how their structures differ, and the column list the target
would receive — the same contract a run builds, so what is shown is what will
load.
"""
from __future__ import annotations

import asyncio
from collections import Counter
from datetime import date
from typing import Any, Optional

from app.core.exceptions import ValidationException
from app.services.source_set import contract as ct
from app.services.source_set import dialects as dl
from app.services.source_set import discovery as disc
from app.services.source_set import periods as per
from app.services.source_set.config import MEMBER_TOKEN, KEY_LENGTH, parse_config, valid_period


async def preview_source_set(
    source_conn: Any,
    raw: dict[str, Any],
    *,
    sink_table: Optional[str] = None,
    period: Optional[str] = None,
    today: Optional[date] = None,
    target_columns=None,
) -> dict[str, Any]:
    from app.services.source_set.planner import _local_now, fetch_target_columns

    try:
        dialect = dl.for_db(getattr(source_conn, "db_type", None))
    except ValueError as exc:
        raise ValidationException(str(exc)) from exc
    draft = dict(raw or {})
    pattern = MEMBER_TOKEN in str(draft.get("schema") or "") + str(draft.get("table") or "") or bool(
        draft.get("schema_prefix"))
    choose_all = pattern and not draft.get("include")
    if choose_all:
        draft["include"] = ["PREVIEW"]  # replaced by what the dictionary lists
    try:
        cfg = parse_config(draft)
    except ValueError as exc:
        raise ValidationException(str(exc)) from exc
    if cfg.db_link and not dialect.db_link:
        raise ValidationException(f"Db link chỉ dùng với nguồn Oracle, không dùng với {dialect.label}.")
    today = today or _local_now().date()
    if cfg.kind == "periodic":
        month = (period or "").strip() or per.current_period(cfg, today)
        if not valid_period(month, cfg.unit):
            example = per.current_period(cfg, today)
            raise ValidationException(
                f"Kỳ xem trước gồm {KEY_LENGTH[cfg.unit]} chữ số, ví dụ {example}."
            )
        periods: list[Optional[str]] = [month]
    else:
        month = None
        periods = [None]
    params = disc.source_params(source_conn)
    try:
        found = await asyncio.to_thread(disc.discover_sync, params, cfg, periods)
    except Exception as exc:  # noqa: BLE001
        raise ValidationException(f"Không đọc được từ điển nguồn: {str(exc)[:300]}") from exc

    key = str.casefold
    codes = sorted({m.code for m in found.found}, key=key)
    include = codes if choose_all else cfg.expected_codes()
    excluded = {key(c) for c in cfg.exclude}
    wanted = {key(c) for c in include}
    members = [m for m in found.found if key(m.code) in wanted and key(m.code) not in excluded]
    missing = sorted((c for c in include if key(c) not in {key(x) for x in codes}), key=key)
    new_codes = [c for c in codes if key(c) not in wanted and key(c) not in excluded]

    # Structure groups: members sharing exactly the same columns and types.
    def signature(m: disc.MemberObject) -> tuple:
        return tuple(sorted((c["name"], c["data_type"]) for c in m.columns))

    groups = Counter(signature(m) for m in members)
    union = sorted({c["name"] for m in members for c in m.columns})
    structures = []
    for sig, n in groups.most_common():
        names = {name for name, _ in sig}
        structures.append({
            "members": sorted(m.code for m in members if signature(m) == sig),
            "count": n,
            "columns": len(sig),
            "missing_columns": sorted(set(union) - names)[:40],
        })

    contract_view: dict[str, Any] = {}
    error: Optional[str] = None
    target_name = (sink_table or "").strip() or None
    target = None
    if target_name:
        target = await (target_columns or fetch_target_columns)(target_name)
    if members:
        try:
            contract = ct.build_contract(cfg, {m.key: m.columns for m in members}, target, dialect)
            biggest = max(members, key=lambda m: m.num_rows or 0)
            sample = ct.member_select(
                cfg, contract, owner=biggest.owner, table=biggest.table, code=biggest.code,
                period=biggest.period, member_columns=biggest.columns, table_ordinal=0, dialect=dialect,
            )
            contract_view = {
                "columns": [
                    {"name": c.name, "role": c.role, "type": dialect.display(c.sql_type), "in_target": c.in_target,
                     "missing_in": len(c.missing_in), "checked": c.checked}
                    for c in contract.columns
                ],
                "added": contract.added,
                "target_only": contract.target_only,
                "checked": contract.checked_columns,
                "warnings": contract.warnings,
                "must_be_empty": contract.must_be_empty,
                "sample_member": f"{biggest.owner}.{biggest.table}",
                "sample_sql": sample[:20000],
            }
        except ct.ContractBlocked as exc:
            error = str(exc)
    return {
        "source": cfg.label,
        "source_type": dialect.label,
        "period": month,
        "table": cfg.table_for(month),
        "target_exists": target is not None,
        "members": [
            {"code": m.code, "owner": m.owner, "table": m.table, "created": m.created.isoformat() if m.created else None,
             "num_rows": m.num_rows, "columns": len(m.columns), "status": m.status}
            for m in members
        ],
        "member_count": len(members),
        "rows_estimate": sum(m.num_rows or 0 for m in members),
        "include": include,
        "missing": missing,
        "new": new_codes,
        "structures": structures,
        "union_columns": len(union),
        "contract": contract_view,
        "blocked": error,
        "dictionary_ms": found.elapsed_ms,
    }
