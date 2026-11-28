"""One column list for the target, and one SELECT per member that fills it.

Province copies of a table do not share a structure: DANHBA_DDS_092026 has
eight (HCM 67 columns, AGG 65, most 74; 76 names in all, 19/10/2026). The
union is taken by column **name**. Every member SELECT emits every column of
the canonical list, in the same order and with the same type, so the members
UNION ALL in one reader and every CSV file of the load has one header:

- a column the member lacks, or one the target keeps NULL by rule, is
  ``CAST(NULL AS <type>)``;
- the member code and the month are constants (``'HNI' AS MA_TINH``);
- numbers are cast to the target's DECIMAL(P,S) — exactly when the member's
  declared type fits, otherwise through the platform's checked cast (a value
  that does not fit stops the read with the column named, never rounds);
- dates keep the platform's projection (a year below 1000 becomes NULL,
  timestamps with zone in UTC).

The target table is the contract when it exists. A column a member has and
the target lacks is added to it by the platform's schema policy (preflight
``ADD COLUMN``); a type that changes family (text where a number was) stops
the load before anything is written.
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Any, Optional

from app.services.source_set.config import SourceSetConfig

_NUMERIC_BASES = {"NUMBER", "FLOAT", "BINARY_FLOAT", "BINARY_DOUBLE", "INTEGER", "DECIMAL"}
_CHAR_BASES = {"VARCHAR2", "NVARCHAR2", "CHAR", "NCHAR", "VARCHAR"}
_LOB_TEXT = {"CLOB", "NCLOB", "LONG"}
_BINARY = {"RAW", "BLOB", "LONG RAW"}
_SS_NUMERIC = {"decimal", "numeric", "int", "integer", "bigint", "smallint", "tinyint", "mediumint", "double", "float", "real"}
_SS_TEXT = {"varchar", "char", "text", "tinytext", "mediumtext", "longtext", "json"}
_SS_TEMPORAL = {"date", "datetime", "timestamp", "time"}
_SS_BINARY = {"blob", "tinyblob", "mediumblob", "longblob", "varbinary", "binary"}
STANDARD_PRECISION, STANDARD_SCALE = 38, 18


class ContractBlocked(ValueError):
    """The members cannot be read into one column list without losing data."""


def _family(base: str) -> str:
    base = base.upper()
    if base in _NUMERIC_BASES:
        return "number"
    if base in _CHAR_BASES:
        return "text"
    if base in _LOB_TEXT:
        return "lob"
    if base == "DATE" or base.startswith("TIMESTAMP"):
        return "temporal"
    if base in _BINARY:
        return "binary"
    return "other:" + base


def _target_family(data_type: str) -> str:
    dt = (data_type or "").lower()
    if dt in _SS_NUMERIC:
        return "number"
    if dt in _SS_TEXT:
        return "text"
    if dt in _SS_TEMPORAL:
        return "temporal"
    if dt in _SS_BINARY:
        return "binary"
    return "other:" + dt


@dataclass
class TargetColumn:
    name: str
    data_type: str  # information_schema DATA_TYPE (decimal, varchar, ...)
    column_type: str  # decimal(38,10), varchar(10), longtext
    precision: Optional[int] = None
    scale: Optional[int] = None
    char_length: Optional[int] = None
    nullable: bool = True


@dataclass
class CanonicalColumn:
    name: str
    role: str  # source | member | period | null
    oracle_type: str  # the type every member's expression is cast/typed as
    snapshot: dict[str, Any]  # crawl-cache shaped column for preflight
    decimal: Optional[tuple[int, int]] = None  # target DECIMAL(P,S) for numbers
    checked: bool = False  # some member needs the checked cast
    in_target: bool = True
    missing_in: list[str] = field(default_factory=list)
    # Members whose type for this column the target cannot hold; read as NULL,
    # allowed only while they hold no rows (`Contract.must_be_empty`).
    null_members: list[str] = field(default_factory=list)


@dataclass
class Contract:
    columns: list[CanonicalColumn]
    numeric_profile: dict[str, Any]
    added: list[str]  # source columns the target lacks (preflight adds them)
    target_only: list[str]  # target columns no member has (loaded as NULL)
    warnings: list[str]
    checked_columns: list[str]  # order fixes the checked-cast codes
    # member key → columns it cannot fill; such a member must have no rows.
    must_be_empty: dict[str, list[str]] = field(default_factory=dict)

    @property
    def names(self) -> list[str]:
        return [c.name for c in self.columns]

    def snapshot(self) -> list[dict[str, Any]]:
        return [c.snapshot for c in self.columns]


def _oracle_type_for(member_cols: list[dict[str, Any]]) -> str:
    """One Oracle type that holds every member's values of a column."""
    bases = {str(c["base_type"]).upper() for c in member_cols}
    families = {_family(b) for b in bases}
    family = "lob" if "lob" in families else next(iter(families))
    if family == "number":
        if bases & {"FLOAT", "BINARY_FLOAT", "BINARY_DOUBLE"}:
            return "BINARY_DOUBLE" if bases <= {"BINARY_DOUBLE", "BINARY_FLOAT"} else "NUMBER"
        if any(c.get("precision") is None for c in member_cols):
            return "NUMBER"
        integer = max(int(c["precision"]) - int(c.get("scale") or 0) for c in member_cols)
        scale = max(int(c.get("scale") or 0) for c in member_cols)
        return f"NUMBER({min(38, integer + scale)},{scale})"
    if family == "text":
        n = max(int(c.get("data_length") or 1) for c in member_cols)
        kind = "NVARCHAR2" if bases & {"NVARCHAR2", "NCHAR"} else "VARCHAR2"
        limit = 2000 if kind == "NVARCHAR2" else 4000
        return f"{kind}({min(limit, max(1, n))})"
    if family == "lob":
        return "NCLOB" if "NCLOB" in bases else "CLOB"
    if family == "temporal":
        stamps = [b for b in bases if b.startswith("TIMESTAMP")]
        if not stamps:
            return "DATE"
        return sorted(stamps, key=len)[-1]
    if family == "binary":
        if "BLOB" in bases or "LONG RAW" in bases:
            return "BLOB"
        n = max(int(c.get("data_length") or 1) for c in member_cols)
        return f"RAW({min(2000, n)})"
    raise ContractBlocked(f"kiểu {', '.join(sorted(bases))} chưa hỗ trợ khi gộp bảng")


def _target_decimal(target: TargetColumn) -> Optional[tuple[int, int]]:
    dt = target.data_type.lower()
    if dt in {"decimal", "numeric"}:
        return int(target.precision or 38), int(target.scale or 0)
    m = {"tinyint": 3, "smallint": 5, "mediumint": 7, "int": 10, "integer": 10, "bigint": 19}.get(dt)
    return (m, 0) if m else None


def _fits(member: dict[str, Any], p: int, s: int) -> bool:
    if member.get("precision") is None or str(member["base_type"]).upper() != "NUMBER":
        return False
    mp, ms = int(member["precision"]), int(member.get("scale") or 0)
    if ms < 0:
        return False
    return mp - ms <= p - s and ms <= s


def _text_length(target: TargetColumn) -> int:
    if target.char_length:
        return max(1, min(4000, int(target.char_length)))
    return 4000


def _constant_type(target: Optional[TargetColumn], value: str) -> tuple[str, str, Optional[tuple[int, int]]]:
    """(Oracle type, literal, decimal) for a member code / period constant."""
    if target is not None and _target_family(target.data_type) == "number":
        if not value.isdigit():
            raise ContractBlocked(
                f"cột {target.name} ở đích là số nhưng giá trị gắn thêm '{value}' không phải số"
            )
        p, s = _target_decimal(target) or (max(len(value), 1), 0)
        return f"NUMBER({p},{s})", value, (p, s)
    n = _text_length(target) if target is not None else max(16, len(value))
    if len(value) > n:
        raise ContractBlocked(f"giá trị '{value}' dài hơn cột {target.name if target else ''} ({n})")
    return f"VARCHAR2({n})", "'" + value.replace("'", "''") + "'", None


def build_contract(
    cfg: SourceSetConfig,
    members: dict[str, list[dict[str, Any]]],
    target: Optional[list[TargetColumn]],
) -> Contract:
    """``members``: member key (``OWNER.TABLE``) → its dictionary columns."""
    if not members:
        raise ContractBlocked("không có thành viên nào để dựng danh sách cột")
    derived = {n for n in (cfg.member_column, cfg.period_column) if n}
    by_name: dict[str, dict[str, dict[str, Any]]] = {}
    first_seen: dict[str, tuple[int, int]] = {}
    for m_index, (key, cols) in enumerate(members.items()):
        for col in cols:
            name = str(col["name"]).upper()
            if name in derived:
                raise ContractBlocked(
                    f"thành viên {key} đã có cột {name} — trùng tên cột gắn thêm, đổi tên cột đích"
                )
            by_name.setdefault(name, {})[key] = col
            first_seen.setdefault(name, (int(col.get("column_id") or 0), m_index))

    blocked: list[str] = []
    warnings: list[str] = []
    target_by_name = {t.name.upper(): t for t in (target or [])}
    # Columns some members keep as numbers or dates and others as text (CCBS
    # THUEBAO_LDS.KHUYENMAI_ID: NUMBER(10,0) in some provinces, VARCHAR2(100)
    # in others, text in the target): read as text, which loses nothing.
    as_text: dict[str, str] = {}
    null_members: dict[str, list[str]] = {}
    for name, per_member in by_name.items():
        families = {_family(str(c["base_type"])) for c in per_member.values()}
        if len(families - {"text", "lob"}) <= 1 and not ((families - {"text", "lob"}) and families & {"text", "lob"}):
            continue  # one family (text and LOB mix freely)
        kinds = ", ".join(sorted({c["data_type"] for c in per_member.values()}))
        tgt = target_by_name.get(name)
        if tgt is None or _target_family(tgt.data_type) == "text":
            as_text[name] = "lob" if "lob" in families else "text"
            warnings.append(f"cột {name} khác kiểu giữa các thành viên ({kinds}): đọc dạng chữ")
            continue
        want = _target_family(tgt.data_type)
        odd = sorted(k for k, c in per_member.items() if _family(str(c["base_type"])) != want)
        if len(odd) == len(per_member):
            blocked.append(f"{name}: nguồn {kinds} nhưng đích {tgt.column_type}")
            continue
        # The target's type is what most members have; the others cannot be
        # read into it. Fine while they are empty (CCS_DCG, 19/10/2026).
        null_members[name] = odd
        warnings.append(
            f"cột {name}: {', '.join(odd[:5])} khai kiểu khác đích {tgt.column_type} — chỉ nạp khi các bảng này rỗng"
        )

    for name in derived:
        if target is not None and name not in target_by_name:
            warnings.append(f"cột {name} chưa có ở đích, sẽ được thêm")
    for name in cfg.null_columns:
        if name not in by_name and name not in target_by_name:
            blocked.append(f"{name}: cột ép NULL không có ở nguồn lẫn đích")

    # Order: the target's own; columns the target lacks follow in the order
    # the members first show them. Without a target: added columns first.
    if target is not None:
        order = [t.name.upper() for t in target]
        extra = sorted((n for n in by_name if n not in target_by_name), key=lambda n: first_seen[n])
        order += [n for n in (cfg.member_column, cfg.period_column) if n and n not in target_by_name]
        order += extra
    else:
        order = [n for n in (cfg.member_column, cfg.period_column) if n]
        order += sorted(by_name, key=lambda n: first_seen[n])

    columns: list[CanonicalColumn] = []
    profile: dict[str, Any] = {}
    added: list[str] = []
    target_only: list[str] = []
    all_keys = list(members)
    for name in order:
        tgt = target_by_name.get(name)
        if name == cfg.member_column or name == cfg.period_column:
            role = "member" if name == cfg.member_column else "period"
            dec = None
            if tgt is not None and _target_family(tgt.data_type) == "number":
                dec = _target_decimal(tgt) or (19, 0)
                otype = f"NUMBER({dec[0]},{dec[1]})"
                profile[name] = {"p": dec[0], "s": dec[1], "origin": "sink"}
            elif tgt is not None and _target_family(tgt.data_type) != "text":
                blocked.append(f"{name}: cột gắn thêm phải là chữ hoặc số ở đích, đang là {tgt.column_type}")
                continue
            else:
                default = 6 if role == "period" else 30
                otype = f"VARCHAR2({_text_length(tgt) if tgt is not None and tgt.char_length else default})"
            columns.append(CanonicalColumn(
                name=name, role=role, oracle_type=otype, decimal=dec, in_target=tgt is not None,
                snapshot={"name": name, "data_type": otype, "nullable": False},
            ))
            continue
        per_member = by_name.get(name, {})
        if not per_member:
            if tgt is None:
                continue
            if not tgt.nullable:
                blocked.append(f"{name}: cột đích NOT NULL nhưng không thành viên nào có")
                continue
            target_only.append(name)
        odd = null_members.get(name, [])
        if odd:
            per_member = {k: c for k, c in per_member.items() if k not in odd}
        if tgt is not None and per_member:
            fam = {_family(str(c["base_type"])) for c in per_member.values()}
            tfam = _target_family(tgt.data_type)
            ok = (
                fam <= {tfam}
                or (tfam == "text" and fam <= {"text", "lob", "number", "temporal"})
                or (fam <= {"text", "lob"} and tfam == "text")
            )
            if not ok:
                blocked.append(f"{name}: nguồn {', '.join(sorted(fam))} nhưng đích {tgt.column_type}")
                continue
        try:
            if name in as_text:
                width = max(
                    int(c.get("data_length") or 1) if _family(str(c["base_type"])) in ("text", "lob") else 40
                    for c in per_member.values()
                )
                otype = "CLOB" if as_text[name] == "lob" else f"VARCHAR2({min(4000, width)})"
            elif per_member:
                otype = _oracle_type_for(list(per_member.values()))
            else:
                otype = _oracle_type_from_target(tgt)
        except ContractBlocked as exc:
            blocked.append(f"{name}: {exc}")
            continue
        dec: Optional[tuple[int, int]] = None
        checked = False
        if name not in as_text and per_member and _family(str(next(iter(per_member.values()))["base_type"])) == "number" and (
            tgt is None or _target_decimal(tgt) is not None
        ):
            if tgt is not None:
                dec = _target_decimal(tgt)
            elif otype.startswith("NUMBER("):
                p, s = re.findall(r"\d+", otype[len("NUMBER"):])[:2]
                dec = (int(p), int(s))
            elif otype == "NUMBER":
                dec = (STANDARD_PRECISION, STANDARD_SCALE)
            if dec:
                checked = any(not _fits(c, *dec) for c in per_member.values())
                otype = f"NUMBER({dec[0]},{dec[1]})"
                profile[name] = {
                    "p": dec[0], "s": dec[1],
                    "origin": "sink" if tgt is not None else "standard",
                }
        elif not per_member and tgt is not None and _target_decimal(tgt):
            dec = _target_decimal(tgt)
            otype = f"NUMBER({dec[0]},{dec[1]})"
            profile[name] = {"p": dec[0], "s": dec[1], "origin": "sink"}
        missing = [k for k in all_keys if k not in per_member and k not in odd]
        if per_member and missing and tgt is not None and not tgt.nullable:
            blocked.append(f"{name}: cột đích NOT NULL nhưng {len(missing)} thành viên không có")
            continue
        role = "null" if name in cfg.null_columns or not per_member else "source"
        if tgt is None:
            added.append(name)
        sample_col = next(iter(per_member.values()), None)
        columns.append(CanonicalColumn(
            name=name, role=role, oracle_type=otype, decimal=dec, checked=checked,
            in_target=tgt is not None, missing_in=missing if per_member else [], null_members=list(odd),
            snapshot={
                "name": name,
                "data_type": otype if dec or sample_col is None or name in as_text else _widest_type_string(per_member),
                "nullable": True,
            },
        ))
    if blocked:
        raise ContractBlocked("; ".join(blocked[:20]) + (f" và {len(blocked) - 20} cột khác" if len(blocked) > 20 else ""))
    checked_columns = sorted(c.name for c in columns if c.checked)
    must_be_empty: dict[str, list[str]] = {}
    for col in columns:
        for key in col.null_members:
            must_be_empty.setdefault(key, []).append(col.name)
    return Contract(
        columns=columns,
        numeric_profile={"columns": profile, "origin": "source_set"},
        added=added,
        target_only=target_only,
        warnings=warnings,
        checked_columns=checked_columns,
        must_be_empty=must_be_empty,
    )


def _widest_type_string(per_member: dict[str, dict[str, Any]]) -> str:
    cols = list(per_member.values())
    try:
        return _oracle_type_for(cols)
    except ContractBlocked:
        return str(cols[0]["data_type"])


def _oracle_type_from_target(tgt: Optional[TargetColumn]) -> str:
    if tgt is None:
        return "VARCHAR2(4000)"
    fam = _target_family(tgt.data_type)
    if fam == "number":
        dec = _target_decimal(tgt)
        if dec:
            return f"NUMBER({dec[0]},{dec[1]})"
        return "BINARY_DOUBLE"
    if fam == "temporal":
        return "DATE" if tgt.data_type.lower() == "date" else "TIMESTAMP(6)"
    if fam == "binary":
        return "BLOB"
    if tgt.data_type.lower() in {"text", "mediumtext", "longtext"}:
        return "CLOB"
    return f"VARCHAR2({_text_length(tgt)})"


def member_select(
    cfg: SourceSetConfig,
    contract: Contract,
    *,
    owner: str,
    table: str,
    code: str,
    period: Optional[str],
    member_columns: list[dict[str, Any]],
    table_ordinal: int,
) -> str:
    """The SELECT of one member, emitting the canonical columns in order."""
    from app.core.config import settings
    from app.services.codegen.numeric_profile import assert_code, oracle_number_cast, rounding_accepted
    from app.services.codegen.seatunnel_generator import (
        _oracle_singlestore_temporal_expr,
        _oracle_text_serialization_expr,
    )

    have = {str(c["name"]).upper(): c for c in member_columns}
    parts: list[str] = []
    for col in contract.columns:
        alias = f'"{col.name}"'
        if col.role == "member":
            _t, literal, _d = _constant_type(_target_like(col), code)
            parts.append(f"CAST({literal} AS {col.oracle_type}) AS {alias}")
            continue
        if col.role == "period":
            value = cfg.period_value(period) if period else ""
            _t, literal, _d = _constant_type(_target_like(col), value)
            parts.append(f"CAST({literal} AS {col.oracle_type}) AS {alias}")
            continue
        member = have.get(col.name)
        if col.role == "null" or member is None or f"{owner}.{table}" in col.null_members:
            parts.append(f"CAST(NULL AS {col.oracle_type}) AS {alias}")
            continue
        base = str(member["base_type"]).upper()
        if col.decimal and _family(base) == "number":
            p, s = col.decimal
            if _fits(member, p, s):
                parts.append(f'CAST(src."{member["name"]}" AS NUMBER({p},{s})) AS {alias}')
            else:
                code_no = assert_code(table_ordinal, contract.checked_columns.index(col.name))
                expr = oracle_number_cast(
                    str(member["name"]), p, s, code_no,
                    check_scale=not rounding_accepted({"p": p, "s": s}),
                )
                parts.append(f"{expr} AS {alias}")
            continue
        text_expr = _oracle_text_serialization_expr(str(member["name"]), str(member["data_type"]))
        if text_expr:
            parts.append(text_expr.rsplit(" AS ", 1)[0] + f" AS {alias}")
            continue
        # Years below 1000 become NULL only where SingleStore DATETIME cannot
        # hold them; an Iceberg target keeps them, as its other loads do.
        temporal = None if (
            settings.USE_ICEBERG_SINK or col.oracle_type.startswith(("VARCHAR2", "NVARCHAR2", "CLOB", "NCLOB"))
        ) else _oracle_singlestore_temporal_expr(str(member["name"]), str(member["data_type"]))
        if temporal:
            parts.append(temporal.rsplit(" AS ", 1)[0] + f" AS {alias}")
            continue
        q = f'src."{member["name"]}"'
        textual = col.oracle_type.startswith(("VARCHAR2", "NVARCHAR2")) or col.oracle_type in ("CLOB", "NCLOB")
        if textual and _family(base) == "number":
            parts.append(f"TO_CHAR({q}) AS {alias}")
            continue
        if textual and _family(base) == "temporal":
            parts.append(f"TO_CHAR({q}, 'YYYY-MM-DD HH24:MI:SS') AS {alias}")
            continue
        if col.oracle_type in ("CLOB", "NCLOB") and _family(base) == "text":
            q = f"TO_{'N' if col.oracle_type == 'NCLOB' else ''}CLOB({q})"
        elif col.oracle_type.startswith("NVARCHAR2") and base in ("VARCHAR2", "CHAR"):
            q = f"TO_NCHAR({q})"
        parts.append(f"{q} AS {alias}")
    link = f"@{cfg.db_link}" if cfg.db_link else ""
    return f'SELECT {", ".join(parts)} FROM "{owner}"."{table}"{link} src'


def _target_like(col: CanonicalColumn) -> Optional[TargetColumn]:
    if col.decimal:
        return TargetColumn(col.name, "decimal", f"decimal({col.decimal[0]},{col.decimal[1]})",
                            precision=col.decimal[0], scale=col.decimal[1])
    m = re.search(r"\((\d+)", col.oracle_type)
    n = int(m.group(1)) if m else 4000
    return TargetColumn(col.name, "varchar", f"varchar({n})", char_length=n)


def pack_readers(weights: dict[str, int], readers: int) -> list[list[str]]:
    """Members into at most ``readers`` groups of even weight (largest first)."""
    readers = max(1, min(readers, len(weights)))
    groups: list[list[str]] = [[] for _ in range(readers)]
    loads = [0] * readers
    for key, weight in sorted(weights.items(), key=lambda kv: (-kv[1], kv[0])):
        i = loads.index(min(loads))
        groups[i].append(key)
        loads[i] += max(1, weight)
    return [sorted(g) for g in groups if g]
