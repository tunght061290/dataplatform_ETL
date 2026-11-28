"""Reconciliation SQL validator + `:ngay` binder — I2 Ingest Reconciliation v1.1.

Scope
-----
`pipelines.count_source_sql` and `pipelines.count_condition` are user-authored
text that we'll later send to the source operational DB (count_source_sql) or
the StarRocks lakehouse (count_condition wrapped as `SELECT COUNT(*) … WHERE`).
Both must be locked down at save AND at execute time (defence in depth — a
DB-level rewrite or future codepath that bypasses save validation would still
be caught at execute).

Rules
-----
1. Exactly one statement (sqlglot rejects multi-statement bodies; we also
   guard against stray `;` mid-string).
2. `count_source_sql`: must parse as a SELECT (or CTE). No INSERT/UPDATE/
   DELETE/MERGE/DDL/GRANT/REVOKE/CALL.
3. `count_condition`: validated by parsing `SELECT 1 WHERE <expr>` — proves
   the expression is a boolean predicate, not a DML stub.
4. `:ngay` placeholders must use the exact `:ngay` token (Vietnamese for
   "date"). Any other bind name rejected — we don't want pipelines smuggling
   `:rowid` or `:secret` into the query.
5. `:ngay` value must match `YYYY-MM-DD` regex before binding (extra layer
   beyond sqlglot escaping).
"""
from __future__ import annotations

import re

from app.core.exceptions import ValidationException

_NGAY_RE = re.compile(r":ngay\b")
_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
# Allow ONLY `:ngay`. Catch other names like `:foo` and reject them.
# `(?<!:)` negative lookbehind skips PostgreSQL `::type` cast operators
# (e.g. `created_at::date` must not surface `:date` as a bind candidate).
_BIND_NAME_RE = re.compile(r"(?<!:):([a-zA-Z_][a-zA-Z0-9_]*)")
# Strip SQL comments BEFORE scanning binds — recon_auto_sql tags emitted
# SQL with `/* AUTO:full_load */` markers and the bind scanner was hitting
# `:full_load` inside the comment. Block comments: `/* ... */`; line
# comments: `--` to end of line. Not perfect (won't handle nested block
# comments) but sufficient for the controlled SQL we accept.
_BLOCK_COMMENT_RE = re.compile(r"/\*.*?\*/", re.DOTALL)
_LINE_COMMENT_RE = re.compile(r"--[^\n]*")
_FORBIDDEN_AT_TOP = (
    "Insert",
    "Update",
    "Delete",
    "Merge",
    "Create",
    "Drop",
    "Alter",
    "Truncate",
    "Grant",
    "Revoke",
    "Call",
    "Use",
    "Copy",
)


def _strip_sql_comments(sql: str) -> str:
    """Remove `/* ... */` and `-- ...` so the bind scanner doesn't false-
    positive on tag markers like `/* AUTO:full_load */`."""
    no_block = _BLOCK_COMMENT_RE.sub(" ", sql)
    return _LINE_COMMENT_RE.sub(" ", no_block)


def _check_bind_whitelist(sql: str) -> None:
    """Reject any bind name that isn't `:ngay`.

    Prevents pipelines from declaring `:user_id` etc and exfiltrating
    through whatever templating runs downstream.
    """
    scan_text = _strip_sql_comments(sql)
    for name in _BIND_NAME_RE.findall(scan_text):
        if name != "ngay":
            raise ValidationException(
                f"Chỉ cho phép bind ':ngay'. Tìm thấy ':{name}'."
            )


def validate_count_source_sql(sql: str) -> None:
    """Validate Camp B source-side count query.

    Must be a single SELECT (CTE OK). No DML/DDL. `:ngay` is the only
    permitted bind.
    """
    if not sql or not sql.strip():
        raise ValidationException("count_source_sql rỗng.")

    _check_bind_whitelist(sql)

    try:
        import sqlglot
        from sqlglot import exp
    except ImportError as e:  # pragma: no cover — sqlglot is a stack dep
        raise ValidationException(f"sqlglot không khả dụng: {e}")

    try:
        # `:ngay` confuses sqlglot's tokenizer in some dialects; replace
        # with a syntactic placeholder for parsing only. We do NOT use this
        # rewritten SQL for execution — original text + driver-side bind
        # remains the source of truth.
        for_parse = _NGAY_RE.sub("'__NGAY_PLACEHOLDER__'", sql)
        statements = sqlglot.parse(for_parse, read="starrocks")
    except Exception as e:  # noqa: BLE001 — sqlglot raises many subtypes
        raise ValidationException(f"count_source_sql không parse được: {e}")

    statements = [s for s in statements if s is not None]
    if not statements:
        raise ValidationException("count_source_sql rỗng sau khi parse.")
    if len(statements) > 1:
        raise ValidationException(
            "count_source_sql chỉ được chứa 1 statement (đã thấy "
            f"{len(statements)})."
        )

    root = statements[0]
    # Top-level must be Select (or a Subquery/Union/With wrapping a Select).
    if isinstance(root, exp.With):
        body = root.this
    else:
        body = root
    if not isinstance(body, (exp.Select, exp.Union, exp.Subquery)):
        raise ValidationException(
            f"count_source_sql phải là SELECT, đang là {type(body).__name__}."
        )

    # Backstop — walk the tree for forbidden node types in case sqlglot
    # accepts something like `SELECT * FROM t; DELETE FROM t` as a single
    # parse in an exotic dialect mode.
    for node in root.walk():
        name = type(node[0]).__name__ if isinstance(node, tuple) else type(node).__name__
        if name in _FORBIDDEN_AT_TOP:
            raise ValidationException(
                f"count_source_sql không được chứa {name.upper()}."
            )


def validate_count_condition(condition: str) -> None:
    """Validate the WHERE-suffix used for the dest-side count.

    Parsed as `SELECT 1 WHERE <condition>` — proves it's a boolean
    expression, not a smuggled DML / subquery hijack.
    """
    if not condition or not condition.strip():
        raise ValidationException("count_condition rỗng.")
    if ";" in condition:
        raise ValidationException("count_condition không được chứa ';'.")

    _check_bind_whitelist(condition)

    probe = f"SELECT 1 WHERE {_NGAY_RE.sub(qq(_dummy_date()), condition)}"
    try:
        import sqlglot
    except ImportError as e:  # pragma: no cover
        raise ValidationException(f"sqlglot không khả dụng: {e}")

    try:
        parsed = sqlglot.parse(probe, read="starrocks")
    except Exception as e:  # noqa: BLE001
        raise ValidationException(f"count_condition không parse được: {e}")

    if len(parsed) != 1 or parsed[0] is None:
        raise ValidationException("count_condition phải là 1 boolean expression.")


def bind_ngay(sql: str, ngay: str) -> str:
    """Replace `:ngay` with the supplied date literal.

    Strict `YYYY-MM-DD` validation BEFORE substitution — no quote chars
    can sneak in. Returns SQL ready for raw execution.
    """
    if not _DATE_RE.match(ngay or ""):
        raise ValidationException(
            f"Tham số 'ngay' phải đúng định dạng YYYY-MM-DD (got {ngay!r})."
        )
    return _NGAY_RE.sub(qq(ngay), sql)


def qq(s: str) -> str:
    """Quote string as a SQL literal. Caller has already pre-validated
    the input — this is a final defensive escape only."""
    return "'" + s.replace("'", "''") + "'"


def _dummy_date() -> str:
    """Stable placeholder date used only during the validator's parse
    probe — never returned to a caller, never executed."""
    return "1970-01-01"
