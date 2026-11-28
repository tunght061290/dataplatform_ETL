"""Readiness `check_sql` validator — M1a (proposal §RC-2).

Rules
-----
1. Exactly one statement. Multi-statement `SELECT 1; DROP TABLE x` rejected
   ở 2 lớp: split-on-`;` heuristic TRƯỚC parse (catches dialect quirks where
   sqlglot would only see statement #1), và `sqlglot.parse` returning >1
   element AFTER parse.
2. Top-level must be `SELECT` hoặc `WITH ... SELECT` (CTE). Bất kỳ DDL/DML
   nào (INSERT/UPDATE/DELETE/MERGE/CREATE/DROP/ALTER/TRUNCATE/GRANT/REVOKE/
   CALL/USE/SET) → reject.
3. Walk full AST sau khi parse — backstop trong trường hợp dialect parser
   nhét DML node ẩn sâu (e.g. SELECT ... FROM (INSERT ... RETURNING) — PG
   only). Defense in depth.

KHÔNG dùng `read=` dialect cố định — operator có thể trỏ check vào PG /
MySQL / SR. sqlglot default dialect đã đủ chặt cho SELECT shape.
"""
from __future__ import annotations

from app.modules.pipeline.exceptions import InvalidReadinessSqlError


_FORBIDDEN_NODE_NAMES = frozenset(
    {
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
        "Set",
        "Copy",
        "Lock",
    }
)


def _split_statements_heuristic(sql: str) -> list[str]:
    """Tách statement theo `;` ngoài quotes/comments — heuristic đơn giản,
    catch trường hợp sqlglot bỏ qua tail sau lỗi parse statement đầu.

    Không cần hoàn hảo: chỉ cần phát hiện "có nhiều hơn 1 statement không
    rỗng". Trailing `;` được tha (whitespace/empty segments bỏ).
    """
    out: list[str] = []
    buf: list[str] = []
    i = 0
    n = len(sql)
    in_single = False
    in_double = False
    in_line_comment = False
    in_block_comment = False
    while i < n:
        ch = sql[i]
        nxt = sql[i + 1] if i + 1 < n else ""
        if in_line_comment:
            buf.append(ch)
            if ch == "\n":
                in_line_comment = False
            i += 1
            continue
        if in_block_comment:
            buf.append(ch)
            if ch == "*" and nxt == "/":
                buf.append(nxt)
                in_block_comment = False
                i += 2
                continue
            i += 1
            continue
        if in_single:
            buf.append(ch)
            if ch == "'" and nxt == "'":  # escaped quote
                buf.append(nxt)
                i += 2
                continue
            if ch == "'":
                in_single = False
            i += 1
            continue
        if in_double:
            buf.append(ch)
            if ch == '"':
                in_double = False
            i += 1
            continue
        # neutral state
        if ch == "-" and nxt == "-":
            in_line_comment = True
            buf.append(ch)
            i += 1
            continue
        if ch == "/" and nxt == "*":
            in_block_comment = True
            buf.append(ch)
            i += 1
            continue
        if ch == "'":
            in_single = True
            buf.append(ch)
            i += 1
            continue
        if ch == '"':
            in_double = True
            buf.append(ch)
            i += 1
            continue
        if ch == ";":
            segment = "".join(buf).strip()
            if segment:
                out.append(segment)
            buf = []
            i += 1
            continue
        buf.append(ch)
        i += 1
    tail = "".join(buf).strip()
    if tail:
        out.append(tail)
    return out


def validate_readiness_sql(sql: str) -> None:
    """Raise `InvalidReadinessSqlError` nếu `sql` không phải single SELECT/WITH.

    Caller (API + service.create_check / update_check) gọi TRƯỚC khi persist.
    Service `poll_until_ready_or_timeout` KHÔNG re-validate (defense-in-depth
    yêu cầu là validate at-save; runtime giả định row trong DB đã pass — nếu
    operator bypass save thì runtime sẽ lỗi natural vì SQL chạy fail).
    """
    if not sql or not sql.strip():
        raise InvalidReadinessSqlError("check_sql rỗng.")

    # Variables ({{ slice_to }}, run_date_offset(...)) are checked by
    # rendering them with a stand-in day; the rules below then see real SQL.
    from app.modules.pipeline.readiness_template import (
        is_templated,
        render_check_sql,
        sample_window,
    )

    if is_templated(sql):
        try:
            sql = render_check_sql(sql, window=sample_window())
        except ValueError as e:
            raise InvalidReadinessSqlError(str(e))

    # Pre-parse heuristic — nếu split-on-`;` thấy >1 segment thì reject ngay
    # để tránh dialect-specific parser chỉ thấy statement đầu.
    segments = _split_statements_heuristic(sql)
    if len(segments) > 1:
        raise InvalidReadinessSqlError(
            f"check_sql chỉ được 1 statement (đã thấy {len(segments)})."
        )

    try:
        import sqlglot
        from sqlglot import exp
    except ImportError as e:  # pragma: no cover — sqlglot là stack dep
        raise InvalidReadinessSqlError(f"sqlglot không khả dụng: {e}")

    try:
        statements = sqlglot.parse(sql)
    except Exception as e:  # noqa: BLE001 — sqlglot raises various subtypes
        raise InvalidReadinessSqlError(f"check_sql không parse được: {e}")

    statements = [s for s in statements if s is not None]
    if not statements:
        raise InvalidReadinessSqlError("check_sql rỗng sau khi parse.")
    if len(statements) > 1:
        raise InvalidReadinessSqlError(
            f"check_sql chỉ được 1 statement (đã thấy {len(statements)})."
        )

    root = statements[0]
    # Top-level WITH wraps a Select/Union; unwrap once.
    body = root.this if isinstance(root, exp.With) else root
    if not isinstance(body, (exp.Select, exp.Union, exp.Subquery)):
        raise InvalidReadinessSqlError(
            f"check_sql phải là SELECT/WITH, đang là {type(body).__name__}."
        )

    # Backstop AST walk — catch DML hidden trong dialect-specific node tree.
    for node in root.walk():
        candidate = node[0] if isinstance(node, tuple) else node
        name = type(candidate).__name__
        if name in _FORBIDDEN_NODE_NAMES:
            raise InvalidReadinessSqlError(
                f"check_sql không được chứa {name.upper()}."
            )
