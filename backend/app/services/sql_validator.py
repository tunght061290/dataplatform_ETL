"""SQL validator + auto-LIMIT injector — M4 SQL Workspace.

Phase 2.3 quy tắc đơn giản (không full SQL parser):
- DA / Business: chỉ được chạy SELECT (đơn lẻ).  Admin / DE: free.
- Chặn nhiều statements (`;` nằm giữa SQL) cho cả DA/Business — tránh injection.
- Auto LIMIT: nếu SELECT không có `LIMIT` ở mức ngoài cùng → append `LIMIT <N>`.

Phase 5+ có thể thay bằng `sqlglot` nếu cần parse chính xác hơn.
"""
from __future__ import annotations

import re

from app.core.exceptions import ForbiddenException, ValidationException

# Regex giúp gỡ comment trước khi check (giữ nguyên nội dung gốc khi trả lại).
_LINE_COMMENT_RE = re.compile(r"--[^\n]*")
_BLOCK_COMMENT_RE = re.compile(r"/\*.*?\*/", re.DOTALL)
_LIMIT_RE = re.compile(r"\blimit\b\s+\d+", re.IGNORECASE)
_SELECT_LEADING_RE = re.compile(r"^\s*(with\s|select\s)", re.IGNORECASE)
# [AUDIT 2026-06-10] Statement kinds NOT wrappable in `SELECT * FROM (… ) LIMIT N`
# (EXPLAIN/SHOW/DESCRIBE/DESC return a result-set but can't appear as a subquery).
# enforce_outer_limit must skip these or the wrap produces invalid SQL → cryptic
# 400 "Query execution failed". User-typed admin queries (admin/de roles only —
# DA/Business already blocked at validate_for_role).
_NON_WRAPPABLE_LEADING_RE = re.compile(
    r"^\s*(explain|show|describe|desc)\b", re.IGNORECASE
)
_FORBIDDEN_KEYWORDS = (
    "insert",
    "update",
    "delete",
    "drop",
    "create",
    "alter",
    "truncate",
    "grant",
    "revoke",
    "vacuum",
    "copy",
    "call",
    "do",
    "merge",
    "comment",
    "lock",
)


_READONLY_LEADING_RE = re.compile(
    r"^\s*(with\s|select\s|explain\s|show\s|describe\s|desc\s)", re.IGNORECASE
)
# Statements that read or write files or other systems with the platform's
# own credentials. Refused for every role, admin included: the lake account is
# privileged, and a query result must not be pushed to S3/HDFS nor a file read
# into a result (StarRocks: SELECT … INTO OUTFILE, FILES(), EXPORT, BROKER/
# ROUTINE LOAD via LOAD LABEL, SUBMIT TASK, INSTALL PLUGIN).
_DANGEROUS_FILE_PATTERNS = (
    re.compile(r"\binto\s+(?:outfile|dumpfile)\b", re.IGNORECASE),
    re.compile(r"\bload\s+(?:data|label)\b", re.IGNORECASE),
    re.compile(r"\bload_file\s*\(", re.IGNORECASE),
    re.compile(r"\bfiles\s*\(", re.IGNORECASE),
    re.compile(r"\bexport\s+table\b", re.IGNORECASE),
    re.compile(r"\bsubmit\s+task\b", re.IGNORECASE),
    re.compile(r"\binstall\s+plugin\b", re.IGNORECASE),
    re.compile(r"\bcreate\s+routine\s+load\b", re.IGNORECASE),
)


def _has_dangerous_file_op(sql: str) -> bool:
    return any(p.search(sql) for p in _DANGEROUS_FILE_PATTERNS)


def _has_unconnected_toplevel_selects(sql: str) -> bool:
    """True nếu SQL chứa >1 SELECT/WITH ở top-level không nối bằng
    UNION/INTERSECT/EXCEPT hoặc R_PAREN (kết thúc CTE/subquery)."""
    try:
        import sqlglot
        from sqlglot.tokens import TokenType
    except Exception:  # noqa: BLE001 — sqlglot missing → skip check
        return False

    stmt_starts = {TokenType.SELECT, TokenType.WITH}
    connectors = {
        TokenType.UNION, TokenType.INTERSECT, TokenType.EXCEPT, TokenType.R_PAREN,
    }
    try:
        tokens = sqlglot.tokenize(sql, dialect="starrocks")
    except Exception:  # noqa: BLE001 — tokenizer fail → skip
        return False

    depth = 0
    last_start_idx: int | None = None
    for i, tok in enumerate(tokens):
        if tok.token_type == TokenType.L_PAREN:
            depth += 1
            continue
        if tok.token_type == TokenType.R_PAREN:
            depth -= 1
            continue
        if depth != 0:
            continue
        if tok.token_type in stmt_starts:
            if last_start_idx is not None:
                connected = any(
                    tokens[j].token_type in connectors
                    for j in range(last_start_idx + 1, i)
                )
                if not connected:
                    return True
            last_start_idx = i
    return False


def _strip_comments(sql: str) -> str:
    """Gỡ comment để check keyword — nhưng KHÔNG dùng để execute."""
    s = _BLOCK_COMMENT_RE.sub(" ", sql)
    s = _LINE_COMMENT_RE.sub(" ", s)
    return s


def _check_single_readonly_body(sql: str, leading_re: "re.Pattern[str]") -> bool:
    stripped = _strip_comments(sql).strip().rstrip(";").strip()
    if not stripped:
        return False
    if not leading_re.match(stripped):
        return False
    if _has_dangerous_file_op(stripped):
        return False
    # Check có nhiều statement không (semicolon ở giữa, không phải cuối).
    if ";" in stripped:
        return False
    # Check không chứa keyword DDL/DML khác như từ độc lập.
    lowered = " " + stripped.lower() + " "
    for kw in _FORBIDDEN_KEYWORDS:
        if re.search(rf"\b{kw}\b", lowered):
            return False
    return True


def _is_select_only(sql: str) -> bool:
    """Trả True nếu SQL chỉ chứa SELECT/CTE đơn lẻ."""
    return _check_single_readonly_body(sql, _SELECT_LEADING_RE)


def _is_readonly_statement(sql: str) -> bool:
    """True for one read-only query or inspection statement (DE scope)."""
    return _check_single_readonly_body(sql, _READONLY_LEADING_RE)


def validate_for_role(sql: str, roles: list[str]) -> None:
    """Raise nếu SQL không hợp lệ với role hiện tại.

    - Mọi role: chặn multi-statement và lệnh đọc/ghi file hay hệ thống ngoài.
    - admin: statement đơn lẻ (trừ các lệnh trên).
    - de: chỉ SELECT / WITH / EXPLAIN / SHOW / DESCRIBE / DESC.
    - da / business / viewer: chỉ SELECT / WITH.
    """
    cleaned = _strip_comments(sql).strip().rstrip(";").strip()
    if not cleaned:
        raise ValidationException("SQL rỗng")
    if _has_dangerous_file_op(cleaned):
        raise ForbiddenException(
            "Không cho phép câu lệnh đọc/ghi file hoặc hệ thống ngoài "
            "(OUTFILE, FILES(), EXPORT, LOAD, SUBMIT TASK, INSTALL PLUGIN)."
        )
    if ";" in cleaned:
        raise ValidationException("Không cho phép nhiều statement (';' ở giữa SQL)")

    # [AUDIT 2026-07-14] Multi-statement không có `;` ngăn cách (vd. STARTER
    # SQL Workspace `-- Viết SQL của bạn ở đây\nSELECT 1 AS hello` khi user
    # gõ query lên trước dòng comment → 2 SELECT dính liền).
    # Trước fix: lọt validator → enforce_outer_limit fallback bọc text →
    # StarRocks trả syntax error khó hiểu ở màn Query Profile.
    # Heuristic: tokenize, tìm 2 SELECT/WITH top-level (depth=0) không được
    # nối bằng UNION/INTERSECT/EXCEPT hoặc R_PAREN (đóng CTE/subquery).
    if _has_unconnected_toplevel_selects(sql):
        raise ValidationException(
            "Không cho phép nhiều statement trong một câu SQL "
            "(phát hiện >1 SELECT ở top-level — kiểm tra xem có placeholder chưa xóa)"
        )

    if "admin" in roles:
        return

    if "de" in roles:
        if not _is_readonly_statement(sql):
            raise ForbiddenException(
                "Vai trò DE trên SQL Workspace chỉ được chạy truy vấn chỉ đọc "
                "(SELECT, WITH, EXPLAIN, SHOW, DESCRIBE)."
            )
        return

    # DA / Business → chỉ SELECT
    if not _is_select_only(sql):
        raise ForbiddenException(
            "Vai trò của bạn chỉ được chạy SELECT (đơn lẻ)."
        )


def inject_auto_limit(sql: str, limit: int) -> tuple[str, bool]:
    """Append `LIMIT <limit>` nếu SQL là SELECT mà không có LIMIT ở ngoài cùng.

    Trả (sql_mới, đã_inject_hay_chưa). Chỉ áp dụng cho SELECT-only.
    """
    cleaned = _strip_comments(sql).strip().rstrip(";").strip()
    if not _SELECT_LEADING_RE.match(cleaned):
        return sql, False
    if _LIMIT_RE.search(cleaned):
        return sql, False
    # Giữ nguyên SQL gốc (có comment, formatting), append LIMIT trước trailing `;`
    base = sql.rstrip().rstrip(";").rstrip()
    return f"{base}\nLIMIT {limit}", True


def enforce_outer_limit(sql: str, hard_cap: int) -> str:
    """[M11 P0-B deep re-audit 2026-05-19] Hard outer-LIMIT enforcement.

    `inject_auto_limit` skips when ANY `LIMIT N` appears in the text — that
    includes subquery LIMITs (`SELECT * FROM (SELECT … LIMIT 10000000) t`).
    The pre-cap `fetchall()` in `query_executor` then loads the inner rowset
    in full, blowing memory. This function wraps the SQL in an outer
    `SELECT * FROM ( … ) _capped LIMIT hard_cap`, which the dialect's planner
    will push down whenever safe and which we can rely on as a defence in
    depth at server side.

    Uses sqlglot when the SQL parses cleanly (gives us a real AST-level
    LIMIT on the outermost SELECT/UNION); falls back to a textual wrap when
    sqlglot can't parse (still safe — outer LIMIT still applies).
    """
    if not sql or not sql.strip():
        return sql
    # [AUDIT 2026-06-10] EXPLAIN/SHOW/DESCRIBE return result-sets but cannot
    # appear as a subquery — `SELECT * FROM (EXPLAIN …) LIMIT N` is invalid SQL.
    # Skip wrap for these — driver-level row caps still apply.
    if _NON_WRAPPABLE_LEADING_RE.match(_strip_comments(sql).lstrip()):
        return sql
    try:
        import sqlglot
        from sqlglot import exp

        parsed = sqlglot.parse_one(sql, read="starrocks")
        if parsed is None:
            raise ValueError("sqlglot returned None")
        # If parsed root already has a LIMIT ≤ hard_cap we leave it alone.
        existing = parsed.args.get("limit")
        if isinstance(existing, exp.Limit):
            try:
                n = int(existing.expression.this)
                if n <= hard_cap:
                    return parsed.sql(dialect="starrocks")
            except (AttributeError, TypeError, ValueError):
                pass
        # Otherwise replace/attach a LIMIT on the outermost node.
        capped = parsed.limit(hard_cap)
        return capped.sql(dialect="starrocks")
    except Exception:  # noqa: BLE001 — parser failure is a known limitation
        base = sql.rstrip().rstrip(";").rstrip()
        return f"SELECT * FROM (\n{base}\n) _dp_outer_cap LIMIT {hard_cap}"
