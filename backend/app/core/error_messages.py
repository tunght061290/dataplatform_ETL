"""Human-friendly translation of low-level infra errors → cause + remediation.

[2026-05-29 error-clarity initiative]

Users must never see a raw psycopg2 / httpx / SQLAlchemy / driver stack trace.
`humanize_infra_error()` maps a raw error blob to a short Vietnamese message
that says WHAT failed, the likely WHY, and HOW to fix it — so an operator can
self-remediate without reading container logs. The raw blob still goes to the
structured logs (caller's responsibility); only the humanized message is shown
to the user.

Usage at an integration/service boundary:

    try:
        ...
    except SomeDriverError as exc:
        logger.error("starrocks_query_failed", error=str(exc))   # raw → ops
        raise QueryError(humanize_infra_error(str(exc), action="Chạy truy vấn"))

[2026-06-19 SQL-clarity initiative]
SQL syntax/parse errors are intentionally NOT masked by humanize_infra_error
anymore — they carry Line/Column info that Monaco editor needs to surface the
exact failing token. Use `parse_sql_error_location()` to extract structured
{message, line, column} and return that to the FE; the editor will then place
a red marker at the precise position. The infrastructure-error humanizer
remains for non-SQL paths (connections, drivers, network).
"""
from __future__ import annotations

import re


def humanize_infra_error(
    raw: str, *, action: str | None = None, include_detail: bool = True,
) -> str:
    """Map a raw infra/driver error → "WHAT — WHY — HOW to fix" (VN).

    `action` is an optional short prefix naming the user operation, e.g.
    "Chạy truy vấn", "Kiểm tra kết nối", "Build model". Always returns a
    non-empty, stack-free string.

    `include_detail=False` suppresses the raw first-line snippet in the
    unknown-error fallback — use it on security-sensitive boundaries (e.g.
    connection test) where even one line of a driver error could leak
    host/port/user. The categorized branches (auth/refused/timeout/…) never
    contain raw text, so they are always safe regardless of this flag.
    """
    low = (raw or "").lower()
    prefix = f"{action}: " if action else ""

    # ── DB / service connection dropped mid-use (stale/idle) ──────────────
    if (
        "server closed the connection" in low
        or "operationalerror" in low
        or "psycopg2" in low
        or "connection was closed" in low
        or "connection reset" in low
        or "broken pipe" in low
    ):
        return prefix + (
            "Mất kết nối tới CSDL/dịch vụ giữa chừng (thường do connection bị "
            "idle quá lâu). Hãy thử lại — phần lớn sẽ thành công ngay. Nếu lặp "
            "lại nhiều lần, khởi động lại dịch vụ liên quan."
        )

    # ── Oracle: the driver text carries the ORA/DPY code but none of the
    # generic phrases below, so a wrong password or service name used to fall
    # through to "lỗi hệ thống". Thick mode (Instant Client) raises ORA-xxxxx,
    # thin mode raises DPY-xxxx with its own wording; match both.
    if "ora-01017" in low or ("invalid username/password" in low and "logon denied" in low):
        return prefix + (
            "Sai tài khoản hoặc mật khẩu Oracle (ORA-01017). Kiểm tra lại tài "
            "khoản/mật khẩu; lưu ý mật khẩu Oracle phân biệt chữ hoa, chữ thường."
        )
    if (
        "ora-12514" in low
        or "listener does not currently know of service" in low
        or ("dpy-6001" in low and "not registered with the listener" in low)
    ):
        return prefix + (
            "Listener Oracle không có service name này (ORA-12514). Kiểm tra ô "
            "Service name — dùng SERVICE_NAME, không phải SID (xem bằng: SELECT "
            "sys_context('USERENV','SERVICE_NAME') FROM dual)."
        )
    if "ora-12505" in low or "listener does not currently know of sid" in low or "dpy-6003" in low:
        return prefix + (
            "Listener Oracle không nhận SID này (ORA-12505). Kết nối dùng "
            "Service name: hỏi DBA service name của database và nhập vào ô Service name."
        )
    if "ora-12541" in low or "tns:no listener" in low:
        return prefix + (
            "Không có listener Oracle ở địa chỉ/cổng này (ORA-12541). Kiểm tra "
            "địa chỉ máy chủ, cổng listener (mặc định 1521) và listener đang chạy."
        )
    if "ora-28000" in low or "the account is locked" in low:
        return prefix + (
            "Tài khoản Oracle đang bị khoá (ORA-28000). Đề nghị DBA mở khoá tài khoản."
        )
    if "ora-28001" in low or "the password has expired" in low:
        return prefix + (
            "Mật khẩu tài khoản Oracle đã hết hạn (ORA-28001). Đề nghị DBA đặt "
            "lại mật khẩu, rồi cập nhật ở kết nối."
        )
    if "ora-01045" in low or "lacks create session privilege" in low:
        return prefix + (
            "Tài khoản Oracle thiếu quyền CREATE SESSION (ORA-01045). Đề nghị DBA cấp quyền."
        )

    # ── Cannot reach the target at all ────────────────────────────────────
    if (
        "connection refused" in low
        or "could not connect" in low
        or "connect call failed" in low
        or "failed to establish a new connection" in low
        or "max retries exceeded" in low
    ):
        return prefix + (
            "Không kết nối được tới dịch vụ đích — có thể service chưa chạy "
            "hoặc sai host/port. Kiểm tra service đang chạy và thông tin "
            "host/port trong cấu hình."
        )

    # ── DNS / hostname ────────────────────────────────────────────────────
    if (
        "getaddrinfo" in low
        or "name or service not known" in low
        or "nodename nor servname" in low
        or "name resolution" in low
        or "temporary failure in name resolution" in low
    ):
        return prefix + (
            "Không phân giải được tên host. Kiểm tra lại hostname/DNS trong "
            "cấu hình kết nối (có thể gõ sai tên host)."
        )

    # ── Timeout / overload ────────────────────────────────────────────────
    if "timeout" in low or "timed out" in low or "read timed out" in low:
        return prefix + (
            "Hết thời gian chờ (timeout) — dịch vụ phản hồi quá chậm hoặc đang "
            "quá tải. Thử lại; nếu lặp lại, kiểm tra tải/log của dịch vụ hoặc "
            "thu hẹp phạm vi thao tác."
        )

    # ── Auth / permission ─────────────────────────────────────────────────
    if (
        "authentication failed" in low
        or "password authentication" in low
        or "access denied" in low
        or "permission denied" in low
        or "unauthorized" in low
        or "forbidden" in low
        or "login failed" in low
    ):
        return prefix + (
            "Xác thực hoặc phân quyền thất bại — sai tài khoản/mật khẩu hoặc "
            "không đủ quyền. Kiểm tra lại thông tin đăng nhập và quyền truy cập."
        )

    # ── SQL syntax errors are intentionally NOT humanized here ────────────
    # The raw error from StarRocks / DuckDB / sqlglot carries Line:Column
    # info that Monaco editor needs. SQL-path callers must use
    # parse_sql_error_location() instead — they extract structured
    # {message, line, column} so the editor can mark the exact failing
    # token. See the module docstring.

    # ── Missing object (table/column/db) ──────────────────────────────────
    if (
        "does not exist" in low
        or "doesn't exist" in low
        or "doesnt exist" in low
        or "unknown table" in low
        or "unknown column" in low
        or "unknown database" in low
        or "no such table" in low
        or "table or view not found" in low
    ):
        return prefix + (
            "Tham chiếu tới đối tượng không tồn tại (bảng/cột/CSDL). Kiểm tra "
            "lại tên bảng/cột và schema — có thể đối tượng đã bị đổi tên/xoá."
        )

    # ── Resource exhaustion ───────────────────────────────────────────────
    if "out of memory" in low or "memory limit" in low or "oom" in low:
        return prefix + (
            "Hết bộ nhớ khi xử lý — dữ liệu quá lớn hoặc tài nguyên thấp. Thu "
            "hẹp phạm vi truy vấn/thao tác, hoặc tăng RAM cho dịch vụ."
        )
    if "no space left" in low or "disk full" in low or "disk quota" in low:
        return prefix + (
            "Hết dung lượng đĩa. Giải phóng dung lượng cho storage/CSDL rồi "
            "thử lại."
        )

    # ── Unknown — clean first line only, NEVER the stack ──────────────────
    snippet = ""
    if include_detail and raw and raw.strip():
        snippet = raw.strip().splitlines()[0][:200]
    base = prefix + (
        "Thao tác thất bại do lỗi hệ thống. Thử lại; nếu lặp lại, xem log dịch "
        "vụ để biết chi tiết."
    )
    return f"{base} (chi tiết: {snippet})" if snippet else base


# ── SQL-error-aware humanizer (Build/run path) ────────────────────────────────
# Signatures that mean "the SQL itself is wrong" (syntax/bind/missing object),
# as opposed to infra (connection/timeout/auth). For these we surface the
# PARSED message + line so the user sees WHAT and WHERE — never the generic
# "lỗi hệ thống" blanket, which was the old behaviour that hid the real cause.
_SQL_ERROR_SIGNATURES = (
    "parser error",
    "syntax error",
    "binder error",
    "catalog error",
    "parse error",
    "sql syntax",
    "near '",
    "analyzing error",
    "unknown column",
    "unknown function",
    "no such column",
    "function with name",
    "does not exist",
    "not found",
    "ambiguous",
    "no viable alternative",
)


def humanize_build_error(raw: str, *, action: str = "Build model") -> str:
    """Build/run-path error → message user sửa được.

    SQL-shaped error (syntax/bind/missing object) → trả message ĐÃ PARSE +
    dòng (vd "Lỗi SQL: ... (dòng 7)") để user biết sửa Ở ĐÂU. Lỗi hạ tầng
    (connection/timeout/auth) → humanize_infra_error như cũ.

    [Mig 094] Render error (Jinja/var/cycle) đã có message tiếng Việt sạch
    từ sql_render — pass-through nguyên văn với prefix action.
    """
    raw_str = (raw or "").strip()
    # SqlRenderError: message luôn bắt đầu bằng "Biến 'X'" / "Cú pháp template"
    # / "Tên biến/hàm" — đặc trưng prefix Việt do code dự án sinh ra. Đừng
    # gói trong humanize_infra fallback.
    if raw_str.startswith(("Biến '", "Cú pháp template", "Tên biến/hàm",
                            "Template chứa", "Lỗi render template",
                            "env(", "Không chuyển được")):
        return f"{action}: {raw_str}"

    low = raw_str.lower()
    if any(sig in low for sig in _SQL_ERROR_SIGNATURES):
        loc = parse_sql_error_location(raw)
        msg = loc["message"] or (raw or "").strip().splitlines()[0][:300]
        where = ""
        if loc["line"] is not None:
            where = f" (dòng {loc['line']}"
            where += f", cột {loc['column']})" if loc["column"] is not None else ")"
        return f"{action}: Lỗi SQL — {msg}{where}"
    return humanize_infra_error(raw, action=action)


# ── SQL error location extractor ──────────────────────────────────────────────
# Different SQL engines and parsers report line/column in different shapes:
#   sqlglot ParseError:  "...\n  Line 3, Col: 12.\n  ..."  (also "at line 3, column 12")
#   StarRocks:           "(1064, \"... near 'foo' at line 5, column 12\")"
#                        also "line 5:7" (Apache Calcite-style)
#   DuckDB:              "Parser Error: syntax error at or near \"foo\"\nLINE 5: ...\n         ^"
#   Postgres:            "syntax error at or near \"foo\"\nLINE 5: ..."
#
# Returning structured {message, line, column} lets the Monaco editor place an
# Error marker at the exact failing token instead of forcing the user to hunt
# for it manually. The `message` is the cleanest one-line summary we can
# extract — never a full stack.
_SQLGLOT_LINE_COL = re.compile(
    r"[Ll]ine[:\s]+(\d+)[,\s]+(?:[Cc]ol(?:umn)?[:\s]+)(\d+)", re.IGNORECASE
)
_SR_LINE_COL_NEAR = re.compile(
    r"at line\s+(\d+)[,\s]+column\s+(\d+)", re.IGNORECASE
)
_CALCITE_LINE_COL = re.compile(r"line\s+(\d+):(\d+)", re.IGNORECASE)
_DUCKDB_LINE_ONLY = re.compile(r"\bLINE\s+(\d+)\s*:", re.IGNORECASE)
_PG_LINE_ONLY = re.compile(r"\bLINE\s+(\d+)\s*:", re.IGNORECASE)


def _first_meaningful_line(raw: str) -> str:
    """Pick the most informative single line from a multi-line error blob.

    Heuristic: prefer the first non-empty line that doesn't start with
    "Traceback", "File ", or whitespace. Falls back to line[0] when nothing
    qualifies.
    """
    lines = [ln.rstrip() for ln in (raw or "").splitlines() if ln.strip()]
    if not lines:
        return ""
    for ln in lines:
        s = ln.strip()
        if s.startswith(("Traceback", "File ", "  at ")):
            continue
        return s
    return lines[0].strip()


def parse_sql_error_location(raw: str) -> dict:
    """Extract `{message, line, column}` from any common SQL error format.

    Always returns a dict; `line`/`column` are int when found, else None.
    `message` is the cleanest single-line summary (never a stack trace).

    Examples
    --------
    >>> parse_sql_error_location("sqlglot.errors.ParseError: Invalid expression / Unexpected token. Line 3, Col: 12.")
    {'message': '...', 'line': 3, 'column': 12}

    >>> parse_sql_error_location("(1064, \\"... near 'foo' at line 5, column 12\\")")
    {'message': "near 'foo' ...", 'line': 5, 'column': 12}

    >>> parse_sql_error_location("Parser Error: syntax error at or near \\"foo\\"\\nLINE 5: SELECT FROM t")
    {'message': '...', 'line': 5, 'column': None}
    """
    if not raw or not str(raw).strip():
        return {"message": "", "line": None, "column": None}

    s = str(raw).strip()
    line: int | None = None
    column: int | None = None

    # 1) sqlglot canonical: "Line 3, Col: 12"
    m = _SQLGLOT_LINE_COL.search(s)
    if m:
        try:
            line = int(m.group(1))
            column = int(m.group(2))
        except ValueError:
            pass

    # 2) StarRocks / MySQL: "at line 5, column 12" (only if not matched yet)
    if line is None:
        m = _SR_LINE_COL_NEAR.search(s)
        if m:
            try:
                line = int(m.group(1))
                column = int(m.group(2))
            except ValueError:
                pass

    # 3) Calcite-style "line 5:7" (StarRocks fallback)
    if line is None:
        m = _CALCITE_LINE_COL.search(s)
        if m:
            try:
                line = int(m.group(1))
                column = int(m.group(2))
            except ValueError:
                pass

    # 4) DuckDB / Postgres: "LINE 5:" — column not provided
    if line is None:
        m = _DUCKDB_LINE_ONLY.search(s)
        if m:
            try:
                line = int(m.group(1))
            except ValueError:
                pass

    # Clean the message — single line, strip the (1064, "...") tuple wrapper
    # that StarRocks/aiomysql emits, and the leading "sqlglot.errors.X:" prefix.
    msg = _first_meaningful_line(s)
    tup = re.match(r'^\(\d+,\s*"(.*)"\)$', msg, re.DOTALL)
    if tup:
        msg = tup.group(1).strip()
    msg = re.sub(r"^Getting analyzing error\.\s*Detail message:\s*", "", msg)
    msg = re.sub(r"^Getting syntax error\s*(?:at\s+line\s+\d+,?\s*column\s+\d+\.?)?\s*Detail message:\s*", "", msg, flags=re.IGNORECASE)
    msg = re.sub(r"^sqlglot\.errors\.\w+:\s*", "", msg)
    # [2026-06-22] Cắt lớp implementation từ sqlglot ('… for <class
    # sqlglot.expressions.Mul>') — user không cần biết tên class internal.
    msg = re.sub(r"\s+for\s+<class\s+'[^']+'>", "", msg)
    # Cap length so a giant inline SQL dump can't blow up the response.
    msg = msg[:300]

    return {"message": msg, "line": line, "column": column}
