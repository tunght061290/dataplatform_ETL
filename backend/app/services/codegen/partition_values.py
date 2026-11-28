"""Discrete partition-key domains for JDBC batch reads.

Why this exists
---------------
SeaTunnel's JDBC splitter only knows arithmetic ranges.  When
``partition_column`` is set it rewrites the operator query as::

    SELECT * FROM (<operator query>) st_jdbc_splitter WHERE col BETWEEN ? AND ?

For a physical table that is fine.  For a heavy view (UNION of several
branches, JOINs, LISTAGG, GROUP BY subqueries) the wrapper predicate cannot be
pushed into the view body, so every slice materializes the *entire* view before
filtering.  Each reader then does the full amount of work N times and the run
dies on a socket read timeout.

The fix is to stop splitting and instead emit N separate reader queries whose
predicate lives inside the query itself::

    SELECT ... FROM QLSC.V_CEM_BRCD_NET src WHERE PHANVUNG_ID IN (1, 9, 17)

That is an ordinary predicate on the view, so the optimizer pushes it into each
UNION branch exactly as it does for a hand-written query.

Declaring the domain
--------------------
``pipeline_tables.partition_values`` accepts either form:

* a literal list, with ``a-b`` range shorthand — ``1-67`` or ``1,2,5,10-20``;
* a discovery query — ``SELECT ma_tinh FROM css.tinh``, executed against the
  source once per trigger (a catalog read, milliseconds) so a new province
  appears without editing the pipeline.
* ``oracle:list`` — read the actual numeric LIST partition domain from Oracle
  dictionaries, including newly added partitions. No business-table scan.

Only the first column of the discovery result is used.  Values are validated
against a deliberately narrow grammar before reaching SQL text: this string is
operator-supplied and is interpolated, not bound.
"""
from __future__ import annotations

import asyncio
import re
from collections.abc import Iterable
from decimal import Decimal, InvalidOperation
from typing import Any, Optional

import structlog

from app.core.exceptions import ValidationException

logger = structlog.get_logger()

# A domain is a partition key (province, region, billing cycle), never a
# high-cardinality id. Above this the operator wants a range split or a
# coarser key, and the generated HOCON would be unreadable anyway.
MAX_PARTITION_VALUES = 512
_DISCOVERY_TIMEOUT_SEC = 30
_COST_TIMEOUT_SEC = 30
ORACLE_LIST_DOMAIN = "oracle:list"

# Read the table's declared physical layout — partitions, and subpartitions
# where one partition would otherwise hold up the whole run. Unlike a literal
# domain this re-reads on every trigger, so a province or a billing period
# added since the pipeline was configured is picked up on its own.
AUTO_SEGMENTS_DOMAIN = "auto:segments"

# Literal values reach SQL as text, so keep the accepted alphabet to what a
# partition key plausibly is. Quotes, parens, semicolons and comment markers
# are all outside it.
_VALUE_RE = re.compile(r"^[A-Za-z0-9_.\-]{1,64}$")
_RANGE_RE = re.compile(r"^(\d{1,9})\s*-\s*(\d{1,9})$")
# Oracle allows `$` and `#` in identifiers; the column name is interpolated
# into the predicate so it gets the same treatment as a value.
_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_$#]{0,127}$")
# A range shorthand may not expand into an unbounded IN-list.
_MAX_RANGE_SPAN = MAX_PARTITION_VALUES


def looks_like_discovery_query(raw: str | None) -> bool:
    """True when the declaration is SQL to run rather than a literal list."""
    head = (raw or "").strip().casefold()
    return head.startswith("select") or head.startswith("with")


def validate_partition_column(column: str | None) -> str:
    """Return a column name safe to interpolate into the reader predicate."""
    name = (column or "").strip().strip('"')
    if not _IDENT_RE.match(name):
        raise ValidationException(
            f"Cột phân vùng không hợp lệ: {column!r}. Chỉ dùng chữ, số và '_'."
        )
    return name


def parse_literal_values(raw: str) -> list[str]:
    """Expand a comma list with ``a-b`` shorthand into distinct values.

    Order is preserved as declared so an operator can front-load the heaviest
    partitions; duplicates collapse to their first occurrence.
    """
    out: list[str] = []
    seen: set[str] = set()
    for token in raw.split(","):
        item = token.strip()
        if not item:
            continue
        span = _RANGE_RE.match(item)
        if span:
            low, high = int(span.group(1)), int(span.group(2))
            if low > high:
                raise ValidationException(
                    f"Khoảng giá trị phân vùng không hợp lệ: {item!r} "
                    "(biên dưới lớn hơn biên trên)."
                )
            if high - low + 1 > _MAX_RANGE_SPAN:
                raise ValidationException(
                    f"Khoảng {item!r} sinh ra hơn {_MAX_RANGE_SPAN} giá trị."
                )
            candidates = [str(v) for v in range(low, high + 1)]
        else:
            if not _VALUE_RE.match(item):
                raise ValidationException(
                    f"Giá trị phân vùng không hợp lệ: {item!r}. Chỉ dùng chữ, "
                    "số, '_', '.', '-' (tối đa 64 ký tự)."
                )
            candidates = [item]
        for value in candidates:
            if value not in seen:
                seen.add(value)
                out.append(value)
    if not out:
        raise ValidationException("Danh sách giá trị phân vùng rỗng.")
    if len(out) > MAX_PARTITION_VALUES:
        raise ValidationException(
            f"Tối đa {MAX_PARTITION_VALUES} giá trị phân vùng, đang có {len(out)}."
        )
    return out


def validate_discovery_query(raw: str) -> str:
    """Accept a single read-only ``SELECT`` and reject everything else.

    Same posture as ``source_filter.validate_source_filter``: the statement is
    operator-supplied but runs with pipeline credentials against a production
    source, so stacked statements, comments and DML never get there.
    """
    sql = (raw or "").strip().rstrip(";").strip()
    if not sql:
        raise ValidationException("Câu truy vấn danh mục phân vùng rỗng.")
    if ";" in sql or "--" in sql or "/*" in sql or "*/" in sql:
        raise ValidationException(
            "Câu truy vấn danh mục phân vùng không được chứa ';' hoặc comment SQL."
        )
    try:
        import sqlglot
        from sqlglot import exp
    except ImportError as exc:  # pragma: no cover - stack dependency
        raise ValidationException(f"sqlglot không khả dụng: {exc}")
    try:
        statements = sqlglot.parse(sql)
    except Exception as exc:  # noqa: BLE001 - sqlglot exception tree varies
        raise ValidationException(
            f"Câu truy vấn danh mục phân vùng không hợp lệ: {exc}"
        )
    if len(statements) != 1 or statements[0] is None:
        raise ValidationException(
            "Câu truy vấn danh mục phân vùng phải là đúng một câu SELECT."
        )
    root = statements[0]
    if not isinstance(root, (exp.Select, exp.Subquery, exp.Union)) and not (
        isinstance(root, exp.Expression) and root.find(exp.Select) is not None
    ):
        raise ValidationException(
            "Câu truy vấn danh mục phân vùng phải bắt đầu bằng SELECT/WITH."
        )
    for node_type in (
        exp.Insert, exp.Update, exp.Delete, exp.Drop, exp.Create,
        exp.Alter, exp.TruncateTable, exp.Merge, exp.Command,
    ):
        if root.find(node_type) is not None:
            raise ValidationException(
                "Câu truy vấn danh mục phân vùng chỉ được đọc dữ liệu (SELECT)."
            )
    return sql


def normalize_declaration(raw: str | None) -> str | None:
    """Validate a stored declaration without contacting the source.

    Used by the API schema so a bad list or a non-SELECT query is rejected at
    save time rather than at 2am on the scheduled run.
    """
    text = (raw or "").strip()
    if not text:
        return None
    if text.casefold() == ORACLE_LIST_DOMAIN:
        return ORACLE_LIST_DOMAIN
    if text.casefold() == AUTO_SEGMENTS_DOMAIN:
        return AUTO_SEGMENTS_DOMAIN
    if looks_like_discovery_query(text):
        return validate_discovery_query(text)
    parse_literal_values(text)
    return text


def _normalize(values: Iterable[str]) -> list[str]:
    """Dedupe and order.

    Deduping here rather than at each producer keeps the invariant that no
    value is read twice, whichever way the domain was declared.  The order is
    deterministic so an unchanged config renders byte-identical HOCON.
    """
    unique = list(dict.fromkeys(values))
    try:
        return sorted(unique, key=lambda v: (Decimal(v), v))
    except (InvalidOperation, ValueError):
        return sorted(unique)


def format_sql_literals(values: Iterable[str]) -> str:
    """Render an ``IN`` list. All-numeric domains stay unquoted.

    A mixed domain is quoted as text, which is also how the source compares it
    against a VARCHAR2 partition key.
    """
    items = list(values)
    if not items:
        raise ValidationException("Bucket phân vùng rỗng.")
    for value in items:
        if not _VALUE_RE.match(value):
            raise ValidationException(f"Giá trị phân vùng không hợp lệ: {value!r}")
    numeric = True
    for value in items:
        try:
            Decimal(value)
        except (InvalidOperation, ValueError):
            numeric = False
            break
    if numeric:
        return ", ".join(items)
    return ", ".join(f"'{value}'" for value in items)


def build_null_predicate(column: str) -> str:
    """Predicate for the reader that collects rows the domain cannot match.

    ``IN`` and ``=`` are both false for NULL, so a nullable partition key would
    silently drop those rows from a full load.  They get their own reader
    instead.
    """
    return f"{validate_partition_column(column)} IS NULL"


def build_outside_range_predicate(
    column: str, lower: str, upper: str,
) -> str:
    """Predicate for the reader that collects everything the bounds exclude.

    [2026-09-08] SeaTunnel's FixedChunkSplitter reads each chunk with
    ``WHERE k >= ? AND k <= ?`` — closed at BOTH ends (verified against
    ``FixedChunkSplitter`` in connector-jdbc-2.3.13). Spark leaves the first
    and last chunk unbounded, so a wrong bound there only skews the load; here
    it drops every row outside the declared range, with no error anywhere.

    Explicit bounds are what let the planner skip ``SELECT MIN/MAX FROM
    (query)`` entirely, so they are worth having — but only paired with this
    reader, which turns a stale bound back into a load-balance problem instead
    of a silent data-loss one. It normally reads ~0 rows and costs one session
    out of the same budget.

    NULL is folded in here as well: every comparison against NULL is false, so
    those rows sit outside the range by the same mechanism. A caller emitting
    this predicate must therefore NOT also emit ``build_null_predicate`` for
    the same table, or NULL rows would be loaded twice.
    """
    name = validate_partition_column(column)
    lo = _validate_numeric_bound(lower, "partition_lower_bound")
    hi = _validate_numeric_bound(upper, "partition_upper_bound")
    return f"({name} < {lo} OR {name} > {hi} OR {name} IS NULL)"


def _validate_numeric_bound(value: str, field: str) -> str:
    """Bounds reach SQL as literals, so re-check them at the point of use.

    `PipelineTableIn` already parses these as Decimal, but codegen also runs
    against rows written before that validator existed and against values the
    suggester derives from source statistics.
    """
    raw = str(value).strip()
    try:
        Decimal(raw)
    except (InvalidOperation, ValueError) as exc:
        raise ValidationException(
            f"{field} phải là một số hợp lệ, đang là {value!r}."
        ) from exc
    return raw


def build_predicate(column: str, values: list[str]) -> str:
    """Predicate for one reader — ``=`` for a single value, ``IN`` otherwise.

    Prefer ``=`` when a bucket holds one value: it is the shape the source
    optimizer handles best (unique/partition access instead of an INLIST
    iterator), and it is exactly the query an operator would write by hand.
    """
    name = validate_partition_column(column)
    if len(values) == 1:
        return f"{name} = {format_sql_literals(values)}"
    return f"{name} IN ({format_sql_literals(values)})"


def distinct_sql_values(values: list[str]) -> list[str]:
    """Dedupe by SQL literal identity before splitting equality UNION branches.

    IN (1, 01, 1.0) selects a row once. UNION ALL must do the same, including
    when equivalent literals would otherwise land in different readers.
    Mixed/text domains retain their string identities, as format_sql_literals
    quotes the entire domain in that case.
    """
    format_sql_literals(values)  # Validate before rendering source SQL.
    try:
        keys = [Decimal(value) for value in values]
    except InvalidOperation:
        keys = values
    seen = set()
    result = []
    for key, value in zip(keys, values):
        if key not in seen:
            seen.add(key)
            result.append(value)
    return result


def bucket_values(
    values: list[str],
    buckets: int,
    costs: Optional[dict[str, Any]] = None,
) -> list[list[str]]:
    """Pack values into ``buckets`` non-empty groups, cheapest makespan first.

    A reader is stuck with the bucket it is given — SeaTunnel has no
    work-stealing for arbitrary predicates — so the job ends when the heaviest
    bucket ends.  Packing is therefore the whole game.

    With costs, this is longest-processing-time-first: hand out the most
    expensive value next, always to the bucket that is currently lightest. LPT
    is within 4/3 of optimal and, on the measured province costs, reaches the
    floor (the single slowest value) with seven readers where round-robin needs
    twenty-four.

    Without costs, fall back to dealing round-robin. Neighbouring partition ids
    tend to belong to the same region and therefore to have similar sizes, so
    dealing spreads a heavy neighbourhood instead of piling it onto one reader.
    """
    count = max(1, min(int(buckets or 1), len(values)))
    known = _cost_lookup(costs)
    if not known:
        groups: list[list[str]] = [[] for _ in range(count)]
        for index, value in enumerate(values):
            groups[index % count].append(value)
        return [group for group in groups if group]

    # A value we have never measured must not look free, or it would all pile
    # onto one reader. The median of what we do know is the neutral guess.
    measured = sorted(known.values())
    default = measured[len(measured) // 2]
    weighted = sorted(
        ((known.get(value, default), value) for value in values),
        key=lambda item: (-item[0], item[1]),
    )
    count = _useful_bucket_count(weighted, count, len(values))
    packed: list[list[str]] = [[] for _ in range(count)]
    loads = [0.0] * count
    for cost, value in weighted:
        lightest = min(range(count), key=lambda i: (loads[i], i))
        packed[lightest].append(value)
        loads[lightest] += cost
    return [group for group in packed if group]


def _useful_bucket_count(
    weighted: list[tuple[float, str]], requested: int, value_count: int,
) -> int:
    """Drop readers that cannot shorten the run.

    A value is indivisible here, so the job can never finish sooner than its
    single heaviest value takes. On TINHCUOC.TUYENTHU one province holds 61%
    of the table: eight readers finish no earlier than two, and the six extra
    ones spend real Oracle sessions to do it. Source session limits are a hard
    ceiling (ORA-02391 mid-run), so an idle reader is not free.

    Only narrows a budget that is actually having to group values together.
    When there are already enough readers for one value each, the caller has
    asked for the finest split available and that is left alone.

    Returns at least two whenever splitting helps at all, so this trims waste
    without quietly collapsing a fan-out back to a single reader.
    """
    if requested >= value_count:
        return requested
    total = sum(cost for cost, _ in weighted)
    heaviest = max((cost for cost, _ in weighted), default=0.0)
    if total <= 0 or heaviest <= 0:
        return requested
    import math

    useful = max(2, math.ceil(total / heaviest))
    return max(1, min(requested, useful))


def _cost_lookup(costs: Optional[dict[str, Any]]) -> dict[str, float]:
    """Normalize stored costs to ``{value: positive seconds}``."""
    if not isinstance(costs, dict):
        return {}
    out: dict[str, float] = {}
    for key, raw in costs.items():
        try:
            seconds = float(raw)
        except (TypeError, ValueError):
            continue
        if seconds > 0:
            out[str(key).strip()] = seconds
    return out


def _fetch_discovery_sync(conn_params: dict[str, Any], sql: str) -> list[str]:
    """Run the discovery query on Oracle. Called through ``to_thread``."""
    from app.services.codegen.numeric_profile import _connect_oracle_sync

    db = _connect_oracle_sync(conn_params)
    try:
        # wait_for alone does not stop a blocking JDBC/Oracle call in a thread.
        db.call_timeout = _DISCOVERY_TIMEOUT_SEC * 1000
        with db.cursor() as cur:
            cur.execute(sql)
            rows = cur.fetchmany(MAX_PARTITION_VALUES + 1)
        # Check before deduplication/NULL removal: otherwise a truncated result
        # can look like a complete domain and silently omit later values.
        if len(rows) > MAX_PARTITION_VALUES:
            raise ValidationException(
                f"Danh mục phân vùng vượt {MAX_PARTITION_VALUES} dòng."
            )
    finally:
        db.close()
    out: list[str] = []
    seen: set[str] = set()
    for row in rows:
        if not row or row[0] is None:
            continue
        value = str(row[0]).strip()
        if not value or value in seen:
            continue
        seen.add(value)
        out.append(value)
    return out


def _parse_oracle_list_domain(rows: list[tuple]) -> list[str]:
    """Parse NUMBER LIST HIGH_VALUE text; reject open/incomplete domains.

    DEFAULT cannot be represented by a finite IN list. Never guess its range
    from statistics (LOW_VALUE/HIGH_VALUE may be stale). NULL is handled by
    the code generator's separate nullable-key reader.
    """
    values: list[str] = []
    for row in rows:
        for token in str(row[0]).split(","):
            value = token.strip()
            if value.upper() == "NULL":
                continue
            if not re.fullmatch(r"-?\d+(?:\.\d+)?", value):
                raise ValidationException(
                    "oracle:list chỉ hỗ trợ miền LIST NUMBER hữu hạn; "
                    "DEFAULT/biểu thức/kiểu khác cần chiến lược đọc riêng."
                )
            # Canonical numeric identity: no duplicates between reader buckets.
            values.append(format(Decimal(value), "f"))
    result = _normalize(distinct_sql_values(values)) if values else []
    if not result or len(result) > MAX_PARTITION_VALUES:
        raise ValidationException(
            f"oracle:list cần 1–{MAX_PARTITION_VALUES} giá trị NUMBER."
        )
    for value in result:
        if not _VALUE_RE.fullmatch(value):
            raise ValidationException("Giá trị LIST NUMBER vượt giới hạn hỗ trợ.")
    return result


def _fetch_oracle_list_sync(
    conn_params: dict[str, Any], schema: str, table: str, column: str,
) -> list[str]:
    from app.services.codegen.numeric_profile import _connect_oracle_sync

    db = _connect_oracle_sync(conn_params)
    try:
        # [2026-09-29] 5 s failed BSS at 01:30, when the legacy ETL keeps
        # the dictionary busy (DPY-4024 on CSS.DIACHI_HDTB). Stay under the
        # caller's _DISCOVERY_TIMEOUT_SEC so the DB error surfaces first.
        db.call_timeout = (_DISCOVERY_TIMEOUT_SEC - 5) * 1000
        with db.cursor() as cur:
            # Bind names as dictionary values, not SQL identifiers. Require the
            # real single-column partition key; subpartition/composite domains
            # must not accidentally be interpreted as a complete table domain.
            args = {"owner": schema, "table_name": table}
            cur.execute(
                "SELECT partitioning_type, partition_count FROM all_part_tables "
                "WHERE owner=:owner AND table_name=:table_name", args,
            )
            meta = cur.fetchone()
            if not meta or meta[0] != "LIST" or not 0 < meta[1] <= MAX_PARTITION_VALUES:
                raise ValidationException(
                    "oracle:list yêu cầu bảng LIST partition có tối đa "
                    f"{MAX_PARTITION_VALUES} partition."
                )
            cur.execute(
                "SELECT k.column_name, c.data_type FROM all_part_key_columns k "
                "JOIN all_tab_columns c ON c.owner=k.owner AND c.table_name=k.name "
                "AND c.column_name=k.column_name WHERE k.owner=:owner "
                "AND k.name=:table_name AND k.object_type='TABLE' "
                "ORDER BY k.column_position", args,
            )
            if cur.fetchmany(2) != [(column, "NUMBER")]:
                raise ValidationException(
                    "oracle:list yêu cầu đúng một khóa partition NUMBER, "
                    "trùng cột phân vùng đã cấu hình."
                )
            cur.execute(
                "SELECT high_value FROM all_tab_partitions "
                "WHERE table_owner=:owner AND table_name=:table_name "
                "ORDER BY partition_position", args,
            )
            rows = cur.fetchmany(MAX_PARTITION_VALUES + 1)
            if len(rows) != meta[1]:
                raise ValidationException(
                    "Metadata partition thay đổi hoặc không đầy đủ; hãy chuẩn bị lại run."
                )
            return _parse_oracle_list_domain(rows)
    finally:
        db.close()


def _fetch_oracle_partition_costs_sync(
    conn_params: dict[str, Any], schema: str, table: str,
) -> dict[str, float]:
    """Rows per LIST partition, as a stand-in for how long each value takes.

    Bucket packing is only as good as its cost estimates, and until now there
    were none: `partition_value_costs` was read by the packer and written by
    nobody, so every fan-out fell back to dealing values round-robin. On the
    measured province spread — where the heaviest costs fifty times the
    lightest — that is the difference between seven readers and twenty-four.

    Oracle already counts rows per partition during its own statistics
    gathering, so this is a dictionary read, not a scan. Stale counts still
    rank the provinces correctly, which is all the packer needs.
    """
    from app.services.codegen.numeric_profile import _connect_oracle_sync

    db = _connect_oracle_sync(conn_params)
    try:
        # HIGH_VALUE is a LONG, which ODPI fetches a partition at a time, so
        # this runs slower than its row count suggests. It happens once when a
        # pipeline is saved rather than on every run, so it can afford to wait
        # longer than the domain lookup on the trigger path.
        db.call_timeout = _COST_TIMEOUT_SEC * 1000
        with db.cursor() as cur:
            cur.execute(
                "SELECT high_value, num_rows FROM all_tab_partitions "
                "WHERE table_owner=:owner AND table_name=:table_name",
                {"owner": schema, "table_name": table},
            )
            rows = cur.fetchmany(MAX_PARTITION_VALUES + 1)
    finally:
        db.close()

    costs: dict[str, float] = {}
    for high_value, num_rows in rows:
        if num_rows is None:
            continue
        for token in str(high_value).split(","):
            value = token.strip()
            if value.upper() == "NULL" or not re.fullmatch(r"-?\d+(?:\.\d+)?", value):
                continue
            # A partition holding several values shares its total across them;
            # an exact split is unknowable and an even one keeps the ranking.
            costs[format(Decimal(value), "f")] = max(1.0, float(num_rows))
    return costs


async def fetch_partition_costs(
    source_conn: Any, tables: Iterable[Any],
) -> dict[tuple[str, str], dict[str, float]]:
    """Per-value costs for every table declaring a native LIST domain.

    Fail-soft by design: missing costs cost throughput, never correctness, so
    a permissions gap or a timeout must not block saving a pipeline.
    """
    if (getattr(source_conn, "db_type", "") or "").casefold() != "oracle":
        return {}
    wanted = [
        t for t in tables
        if (getattr(t, "partition_values", None) or "").strip().casefold()
        == ORACLE_LIST_DOMAIN
    ]
    if not wanted:
        return {}

    from app.services.codegen.numeric_profile import conn_params_from_connection

    params = conn_params_from_connection(source_conn)
    out: dict[tuple[str, str], dict[str, float]] = {}
    for table in wanted:
        key = (table.source_schema or "", table.source_table)
        try:
            costs = await asyncio.to_thread(
                _fetch_oracle_partition_costs_sync, params, key[0], key[1],
            )
        except Exception as exc:  # noqa: BLE001 — throughput hint, not a gate
            logger.warning(
                "partition_costs_unavailable", table=key[1], error=str(exc),
            )
            continue
        if costs:
            out[key] = costs
    return out


async def resolve_partition_values(
    source_conn: Any,
    tables: Iterable[Any],
    *,
    probe_segments: bool = True,
) -> dict[tuple[str, str], list[str]]:
    """Resolve every table's declared domain into concrete values.

    Returns ``{(source_schema, source_table): [values]}``; tables without a
    declaration are absent, so codegen falls back to its normal split rules.

    Failures raise: a discovery query that returns nothing (or errors) would
    otherwise silently degrade the run back to the single serialized reader
    this feature exists to avoid, and the operator would only see a timeout.

    ``probe_segments=False`` leaves ``auto:segments`` tables out. Segments are
    a speed hint each run reads afresh, and asking the source for them one
    table at a time is what made saving BSS_MONTHLY_INCREMENTAL take 171 s
    on 02/11/2026 while the browser gave up at 30 s.
    """
    out: dict[tuple[str, str], Any] = {}
    literal_tables: list[tuple[tuple[str, str], str]] = []
    query_tables: list[tuple[tuple[str, str], str]] = []
    native_tables: list[tuple[tuple[str, str], str]] = []
    segment_tables: list[tuple[tuple[str, str], Any]] = []

    for table in tables:
        raw = (getattr(table, "partition_values", None) or "").strip()
        if not raw:
            continue
        key = (table.source_schema or "", table.source_table)
        if raw.casefold() == AUTO_SEGMENTS_DOMAIN:
            # Segments carry their own key columns, so this is the one
            # declaration that does not need `partition_column` set.
            if probe_segments:
                segment_tables.append((key, table))
            continue
        if not (getattr(table, "partition_column", None) or "").strip():
            raise ValidationException(
                f"Bảng {key[1]} khai báo giá trị phân vùng nhưng thiếu cột phân vùng."
            )
        if raw.casefold() == ORACLE_LIST_DOMAIN:
            native_tables.append((key, validate_partition_column(table.partition_column)))
        elif looks_like_discovery_query(raw):
            query_tables.append((key, validate_discovery_query(raw)))
        else:
            literal_tables.append((key, raw))

    for key, raw in literal_tables:
        out[key] = _normalize(parse_literal_values(raw))

    for key, table in segment_tables:
        from app.services.codegen import source_segments as seg

        budget = int(getattr(table, "reader_parallelism", None) or 8)
        plan = await seg.fetch_segments(source_conn, key[0], key[1], readers=budget)
        # An empty plan is not an error: the source may have been repartitioned
        # or the grant withdrawn. The generator then falls back to its
        # column-based split, which is slower but still correct.
        if plan.segments:
            out[key] = plan

    if not query_tables and not native_tables:
        return out

    db_type = (getattr(source_conn, "db_type", "") or "").casefold()
    if db_type != "oracle":
        raise ValidationException(
            "Truy vấn danh mục phân vùng hiện chỉ hỗ trợ nguồn Oracle. "
            "Với nguồn khác, hãy nhập danh sách giá trị trực tiếp (ví dụ '1-67')."
        )

    from app.services.codegen.numeric_profile import conn_params_from_connection

    conn_params = conn_params_from_connection(source_conn)
    for key, column in native_tables:
        try:
            out[key] = await asyncio.wait_for(
                asyncio.to_thread(_fetch_oracle_list_sync, conn_params, *key, column),
                timeout=_DISCOVERY_TIMEOUT_SEC,
            )
        except ValidationException:
            raise
        except Exception as exc:
            # [2026-10-19] BSS's dictionary stalls past the call timeout
            # around 01:30 on some nights (DPY-4024 on BCSS.VIEW_DOANHTHU,
            # 12-18/10); the same lookup answers minutes later. A timeout is
            # raised as SourceDictionarySlow so the queued run waits and asks
            # again, like the schema guard, instead of losing the day.
            from app.services.batch_drift_service import (
                SourceDictionarySlow,
                _is_oracle_timeout,
            )

            error_cls = SourceDictionarySlow if _is_oracle_timeout(exc) else ValidationException
            raise error_cls(
                f"Không đọc được metadata LIST partition của {key[0]}.{key[1]} "
                f"({type(exc).__name__}); không chuyển sang quét MIN/MAX.",
                detail={"source": "oracle", "cause": str(exc)[:300]},
            ) from exc
    # Identical declarations across tables (the common case: every view keyed
    # by the same province catalog) hit the source once.
    by_sql: dict[str, list[tuple[str, str]]] = {}
    for key, sql in query_tables:
        by_sql.setdefault(sql, []).append(key)

    for sql, keys in by_sql.items():
        try:
            values = await asyncio.wait_for(
                asyncio.to_thread(_fetch_discovery_sync, conn_params, sql),
                timeout=_DISCOVERY_TIMEOUT_SEC,
            )
        except asyncio.TimeoutError as exc:
            raise ValidationException(
                f"Truy vấn danh mục phân vùng quá {_DISCOVERY_TIMEOUT_SEC}s: {sql}. "
                "Danh mục phải là bảng nhỏ, không phải bảng nghiệp vụ."
            ) from exc
        except Exception as exc:  # noqa: BLE001 - driver exception tree varies
            raise ValidationException(
                f"Không chạy được truy vấn danh mục phân vùng: {exc}"
            ) from exc
        if not values:
            raise ValidationException(
                f"Truy vấn danh mục phân vùng không trả về giá trị nào: {sql}"
            )
        if len(values) > MAX_PARTITION_VALUES:
            raise ValidationException(
                f"Truy vấn danh mục phân vùng trả về hơn {MAX_PARTITION_VALUES} "
                "giá trị — hãy chọn cột phân vùng có ít giá trị hơn."
            )
        for value in values:
            if not _VALUE_RE.match(value):
                raise ValidationException(
                    f"Danh mục phân vùng chứa giá trị không hợp lệ: {value!r}"
                )
        ordered = _normalize(values)
        logger.info(
            "partition_values_resolved",
            tables=[f"{schema}.{table}" for schema, table in keys],
            count=len(ordered),
        )
        for key in keys:
            out[key] = ordered
    return out
