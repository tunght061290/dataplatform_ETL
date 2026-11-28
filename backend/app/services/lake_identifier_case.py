"""Case-insensitive table names for SQL Workspace ad-hoc SQL on StarRocks.

[2026-09-26] StarRocks matches namespace and table names of the external
Iceberg catalog case-SENSITIVELY (columns are case-insensitive). The lake holds
both spellings: tables loaded by the SingleStore-era convention are UPPERCASE
(`raw.CSDH_BOCHISO_...`), newer ones are lowercase
(`raw.bi_ocdm_stage_summary_ioc_data_bh`). A user who types the Oracle name
(`raw.BI_OCDM_...`) got "Unknown table".

`resolve_identifier_case` rewrites each `db.table` / `catalog.db.table`
reference whose spelling is not an exact match to the ONE name that matches
case-insensitively. Exact matches, ambiguous matches (two tables differing
only in case) and unknown names are left alone so StarRocks reports them as
before. Listings are cached per (catalog, namespace) for a short TTL; any
lookup failure returns the SQL unchanged — it must never break a query.

Run it BEFORE `expand_short_iceberg_refs`: it lowers `RAW.x` to `raw.x`, which
the expander then qualifies with the Iceberg catalog.
"""
from __future__ import annotations

import asyncio
import re
import time

import aiomysql
import sqlglot
import structlog
from sqlglot import exp

from app.core.config import settings
from app.core.starrocks_dsn import parse_starrocks_dsn

logger = structlog.get_logger(__name__)

_TTL_SECONDS = 60.0
_DEFAULT_CATALOG = "default_catalog"
_SIMPLE_IDENT = re.compile(r"^[A-Za-z_]\w*$")

# key -> (expires_at, {lower_name: [actual names]})
_cache: dict[tuple[str, str | None], tuple[float, dict[str, list[str]]]] = {}
_lock = asyncio.Lock()


def _iceberg_catalog() -> str:
    return settings.STARROCKS_ICEBERG_CATALOG or "iceberg_catalog"


def _index(names: list[str]) -> dict[str, list[str]]:
    out: dict[str, list[str]] = {}
    for n in names:
        out.setdefault(n.lower(), []).append(n)
    return out


def _pick(written: str, index: dict[str, list[str]]) -> str:
    """The actual name for `written`, or `written` when exact/ambiguous/unknown."""
    candidates = index.get(written.lower()) or []
    if written in candidates or len(candidates) != 1:
        return written
    return candidates[0]


async def _listing(
    conn: aiomysql.Connection, catalog: str, db: str | None,
) -> dict[str, list[str]]:
    key = (catalog, db)
    hit = _cache.get(key)
    if hit and hit[0] > time.monotonic():
        return hit[1]
    sql = (
        f"SHOW TABLES FROM `{catalog}`.`{db}`" if db is not None
        else f"SHOW DATABASES FROM `{catalog}`"
    )
    async with conn.cursor() as cur:
        await cur.execute(sql)
        rows = await cur.fetchall()
    index = _index([str(r[0]) for r in rows])
    _cache[key] = (time.monotonic() + _TTL_SECONDS, index)
    return index


def _refs(sql: str) -> list[tuple[str, str, str]] | None:
    """Distinct (catalog as written, db, table) refs that have a namespace."""
    try:
        tree = sqlglot.parse_one(sql, dialect="starrocks")
    except Exception:  # noqa: BLE001 — unparsable SQL goes through untouched
        return None
    seen: list[tuple[str, str, str]] = []
    for tbl in tree.find_all(exp.Table):
        ref = (tbl.catalog or "", tbl.db or "", tbl.name or "")
        if ref[1] and ref[2] and ref not in seen:
            seen.append(ref)
    return seen


def _target_catalog(written_catalog: str, db: str) -> str:
    if written_catalog:
        return written_catalog
    # A bare ingest-namespace ref (`raw.x`, `raw_daily.x`) is Iceberg and
    # is expanded later; any other bare `db.x` resolves in the default catalog.
    from app.core.lake_namespaces import is_iceberg_namespace

    return _iceberg_catalog() if is_iceberg_namespace(db) else _DEFAULT_CATALOG


def _ident(name: str) -> str:
    return name if _SIMPLE_IDENT.match(name) else f"`{name}`"


def _q(part: str) -> str:
    return "`?" + re.escape(part) + "`?"


def _replace(sql: str, ref: tuple[str, str, str], db: str, table: str) -> str:
    catalog, w_db, w_table = ref
    prefix = (_q(catalog) + r"\s*\.\s*") if catalog else ""
    pattern = re.compile(
        r"(?<![\w.`])" + prefix + _q(w_db) + r"\s*\.\s*" + _q(w_table) + r"(?![\w`])"
    )
    head = f"{_ident(catalog)}." if catalog else ""
    return pattern.sub(lambda _m: f"{head}{_ident(db)}.{_ident(table)}", sql)


async def resolve_identifier_case(sql: str) -> str:
    """Return `sql` with mis-cased lake table references corrected."""
    if settings.DATALAKE_DIALECT != "starrocks" or not sql or "." not in sql:
        return sql
    refs = _refs(sql)
    if not refs:
        return sql
    try:
        cfg = parse_starrocks_dsn(settings.STARROCKS_URL or "")
        async with _lock:
            conn = await aiomysql.connect(
                **cfg.aiomysql_kwargs(include_db=False, connect_timeout=5),
            )
            try:
                fixes = await _fixes(conn, refs)
            finally:
                conn.close()
    except Exception as exc:  # noqa: BLE001 — never break the user's query
        logger.warning("lake_identifier_case_lookup_failed", error=str(exc)[:200])
        return sql
    out = sql
    for ref, (db, table) in fixes.items():
        out = _replace(out, ref, db, table)
    if fixes:
        logger.info(
            "lake_identifier_case_rewritten",
            refs=[f"{r[1]}.{r[2]}->{d}.{t}" for r, (d, t) in fixes.items()],
        )
    return out


async def _fixes(
    conn: aiomysql.Connection, refs: list[tuple[str, str, str]],
) -> dict[tuple[str, str, str], tuple[str, str]]:
    fixes: dict[tuple[str, str, str], tuple[str, str]] = {}
    for ref in refs:
        catalog = _target_catalog(ref[0], ref[1])
        try:
            db = _pick(ref[1], await _listing(conn, catalog, None))
            table = _pick(ref[2], await _listing(conn, catalog, db))
        except Exception as exc:  # noqa: BLE001 — unknown catalog/db: leave as written
            logger.debug("lake_identifier_case_ref_skipped", ref=ref, error=str(exc)[:120])
            continue
        if (db, table) != (ref[1], ref[2]):
            fixes[ref] = (db, table)
    return fixes
