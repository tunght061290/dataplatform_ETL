"""The source database's own ceiling on concurrent sessions.

``connections.max_pool_size`` is an operator-entered number, and an operator
cannot see the Oracle profile behind the account.  Raising it past what the
profile allows does not fail at save time — it fails mid-run with
``ORA-02391: exceeded simultaneous SESSIONS_PER_USER limit``, after the target
tables have already been truncated.

Oracle publishes the real limit in ``user_resource_limits``, readable by the
pipeline's own account with no extra privilege.  Read it once, cache it on the
connection, and let the reader-budget guard treat it as the hard ceiling it is.
An unlimited profile, a non-Oracle source, or an unreadable view all resolve to
``None``, which leaves the previous behaviour untouched.
"""
from __future__ import annotations

import asyncio
from typing import Any, Optional

import structlog

logger = structlog.get_logger()

# Key under `connections.extra`. Mirrors the source profile, so it is metadata
# the platform discovers rather than configuration an operator maintains.
EXTRA_KEY = "source_sessions_per_user"
_QUERY_TIMEOUT_SEC = 15


def _parse_limit(raw: Any, *, unlimited: str = "UNLIMITED") -> Optional[int]:
    """Only a dialect's explicit sentinel proves an unlimited account."""
    value = str(raw).strip().upper() if raw is not None else ""
    if value == unlimited:
        return None
    if not value.isdecimal() or int(value) <= 0:
        raise ValueError("Source returned no usable account session limit")
    return int(value)


def _fetch_sync(conn_params: dict[str, Any]) -> Optional[int]:
    """Oracle: SESSIONS_PER_USER from the account's own profile."""
    from app.services.codegen.numeric_profile import _connect_oracle_sync

    db = _connect_oracle_sync(conn_params)
    try:
        db.call_timeout = _QUERY_TIMEOUT_SEC * 1000
        cur = db.cursor()
        try:
            cur.execute(
                "SELECT limit FROM user_resource_limits "
                "WHERE resource_name = 'SESSIONS_PER_USER'"
            )
            row = cur.fetchone()
        finally:
            cur.close()
    finally:
        db.close()
    return _parse_limit(row[0] if row else None)


async def _probe_postgres(params: dict[str, Any]) -> Optional[int]:
    """PostgreSQL: the role's own connection limit. -1 means none."""
    import asyncpg

    conn = await asyncpg.connect(
        host=params["host"], port=params["port"], user=params["user"],
        password=params["password"], database=params.get("database") or "postgres",
        timeout=10,
    )
    try:
        return _parse_limit(await conn.fetchval(
            "SELECT rolconnlimit FROM pg_roles WHERE rolname = current_user"
        ), unlimited="-1")
    finally:
        await conn.close()


async def _probe_mysql(params: dict[str, Any]) -> Optional[int]:
    """MySQL/SingleStore: the account's max_user_connections. 0 means none.

    Deliberately not falling back to the server-wide ``max_connections``: that
    is shared with every other client, so treating it as this pipeline's budget
    would licence a job to consume the whole server.
    """
    import aiomysql

    conn = await aiomysql.connect(
        host=params["host"], port=params["port"], user=params["user"],
        password=params["password"], db=params.get("database") or None,
        connect_timeout=10, autocommit=True,
    )
    try:
        cur = await conn.cursor()
        try:
            await cur.execute("SELECT @@max_user_connections")
            row = await cur.fetchone()
        finally:
            await cur.close()
    finally:
        conn.close()
    return _parse_limit(row[0] if row else None, unlimited="0")


async def probe_session_limit_detailed(
    db_type: str, params: dict[str, Any],
) -> tuple[Optional[int], bool]:
    """Ask the source its per-account session ceiling.

    Returns ``(limit, answered)``. ``answered`` is False when the source was
    never asked (unsupported engine) or could not answer (probe error). Unknown is distinct from an unlimited account. Neither answer alone
    proves capacity for overlapping multi-table runs.
    """
    kind = (db_type or "").casefold()
    try:
        if kind == "oracle":
            return await asyncio.wait_for(
                asyncio.to_thread(_fetch_sync, params),
                timeout=_QUERY_TIMEOUT_SEC,
            ), True
        if kind in ("postgresql", "postgres"):
            return await asyncio.wait_for(
                _probe_postgres(params), timeout=_QUERY_TIMEOUT_SEC
            ), True
        if kind in ("mysql", "singlestore", "starrocks"):
            return await asyncio.wait_for(
                _probe_mysql(params), timeout=_QUERY_TIMEOUT_SEC
            ), True
    except Exception as exc:  # noqa: BLE001 - a probe must never fail a test
        logger.warning(
            "source_session_limit_probe_failed",
            db_type=kind, error=str(exc)[:200],
        )
    return None, False


async def probe_session_limit(
    db_type: str, params: dict[str, Any],
) -> Optional[int]:
    """The ceiling alone, for callers that only narrow ``max_pool_size``.

    ``None`` collapses "no ceiling" and "could not read one" together, which
    is safe when the answer is only ever used to lower a budget.
    """
    limit, _ = await probe_session_limit_detailed(db_type, params)
    return limit


def cached_session_limit(source_conn: Any) -> Optional[int]:
    """Return the limit already discovered for this connection, if any."""
    extra = getattr(source_conn, "extra", None) or {}
    raw = extra.get(EXTRA_KEY)
    if raw in (None, "", "unlimited"):
        return None
    try:
        value = int(raw)
    except (TypeError, ValueError):
        return None
    return value if value > 0 else None


async def ensure_source_session_limit(
    session: Any, source_conn: Any,
) -> Optional[int]:
    """Discover and persist the source's session ceiling; return it.

    Best-effort: a probe failure must not block a run that would otherwise
    succeed, because the codegen guard and ``max_pool_size`` still apply.
    Only the discovered value is authoritative when present.
    """
    extra = dict(getattr(source_conn, "extra", None) or {})
    if EXTRA_KEY in extra:
        return cached_session_limit(source_conn)

    kind = (getattr(source_conn, "db_type", "") or "").casefold()
    if kind not in ("oracle", "postgresql", "postgres", "mysql", "singlestore", "starrocks"):
        return None

    from app.services.codegen.numeric_profile import conn_params_from_connection

    params = conn_params_from_connection(source_conn)
    params["database"] = getattr(source_conn, "database_name", None)
    limit, answered = await probe_session_limit_detailed(kind, params)
    if not answered:
        # Leave the key absent so a later run asks again, and so nothing reads
        # an unanswered probe as proof the account has no ceiling.
        return None

    extra[EXTRA_KEY] = limit if limit is not None else "unlimited"
    source_conn.extra = extra
    try:
        await session.commit()
    except Exception:  # noqa: BLE001 - caching is an optimisation
        await session.rollback()
    logger.info(
        "source_session_limit_discovered",
        connection=str(getattr(source_conn, "name", "")),
        sessions_per_user=limit if limit is not None else "unlimited",
    )
    return limit
