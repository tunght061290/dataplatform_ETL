"""Single source of truth for parsing STARROCKS_URL into aiomysql.connect() args.

Why this module exists
----------------------
`STARROCKS_URL` follows SQLAlchemy DSN convention: any reserved char in the
password (notably `@`) is percent-encoded — `Admin@123456` → `Admin%40123456`.

SQLAlchemy's `create_async_engine(url)` decodes automatically before handing
the bytes to the driver. Raw `aiomysql.connect()` does NOT — it passes the
literal `%40` to MySQL auth and gets back `1045 Access denied for user 'root'
(using password: YES)`.

Every place that uses aiomysql directly (column profiler, SQL Workspace
executor, source picker, transform executors, health collector, OM column
sync, lineage schema fetch) USED to have its own ad-hoc parse + unquote and
several forgot. Each forgotten copy is a 1045 incident the next time someone
rotates the lake root password. Route all of them through here.

Usage
-----
    from app.core.starrocks_dsn import parse_starrocks_dsn
    cfg = parse_starrocks_dsn(settings.STARROCKS_URL)
    conn = await aiomysql.connect(**cfg.aiomysql_kwargs())
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any
from urllib.parse import unquote, urlparse


class InvalidStarRocksDSN(ValueError):
    """Raised when STARROCKS_URL is missing or unparseable."""


@dataclass(frozen=True)
class StarRocksDSN:
    host: str
    port: int
    user: str
    password: str
    database: str | None

    def aiomysql_kwargs(
        self, *, include_db: bool = False, connect_timeout: int = 10,
    ) -> dict[str, Any]:
        """Return kwargs ready to splat into `aiomysql.connect(**...)`.

        `include_db=False` (default) omits `db=` — most callers want to
        SET CATALOG / use cross-catalog refs and don't pin a DB at connect.
        Set True for callers that need a default DB (e.g. health probe
        falling back to information_schema).
        """
        kwargs: dict[str, Any] = {
            "host": self.host,
            "port": self.port,
            "user": self.user,
            "password": self.password,
            "connect_timeout": connect_timeout,
        }
        if include_db and self.database:
            kwargs["db"] = self.database
        return kwargs


def parse_starrocks_dsn(dsn: str | None) -> StarRocksDSN:
    """Parse `mysql+aiomysql://user:pass@host:port/db` into decoded fields.

    Raises `InvalidStarRocksDSN` if dsn is None/empty or missing host. Caller
    decides whether to swallow into a 503 / RuntimeError / log+skip.
    """
    if not dsn:
        raise InvalidStarRocksDSN("STARROCKS_URL not configured")
    # urlparse handles the +aiomysql suffix fine; it treats `mysql+aiomysql`
    # as the scheme and exposes username/password/hostname/port/path normally.
    parsed = urlparse(dsn)
    if not parsed.hostname:
        raise InvalidStarRocksDSN(f"STARROCKS_URL missing host: {dsn!r}")
    db = (parsed.path or "").lstrip("/") or None
    return StarRocksDSN(
        host=parsed.hostname,
        port=parsed.port or 9030,
        user=unquote(parsed.username) if parsed.username else "root",
        password=unquote(parsed.password) if parsed.password else "",
        database=db,
    )
