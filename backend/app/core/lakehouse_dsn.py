"""Parse the configured lakehouse MySQL-wire DSN for direct driver calls.

StarRocks exposes a MySQL-compatible endpoint.  Runtime code should use the neutral ``LAKEHOUSE_URL`` name; the
legacy setting remains an input alias only so older deployments can upgrade
without an all-at-once environment migration.
"""
from __future__ import annotations

from dataclasses import dataclass
import re
from typing import Any
from urllib.parse import unquote, urlparse, urlsplit, urlunsplit


class InvalidLakehouseDSN(ValueError):
    """Raised when the lakehouse DSN is missing or invalid."""


LAKEHOUSE_DATABASE_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_$]*$")


def validate_lakehouse_database(database: str | None) -> str | None:
    """Validate and normalize the one managed physical database name."""
    if database is None:
        return None
    normalized = database.strip()
    if not normalized:
        return None
    if len(normalized) > 64 or not LAKEHOUSE_DATABASE_RE.fullmatch(normalized):
        raise InvalidLakehouseDSN(
            "LAKEHOUSE_DATABASE must be at most 64 characters, start with a "
            "letter/_, and contain only letters, numbers, _, or $"
        )
    return normalized


def rewrite_lakehouse_database(dsn: str, database: str) -> str:
    """Return ``dsn`` with only its path database replaced.

    Scheme, host, port, escaped credentials and query parameters are preserved.
    Fragments are deliberately preserved too, although SQLAlchemy DSNs should
    not normally contain one.
    """
    parsed = urlsplit(dsn)
    if not parsed.hostname:
        raise InvalidLakehouseDSN("LAKEHOUSE_URL is missing a host")
    target = validate_lakehouse_database(database)
    if not target:
        raise InvalidLakehouseDSN("LAKEHOUSE_DATABASE not configured")
    return urlunsplit(
        (parsed.scheme, parsed.netloc, f"/{target}", parsed.query, parsed.fragment)
    )


def resolve_lakehouse_config(
    lakehouse_url: str | None,
    legacy_url: str | None,
    database: str | None,
) -> tuple[str | None, str | None, str | None, bool]:
    """Resolve the canonical URL aliases and physical database.

    ``LAKEHOUSE_DATABASE`` wins over any URL path.  URL-path derivation remains
    only for rolling upgrades and is reported via the final ``derived`` flag.
    """
    canonical = lakehouse_url or legacy_url
    derived = False
    if database is not None:
        normalized = validate_lakehouse_database(database)
        if not normalized:
            raise InvalidLakehouseDSN("LAKEHOUSE_DATABASE not configured")
    else:
        normalized = None
    if database is None and canonical:
        normalized = validate_lakehouse_database(parse_lakehouse_dsn(canonical).database)
        derived = normalized is not None
    if canonical and normalized:
        canonical = rewrite_lakehouse_database(canonical, normalized)
    return canonical, canonical, normalized, derived


def managed_lakehouse_database() -> str:
    """Return the required global physical database for managed operations."""
    # Local import avoids a config -> parser -> config import cycle.
    from app.core.config import settings

    database = validate_lakehouse_database(settings.LAKEHOUSE_DATABASE)
    if not database:
        raise InvalidLakehouseDSN("LAKEHOUSE_DATABASE not configured")
    return database


@dataclass(frozen=True)
class LakehouseDSN:
    host: str
    port: int
    user: str
    password: str
    database: str | None

    def aiomysql_kwargs(
        self, *, include_db: bool = False, connect_timeout: int = 10,
    ) -> dict[str, Any]:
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


def parse_lakehouse_dsn(dsn: str | None) -> LakehouseDSN:
    """Return decoded aiomysql connection fields from a SQLAlchemy DSN."""
    if not dsn:
        raise InvalidLakehouseDSN("LAKEHOUSE_URL not configured")
    parsed = urlparse(dsn)
    if not parsed.hostname:
        raise InvalidLakehouseDSN("LAKEHOUSE_URL is missing a host")
    database = (parsed.path or "").lstrip("/").split("?", 1)[0] or None
    return LakehouseDSN(
        host=parsed.hostname,
        port=parsed.port or 3306,
        user=unquote(parsed.username) if parsed.username else "root",
        password=unquote(parsed.password) if parsed.password else "",
        database=database,
    )
