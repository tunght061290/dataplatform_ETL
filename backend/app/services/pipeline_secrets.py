"""Runtime secret resolution for SeaTunnel jobs and deferred numeric guards.

A batch run's job config travels API → Dagster run config → SeaTunnel. Dagster
persists every run config in its run storage (and so in every backup of it),
and the platform stores the generated job on the pipeline row for display. So
neither may hold a credential: the generator and the trigger leave
placeholders, and only the Dagster op resolves them, in memory, the moment it
submits the job to SeaTunnel.

Placeholders:

``${SOURCE_PASSWORD}``     source connection secret (DB password, REST token,
                           or the lake S3 secret for a file-on-S3 source)
``${SINK_PASSWORD}``       JDBC sink password (unused by the Iceberg sink)
``${S3_ACCESS_KEY}``       object store access key of the lake
``${S3_SECRET_KEY}``       object store secret key of the lake
``${ICEBERG_REST_TOKEN}``  bearer token of the Iceberg REST catalog
"""
from __future__ import annotations

import base64
from typing import Any

from app.core.config import settings
from app.core.security import decrypt_password

PLACEHOLDERS = (
    "${SOURCE_PASSWORD}",
    "${SINK_PASSWORD}",
    "${S3_ACCESS_KEY}",
    "${S3_SECRET_KEY}",
    "${ICEBERG_REST_TOKEN}",
)


def resolve_source_password(
    *,
    db_type: str,
    encrypted_password: bytes | None,
    password_iv: bytes | None,
    extra: dict[str, Any] | None = None,
) -> str:
    """The ``${SOURCE_PASSWORD}`` value for a connection row."""
    extra = extra or {}
    if db_type == "file":
        return settings.S3_SECRET_KEY if extra.get("storage", "local") == "s3" else ""
    if db_type == "rest_api":
        if not (encrypted_password and password_iv):
            return ""
        raw = decrypt_password(bytes(encrypted_password), bytes(password_iv))
        # Basic auth: the header carries base64(user:pass); the token is
        # stored as plain "user:pass".
        if extra.get("auth_kind") == "basic":
            return base64.b64encode(raw.encode("utf-8")).decode("ascii")
        return raw
    if not (encrypted_password and password_iv):
        return ""
    return decrypt_password(bytes(encrypted_password), bytes(password_iv))


def resolve_sink_password() -> str:
    """The ``${SINK_PASSWORD}`` value: the lake's own DSN password."""
    if settings.USE_ICEBERG_SINK:
        return ""
    from app.core.starrocks_dsn import parse_starrocks_dsn

    dsn = settings.LAKEHOUSE_URL or settings.STARROCKS_URL
    return (parse_starrocks_dsn(dsn).password or "") if dsn else ""


def _escape_hocon_string(value: str) -> str:
    # SeaTunnel parses the job as JSON: a value must not break the string.
    return value.replace("\\", "\\\\").replace('"', '\\"')


def needs_resolution(hocon: str) -> bool:
    return any(p in (hocon or "") for p in PLACEHOLDERS)


def substitute_hocon_secrets(
    hocon: str,
    *,
    source_password: str = "",
    sink_password: str = "",
) -> str:
    """Replace every secret placeholder of a rendered job with its value."""
    values = {
        "${SOURCE_PASSWORD}": source_password,
        "${SINK_PASSWORD}": sink_password,
        "${S3_ACCESS_KEY}": settings.S3_ACCESS_KEY or "",
        "${S3_SECRET_KEY}": settings.S3_SECRET_KEY or "",
        "${ICEBERG_REST_TOKEN}": settings.ICEBERG_REST_TOKEN or "",
    }
    out = hocon
    for placeholder, value in values.items():
        if placeholder in out:
            out = out.replace(placeholder, _escape_hocon_string(value))
    return out
