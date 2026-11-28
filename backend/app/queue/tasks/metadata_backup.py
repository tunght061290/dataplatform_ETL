"""Arq cron — daily logical backup of the platform's own Postgres databases.

Pipeline configuration, run history, publish intents, cursors and Dagster's
run storage all live in one Postgres. Before this task the StarRocks
deployment had no scheduled backup of it at all (the runbook's host cron had
never been installed), and the SingleStore deployment lost its metadata DB
once (TRUNCATEd 2026-08-18) with nothing to restore from.

This dumps each database in custom format, proves the file is readable with
`pg_restore --list` before it counts as a backup, keeps the newest
`METADATA_BACKUP_RETENTION` per database, and writes `status.json` next to the
files so the last good backup is one read away. It runs on the worker, which
already has `pg_dump` and network access to Postgres; the destination is a
volume mounted at `METADATA_BACKUP_DIR` — if nothing is mounted there the task
says so and does nothing, rather than filling the container's own disk.

Restore with backend/scripts/dr/restore_metadata.sh (see docs/OPERATIONS.md),
not a bare `pg_restore -d`: the worker's pg_dump is 17 and the server is 16, so
the dump carries `SET transaction_timeout`, which a 16 server rejects — and
plain pg_restore reports that as a warning and exits 0 on a partial restore.
"""
from __future__ import annotations

import asyncio
import json
import os
import time
from datetime import datetime, timezone
from typing import Any
from urllib.parse import unquote, urlparse

import structlog

logger = structlog.get_logger(__name__)


def _libpq(url: str) -> tuple[dict[str, str], str]:
    """(environment, database) for pg_dump from a SQLAlchemy/asyncpg URL.

    The password goes in PGPASSWORD, never on the command line where any
    process listing would show it.
    """
    parsed = urlparse(url.replace("postgresql+asyncpg://", "postgresql://", 1))
    env = {
        "PGHOST": parsed.hostname or "localhost",
        "PGPORT": str(parsed.port or 5432),
        "PGUSER": unquote(parsed.username or ""),
        "PGPASSWORD": unquote(parsed.password or ""),
        "PGCONNECT_TIMEOUT": "15",
    }
    return env, (parsed.path or "/").lstrip("/").split("?", 1)[0]


async def _run(cmd: list[str], env: dict[str, str], timeout: int) -> tuple[int, str]:
    proc = await asyncio.create_subprocess_exec(
        *cmd,
        env={**os.environ, **env},
        stdout=asyncio.subprocess.DEVNULL,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        _out, err = await asyncio.wait_for(proc.communicate(), timeout=timeout)
    except asyncio.TimeoutError:
        proc.kill()
        return -1, f"timeout after {timeout}s"
    return proc.returncode or 0, (err or b"").decode(errors="replace")[-500:]


async def backup_database(url: str, directory: str, retention: int) -> dict[str, Any]:
    env, database = _libpq(url)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    final = os.path.join(directory, f"{database}-{stamp}.dump")
    partial = final + ".partial"
    started = time.monotonic()
    code, err = await _run(
        ["pg_dump", "-Fc", "-Z", "6", "--no-owner", "-d", database, "-f", partial],
        env, timeout=3600,
    )
    if code != 0:
        if os.path.exists(partial):
            os.remove(partial)
        return {"database": database, "ok": False, "error": f"pg_dump: {err}"}
    # A dump that pg_restore cannot list is not a backup.
    code, err = await _run(["pg_restore", "--list", partial], {}, timeout=600)
    if code != 0:
        os.remove(partial)
        return {"database": database, "ok": False, "error": f"pg_restore --list: {err}"}
    os.chmod(partial, 0o600)
    os.replace(partial, final)
    size = os.path.getsize(final)
    kept = sorted(
        f for f in os.listdir(directory)
        if f.startswith(f"{database}-") and f.endswith(".dump")
    )
    for old in kept[:-retention] if retention > 0 else []:
        os.remove(os.path.join(directory, old))
    return {
        "database": database,
        "ok": True,
        "file": os.path.basename(final),
        "bytes": size,
        "seconds": round(time.monotonic() - started, 1),
    }


async def metadata_backup(ctx: dict) -> dict[str, Any]:
    from app.core.config import settings

    directory = settings.METADATA_BACKUP_DIR
    if not directory or not os.path.isdir(directory):
        logger.error("metadata_backup_dir_missing", directory=directory)
        return {"ok": False, "error": f"thư mục backup {directory!r} chưa được mount"}
    results = []
    for url in (settings.DATABASE_URL, settings.DAGSTER_PG_URL):
        try:
            results.append(
                await backup_database(url, directory, settings.METADATA_BACKUP_RETENTION)
            )
        except Exception as exc:  # noqa: BLE001 — one database must not skip the other
            results.append({"ok": False, "error": str(exc)[:300]})
    status = {
        "finished_at": datetime.now(timezone.utc).isoformat(),
        "ok": all(r.get("ok") for r in results),
        "databases": results,
    }
    try:
        with open(os.path.join(directory, "status.json"), "w", encoding="utf-8") as fh:
            json.dump(status, fh, ensure_ascii=False, indent=2)
    except OSError as exc:
        logger.warning("metadata_backup_status_write_failed", error=str(exc))
    if status["ok"]:
        logger.info("metadata_backup_done", **status)
    else:
        logger.error("metadata_backup_failed", **status)
    return status
