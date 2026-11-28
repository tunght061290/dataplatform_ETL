"""Create the sync-flag tables on StarRocks and on the GOVDB account.

usage: python -m scripts.create_sync_flag_tables [--dry-run]

Idempotent: StarRocks uses CREATE ... IF NOT EXISTS, Oracle skips a table
(or index) that already exists. See orchestration/assets/_sync_flag.py.
"""
from __future__ import annotations

import asyncio
import sys

import asyncpg

from app.core.config import settings
from orchestration.assets import _sync_flag


def starrocks(dry: bool) -> None:
    conn = _sync_flag._sr_connect()
    try:
        with conn.cursor() as cur:
            cur.execute(f"SHOW DATABASES FROM default_catalog LIKE '{_sync_flag._sr_db()}'")
            if not cur.fetchall():
                raise SystemExit(f"StarRocks chưa có database native {_sync_flag._sr_db()!r}")
            for ddl in _sync_flag.starrocks_ddl():
                print(f"[StarRocks] {ddl.splitlines()[0]}")
                if not dry:
                    cur.execute(ddl)
    finally:
        conn.close()


def oracle(params: dict, dry: bool) -> None:
    import oracledb

    from app.core.oracle_client import ensure_thick_mode

    ensure_thick_mode()
    conn = oracledb.connect(user=params["user"], password=params["password"],
                            dsn=f"{params['host']}:{params['port'] or 1521}/{params['service']}")
    try:
        with conn.cursor() as cur:
            for ddl in _sync_flag.oracle_ddl():
                words = ddl.split()
                kind, name = words[1], words[2]
                view = "USER_TABLES WHERE TABLE_NAME" if kind == "TABLE" else "USER_INDEXES WHERE INDEX_NAME"
                cur.execute(f"SELECT COUNT(*) FROM {view} = :n", n=name.upper())
                exists = cur.fetchone()[0] > 0
                print(f"[Oracle {params['user']}] CREATE {kind} {name}: {'đã có, bỏ qua' if exists else 'tạo'}")
                if not exists and not dry:
                    cur.execute(ddl)
    finally:
        conn.close()


async def main() -> None:
    dry = "--dry-run" in sys.argv
    starrocks(dry)
    if settings.SYNC_FLAG_ORACLE_ENABLED:
        conn = await asyncpg.connect(settings.DATABASE_URL.replace("postgresql+asyncpg://", "postgresql://", 1))
        try:
            params = await _sync_flag._oracle_params(conn)
        finally:
            await conn.close()
        if params is None:
            print("Không xác định được connection Oracle GOVDB nhận log; bỏ qua Oracle")
        else:
            oracle(params, dry)


if __name__ == "__main__":
    asyncio.run(main())
