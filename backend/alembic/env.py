"""Alembic env — ASYNC config theo docs/fixes/02_SQLALCHEMY_TYPE_MAPPING.md.

Backend dùng asyncpg → cần `async_engine_from_config`.
Alembic CLI dùng `DATABASE_URL_SYNC` (postgresql://) còn FastAPI runtime dùng
`DATABASE_URL` (postgresql+asyncpg://).
"""
from __future__ import annotations

import asyncio
from logging.config import fileConfig

from alembic import context
from sqlalchemy import pool
from sqlalchemy.engine import Connection
from sqlalchemy.ext.asyncio import async_engine_from_config

from app.core.config import settings
from app.core.database import Base

# Import TẤT CẢ models để autogenerate detect được.
# Thêm import khi tạo model mới ở các phase sau.
from app.models import (  # noqa: F401
    catalog,
    connection,
    pipeline,
    pipeline_run,
    pipeline_table,
    query,
    user,
)

config = context.config

if config.config_file_name is not None:
    fileConfig(config.config_file_name)

# Alembic dùng async engine — convert URL sang async URL.
async_url = settings.DATABASE_URL_SYNC.replace("postgresql://", "postgresql+asyncpg://")
config.set_main_option("sqlalchemy.url", async_url)

target_metadata = Base.metadata


def _widen_version_table(connection: Connection) -> None:
    """Make ``alembic_version.version_num`` wide enough for every revision id.

    Alembic creates the column as VARCHAR(32); revision ids of this chain are
    longer (``043_pipeline_connection_ondelete_restrict`` is 41 characters), so
    a fresh database used to stop at 043 with StringDataRightTruncation until
    someone widened the column by hand.
    """
    from sqlalchemy import text

    connection.execute(text(
        "CREATE TABLE IF NOT EXISTS alembic_version ("
        "version_num VARCHAR(255) NOT NULL, "
        "CONSTRAINT alembic_version_pkc PRIMARY KEY (version_num))"
    ))
    width = connection.execute(text(
        "SELECT character_maximum_length FROM information_schema.columns "
        "WHERE table_schema = current_schema() AND table_name = 'alembic_version' "
        "AND column_name = 'version_num'"
    )).scalar()
    if width is not None and width < 255:
        connection.execute(text(
            "ALTER TABLE alembic_version ALTER COLUMN version_num TYPE VARCHAR(255)"
        ))
    # Commit on its own: SQLAlchemy 2.0 autobegins on the statements above, and
    # Alembic would then treat the migrations as part of an outer transaction
    # it does not commit.
    connection.commit()


def do_run_migrations(connection: Connection) -> None:
    _widen_version_table(connection)
    context.configure(
        connection=connection,
        target_metadata=target_metadata,
        compare_type=True,
        compare_server_default=True,
    )
    with context.begin_transaction():
        context.run_migrations()


async def run_async_migrations() -> None:
    connectable = async_engine_from_config(
        config.get_section(config.config_ini_section, {}),
        prefix="sqlalchemy.",
        poolclass=pool.NullPool,
    )
    async with connectable.connect() as connection:
        await connection.run_sync(do_run_migrations)
    await connectable.dispose()


def run_migrations_online() -> None:
    asyncio.run(run_async_migrations())


def run_migrations_offline() -> None:
    context.configure(
        url=config.get_main_option("sqlalchemy.url"),
        target_metadata=target_metadata,
        literal_binds=True,
        dialect_opts={"paramstyle": "named"},
    )
    with context.begin_transaction():
        context.run_migrations()


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()
