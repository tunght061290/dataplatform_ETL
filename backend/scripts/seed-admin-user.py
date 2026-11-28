#!/usr/bin/env python
"""Seed the first admin user — idempotent; run by entrypoint.sh after migrations.

The password comes from ADMIN_INITIAL_PASSWORD. Without it a random one is
generated and written to ``$ADMIN_INITIAL_PASSWORD_FILE`` (default
``/app/keys/initial_admin_password``, mode 600) — never to the log, which is
shipped and kept far longer than the first login. Change it after logging in.
"""
import asyncio
import os
import secrets
import string
import sys
from pathlib import Path

# Cho phép import app.* khi chạy script từ /app
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine

from app.core.config import settings
from app.core.security import hash_password, validate_password_strength
from app.models.user import User

_FILE = os.environ.get("ADMIN_INITIAL_PASSWORD_FILE", "/app/keys/initial_admin_password")


def _generated_password() -> str:
    alphabet = string.ascii_letters + string.digits
    while True:
        body = "".join(secrets.choice(alphabet) for _ in range(18))
        candidate = f"{body}@{secrets.randbelow(90) + 10}"
        try:
            validate_password_strength(candidate)
            return candidate
        except Exception:  # noqa: BLE001 — draw again until it meets the policy
            continue


async def seed_admin() -> None:
    engine = create_async_engine(settings.DATABASE_URL)
    async with AsyncSession(engine, expire_on_commit=False) as session:
        result = await session.execute(select(User).where(User.username == "admin"))
        if result.scalar_one_or_none():
            print("✅ Admin user đã tồn tại — skip.")
            await engine.dispose()
            return

        password = os.environ.get("ADMIN_INITIAL_PASSWORD") or ""
        source = "ADMIN_INITIAL_PASSWORD"
        if not password:
            password = _generated_password()
            path = Path(_FILE)
            path.parent.mkdir(parents=True, exist_ok=True)
            fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
            with os.fdopen(fd, "w") as fh:
                fh.write(password + "\n")
            source = f"file {path}"
        validate_password_strength(password)

        session.add(User(
            username="admin",
            email=os.environ.get("ADMIN_INITIAL_EMAIL", "admin@dataplatform.local"),
            full_name="System Administrator",
            hashed_password=hash_password(password),
            roles=["admin"],
            is_active=True,
        ))
        await session.commit()
        print(f"✅ Admin user created: admin (password from {source})")
        print("⚠️  HÃY ĐỔI PASSWORD SAU LẦN ĐĂNG NHẬP ĐẦU!")
    await engine.dispose()


if __name__ == "__main__":
    asyncio.run(seed_admin())
