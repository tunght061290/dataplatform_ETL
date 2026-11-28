"""The daily metadata backup dumps, proves the file readable and keeps N."""
from __future__ import annotations

import os
import shutil
import subprocess

import pytest

from app.queue.tasks import metadata_backup as mb

pytestmark = pytest.mark.skipif(shutil.which("pg_dump") is None, reason="needs pg_dump")


@pytest.mark.asyncio
async def test_a_dump_is_written_readable_and_old_ones_are_pruned(tmp_path, engine):
    from app.core.config import settings

    import asyncio

    for _ in range(3):
        result = await mb.backup_database(settings.TEST_DATABASE_URL, str(tmp_path), 2)
        assert result["ok"], result
        await asyncio.sleep(1.1)  # file names carry the second
    dumps = sorted(f for f in os.listdir(tmp_path) if f.endswith(".dump"))
    assert len(dumps) == 2
    listed = subprocess.run(["pg_restore", "--list", str(tmp_path / dumps[-1])],
                            capture_output=True, text=True)
    assert listed.returncode == 0 and "TABLE" in listed.stdout
    assert oct(os.stat(tmp_path / dumps[-1]).st_mode & 0o777) == "0o600"


@pytest.mark.asyncio
async def test_without_a_mounted_directory_the_task_refuses(monkeypatch, tmp_path):
    monkeypatch.setattr("app.core.config.settings.METADATA_BACKUP_DIR", str(tmp_path / "absent"))
    out = await mb.metadata_backup({})
    assert out["ok"] is False


def test_the_worker_schedules_it_daily():
    from app.queue.worker import WorkerSettings

    names = [getattr(c, "name", "") or getattr(getattr(c, "coroutine", None), "__name__", "")
             for c in WorkerSettings.cron_jobs]
    assert any("metadata_backup" in n for n in names)
