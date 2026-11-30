"""StarRocks may not see a staging branch for a while (Iceberg metadata
cache). The audit refreshes the table and waits instead of refusing a
complete load (QA 30/11/2026)."""
import pytest

from orchestration.assets import _iceberg_publish_verify as v


class _Cursor:
    def __init__(self, log, fail):
        self.log, self.fail = log, fail

    async def __aenter__(self):
        return self

    async def __aexit__(self, *a):
        return False

    async def execute(self, sql):
        self.log.append(sql)
        if sql.startswith("SELECT COUNT") and self.fail:
            self.fail.pop()
            raise RuntimeError("(1064, 'Cannot find snapshot with reference name: batch_r_x_a_1')")

    async def fetchone(self):
        return (7,)


class _Conn:
    def __init__(self, log, fail):
        self.log, self.fail = log, fail

    def cursor(self):
        return _Cursor(self.log, self.fail)

    def close(self):
        pass


@pytest.fixture
def fake_sr(monkeypatch):
    import aiomysql

    log: list[str] = []
    fail: list[int] = []

    async def connect(**kw):
        return _Conn(log, fail)

    async def no_sleep(_s):
        return None

    monkeypatch.setattr(aiomysql, "connect", connect)
    monkeypatch.setattr(v.asyncio, "sleep", no_sleep)
    return log, fail


@pytest.mark.asyncio
async def test_branch_count_refreshes_and_waits_for_the_ref(fake_sr):
    log, fail = fake_sr
    fail.extend([1, 1, 1, 1])  # four stale answers — more than the 3 plain retries
    n = await v._starrocks_count("raw", "T", "batch_r_x_a_1", None)
    assert n == 7
    assert log.count("REFRESH EXTERNAL TABLE `raw`.`T`") == 5
    assert sum(s.startswith("SELECT COUNT") for s in log) == 5


@pytest.mark.asyncio
async def test_snapshot_id_count_does_not_refresh(fake_sr):
    log, _ = fake_sr
    assert await v._starrocks_count("raw", "T", 123, None) == 7
    assert not any(s.startswith("REFRESH") for s in log)


@pytest.mark.asyncio
async def test_stale_ref_gives_up_after_the_wait(fake_sr):
    _, fail = fake_sr
    fail.extend([1] * 50)
    with pytest.raises(v.PublishRefused, match="chưa nhận ra nhánh tạm"):
        await v._starrocks_count("raw", "T", "batch_r_x_a_1", None)
