"""A store is sent only the flag rows it was not sent yet (04/11/2026).

The worker used to rewrite every recent row every five minutes and the audit
eight days every hour: some 335,000 rows a day into each store for under
1,000 changes, each write a StarRocks load transaction (on the SingleStore
platform the rewrite timed out whenever its cluster was slow).
"""
from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from unittest.mock import AsyncMock

import pytest

from orchestration.assets import _sync_flag as sf
from orchestration.assets import _sync_flag_audit as audit

DAY = date(2026, 11, 4)


class _Redis:
    """The Redis calls the flag writer makes, in memory."""

    def __init__(self):
        self.hashes: dict[str, dict[str, str]] = {}
        self.values: dict[str, str] = {}

    async def hmget(self, key, fields):
        return [self.hashes.get(key, {}).get(f) for f in fields]

    async def hset(self, key, mapping):
        self.hashes.setdefault(key, {}).update(mapping)

    async def expire(self, key, ttl):
        pass

    async def hkeys(self, key):
        return list(self.hashes.get(key, {}))

    async def hdel(self, key, *fields):
        for f in fields:
            self.hashes.get(key, {}).pop(f, None)

    async def get(self, key):
        return self.values.get(key)

    async def set(self, key, value, ex=None, nx=False):
        if nx and key in self.values:
            return None
        self.values[key] = value
        return True

    async def delete(self, key):
        self.values.pop(key, None)

    async def getdel(self, key):
        return self.values.pop(key, None)


def _flag(table="T1", day=DAY, **kw):
    row = {c: None for c in sf.FLAG_COLUMNS}
    row.update(TARGET_TABLE=table, DATA_DATE=day, STATUS="SUCCESS", FLAG_DONE=1, ATTEMPTS=1,
               LAST_RUN_ID="r1", UPDATED_AT=datetime(2026, 11, 4, 8, 0))
    row.update(kw)
    return row


def _hist(table="T1", run="r1", **kw):
    row = {c: None for c in sf.HIST_COLUMNS}
    row.update(RUN_ID=run, TARGET_TABLE=table, DATA_DATE=DAY, STATUS="SUCCESS",
               CREATED_AT=datetime(2026, 11, 4, 7, 0), UPDATED_AT=datetime(2026, 11, 4, 8, 0))
    row.update(kw)
    return row


class _Stores:
    """Both writers, recording what each store was given."""

    def __init__(self, monkeypatch, ss_error=None, refuse=()):
        # Both stores: the Oracle copy is optional (off by default) but these
        # tests are about keeping two stores in step.
        monkeypatch.setattr(sf.settings, "SYNC_FLAG_ORACLE_ENABLED", True)
        self.ss: list[tuple[str, list[str]]] = []
        self.ora: list[tuple[str, list[str]]] = []
        self.dropped: list = []
        self.ss_error = ss_error

        def write_ss(hist, flags, progress):
            if self.ss_error:
                raise self.ss_error
            refused = []
            for kind, rows in (("hist", hist), ("flag", flags)):
                if rows:
                    progress.append((kind, rows))
                    self.ss.append((kind, [r["TARGET_TABLE"] for r in rows]))
                    refused += [(r, f"{r['TARGET_TABLE']}: refused") for r in rows if r["TARGET_TABLE"] in refuse]
            return refused

        def write_ora(params, hist, flags, progress):
            for kind, rows in (("hist", hist), ("flag", flags)):
                if rows:
                    progress.append((kind, rows))
                    self.ora.append((kind, [r["TARGET_TABLE"] for r in rows]))
            return []

        monkeypatch.setattr(sf, "write_starrocks", write_ss)
        monkeypatch.setattr(sf, "write_oracle", write_ora)
        monkeypatch.setattr(sf, "drop_seeds_starrocks", lambda seeds: self.dropped.append(("ss", list(seeds))))
        monkeypatch.setattr(sf, "drop_seeds_oracle", lambda p, seeds: self.dropped.append(("ora", list(seeds))))
        monkeypatch.setattr(sf, "_oracle_params", AsyncMock(return_value={"host": "h"}))

    def clear(self):
        self.ss.clear()
        self.ora.clear()
        self.dropped.clear()


@pytest.mark.asyncio
async def test_rows_already_sent_are_not_written_again(monkeypatch):
    stores, redis = _Stores(monkeypatch), _Redis()
    first = await sf._publish(object(), [_hist()], [_flag(), _flag("T2")], redis=redis)
    assert stores.ss == [("hist", ["T1"]), ("flag", ["T1", "T2"])] and stores.ora == stores.ss
    assert first["sent"]["starrocks"]["flags"] == 2
    stores.clear()
    # Rebuilt five minutes later: new UPDATED_AT, nothing else changed.
    later = datetime(2026, 11, 4, 8, 5)
    again = await sf._publish(object(), [_hist(UPDATED_AT=later)],
                              [_flag(UPDATED_AT=later), _flag("T2", UPDATED_AT=later)], redis=redis)
    assert stores.ss == [] and stores.ora == []
    assert again["starrocks"] == "ok" and again["oracle"] == "ok"


@pytest.mark.asyncio
async def test_only_the_row_that_changed_is_sent(monkeypatch):
    stores, redis = _Stores(monkeypatch), _Redis()
    await sf._publish(object(), [], [_flag(), _flag("T2", STATUS="RUNNING", FLAG_DONE=0)], redis=redis)
    stores.clear()
    await sf._publish(object(), [], [_flag(), _flag("T2")], redis=redis)
    assert stores.ss == [("flag", ["T2"])] and stores.ora == [("flag", ["T2"])]


@pytest.mark.asyncio
async def test_a_refused_row_is_sent_again_and_named(monkeypatch):
    stores, redis = _Stores(monkeypatch, refuse=("T2",)), _Redis()
    result = await sf._publish(object(), [], [_flag(), _flag("T2")], redis=redis)
    assert result["starrocks"].startswith("rejected 1: T2")
    assert result["sent"]["starrocks"]["behind"] == ["T2 04/11"]
    stores.clear()
    await sf._publish(object(), [], [_flag(), _flag("T2")], redis=redis)
    assert stores.ss == [("flag", ["T2"])] and stores.ora == []


@pytest.mark.asyncio
async def test_a_store_that_fails_is_left_alone_for_a_while_and_its_rows_wait(monkeypatch):
    stores, redis = _Stores(monkeypatch, ss_error=TimeoutError("slow")), _Redis()
    first = await sf._publish(object(), [], [_flag()], redis=redis)
    assert "slow" in first["starrocks"] and first["oracle"] == "ok"
    # The first failure is retried at the next tick, the second waits ten minutes.
    second = await sf._publish(object(), [], [_flag()], redis=redis)
    assert "slow" in second["starrocks"]
    stores.ss_error = None
    third = await sf._publish(object(), [], [_flag()], redis=redis)
    assert third["starrocks"].startswith("chờ thử lại sau") and "slow" in third["starrocks"]
    assert third["sent"]["starrocks"]["behind"] == ["T1 04/11"] and stores.ss == []
    # Once the wait is over the row goes, and the count starts again.
    state = sf.json.loads(redis.values[sf._BACKOFF_PREFIX + "starrocks"])
    assert state["failures"] == 2
    state["until"] = (datetime.now(timezone.utc) - timedelta(seconds=1)).isoformat()
    redis.values[sf._BACKOFF_PREFIX + "starrocks"] = sf.json.dumps(state)
    fourth = await sf._publish(object(), [], [_flag()], redis=redis)
    assert fourth["starrocks"] == "ok" and stores.ss == [("flag", ["T1"])]
    assert sf._BACKOFF_PREFIX + "starrocks" not in redis.values


@pytest.mark.asyncio
async def test_without_redis_every_row_is_sent(monkeypatch):
    stores = _Stores(monkeypatch)
    for _ in range(2):
        await sf._publish(object(), [], [_flag()], redis=None)
    assert stores.ss == [("flag", ["T1"]), ("flag", ["T1"])]


@pytest.mark.asyncio
async def test_a_seed_no_longer_owed_is_dropped_once(monkeypatch):
    stores, redis = _Stores(monkeypatch), _Redis()
    seed = _flag("GONE", STATUS="PENDING", FLAG_DONE=0, ATTEMPTS=0, LAST_RUN_ID=None)
    await sf._publish(object(), [], [_flag(), seed], prune={DAY: {"T1", "GONE"}}, redis=redis)
    assert stores.dropped == []
    stores.clear()
    # The table left its pipeline: its seed is dropped, once.
    result = await sf._publish(object(), [], [_flag()], prune={DAY: {"T1"}}, redis=redis)
    assert stores.dropped == [("ss", [("GONE", DAY)]), ("ora", [("GONE", DAY)])] and stores.ss == []
    assert result["sent"]["starrocks"]["pruned"] == 1
    stores.clear()
    await sf._publish(object(), [], [_flag()], prune={DAY: {"T1"}}, redis=redis)
    assert stores.dropped == []


def test_the_digest_ignores_the_write_times_and_number_types():
    from decimal import Decimal

    a = _hist(SOURCE_COUNT=5, UPDATED_AT=datetime(2026, 11, 4, 8), CREATED_AT=datetime(2026, 11, 4, 7))
    b = _hist(SOURCE_COUNT=Decimal("5"), UPDATED_AT=datetime(2026, 11, 4, 9), CREATED_AT=datetime(2026, 11, 4, 9))
    assert sf._digest(a, sf.HIST_COLUMNS) == sf._digest(b, sf.HIST_COLUMNS)
    assert sf._digest(a, sf.HIST_COLUMNS) != sf._digest(_hist(SOURCE_COUNT=6), sf.HIST_COLUMNS)


# ─── the StarRocks writer ───────────────────────────────────────────────────

class _Cursor:
    def __init__(self, conn):
        self.conn = conn

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, sql, params=None):
        self.conn.sql.append(sql)

    def fetchone(self):
        return (self.conn.conn_id,)

    def fetchall(self):
        return []  # nothing stored yet: every row is newer

    def executemany(self, sql, rows):
        self.conn.batches.append(len(rows))
        if self.conn.fail_at is not None and len(self.conn.batches) == self.conn.fail_at:
            import pymysql
            raise pymysql.err.OperationalError(2013, "Lost connection to MySQL server during query (timed out)")


class _Conn:
    def __init__(self, conn_id=42, fail_at=None):
        self.conn_id, self.fail_at = conn_id, fail_at
        self.sql: list[str] = []
        self.batches: list[int] = []

    def cursor(self):
        return _Cursor(self)

    def close(self):
        pass


def test_rows_go_a_chunk_per_statement_and_each_chunk_is_kept(monkeypatch):
    conn = _Conn()
    monkeypatch.setattr(sf, "_sr_connect", lambda read_timeout=60: conn)
    progress: list = []
    sf.write_starrocks([_hist(run=f"r{i}") for i in range(150)], [_flag()], progress)
    assert conn.batches == [100, 50, 1]
    assert [(k, len(rows)) for k, rows in progress] == [("hist", 100), ("hist", 50), ("flag", 1)]


def test_starrocks_itself_ends_a_statement_at_the_limit_and_what_went_before_is_kept(monkeypatch):
    # A KILL from another connection may reach another FE behind the balancer.
    conn = _Conn(fail_at=2)
    monkeypatch.setattr(sf, "_sr_connect", lambda read_timeout=60: conn)
    progress: list = []
    import pymysql
    with pytest.raises(pymysql.err.OperationalError):
        sf.write_starrocks([_hist(run=f"r{i}") for i in range(150)], [], progress)
    assert conn.sql[:2] == ["SET query_timeout = 30", "SET insert_timeout = 30"]
    assert [(k, len(rows)) for k, rows in progress] == [("hist", 100)]


def test_the_writer_stops_between_statements_when_its_time_is_up(monkeypatch):
    conn = _Conn()
    monkeypatch.setattr(sf, "_sr_connect", lambda read_timeout=60: conn)
    clock = iter([0.0, 1.0, 1000.0])
    monkeypatch.setattr(sf.time, "monotonic", lambda: next(clock))
    progress: list = []
    with pytest.raises(sf.WriteTimeout):
        sf.write_starrocks([_hist(run=f"r{i}") for i in range(250)], [], progress)
    assert conn.batches == [100]


@pytest.mark.asyncio
async def test_a_write_cut_short_resends_only_the_rest(monkeypatch):
    redis = _Redis()
    rows = [_hist(table=f"T{i}") for i in range(3)]
    calls = []

    def write_ss(hist, flags, progress):
        calls.append([r["TARGET_TABLE"] for r in hist])
        progress.append(("hist", hist[:2]))
        if len(calls) == 1:
            raise sf.WriteTimeout("quá 30s")
        return []

    monkeypatch.setattr(sf, "write_starrocks", write_ss)
    monkeypatch.setattr(sf, "_stores", lambda: ("starrocks",))
    first = await sf._publish(object(), rows, [], redis=redis)
    assert "WriteTimeout" in first["starrocks"]
    assert first["sent"]["starrocks"]["behind"] == ["T2 04/11"]
    await sf._publish(object(), rows, [], redis=redis)
    assert calls == [["T0", "T1", "T2"], ["T2"]]


# ─── the hourly repair: what a store lacks or holds otherwise ───────────────

CUTOFF = datetime(2026, 11, 4, 9, 0)


def test_the_repair_sends_a_missing_or_wrong_row_and_leaves_rows_in_flux():
    want = [
        _flag("SAME"), _flag("WRONG"), _flag("MISSING"),
        _flag("RUNNING", STATUS="RUNNING", FLAG_DONE=0),
        _flag("JUST_ENDED", LAST_END_TIME=datetime(2026, 11, 4, 9, 5)),
    ]
    held = [
        _flag("SAME", ATTEMPTS=1.0, DATA_DATE=datetime(2026, 11, 4)),
        _flag("WRONG", STATUS="FAILED", FLAG_DONE=0),
        _flag("RUNNING", STATUS="QUEUED", FLAG_DONE=0),
        _flag("JUST_ENDED", STATUS="RUNNING", FLAG_DONE=0),
    ]
    fix = audit.differing(want, held, audit._flag_key, audit.COMPARED, audit._quiet, CUTOFF)
    assert [r["TARGET_TABLE"] for r in fix] == ["WRONG", "MISSING"]


def test_the_repair_compares_the_history_by_attempt():
    want = [_hist(run="r1"), _hist(run="r2", TARGET_COUNT=10), _hist(run="r3", STATUS="RUNNING")]
    held = [_hist(run="r1", DATA_DATE=datetime(2026, 11, 4)), _hist(run="r2", TARGET_COUNT=9)]
    fix = audit.differing(want, held, audit._hist_key, audit.HIST_COMPARED, audit._hist_quiet, CUTOFF)
    assert [r["RUN_ID"] for r in fix] == ["r2"]


def test_the_repair_drops_seeds_of_today_on_that_nothing_owes():
    tomorrow = DAY + timedelta(days=1)
    held = [
        _flag("OWED", STATUS="PENDING", ATTEMPTS=0),
        _flag("LEFT", STATUS="PENDING", ATTEMPTS=0, DATA_DATE=datetime(2026, 11, 5)),
        _flag("RAN", STATUS="FAILED", ATTEMPTS=1),
        _flag("PAST", STATUS="PENDING", ATTEMPTS=0, DATA_DATE=date(2026, 11, 3)),
    ]
    scheduled = {("OWED", DAY): {}}
    assert audit.unowed_seeds(held, scheduled, DAY) == [("LEFT", tomorrow)]
