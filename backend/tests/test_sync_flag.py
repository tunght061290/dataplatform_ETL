"""Sync flags: a table is DONE for a day only once published with matching counts."""
from __future__ import annotations

import json
from datetime import date, datetime, timedelta, timezone
from unittest.mock import AsyncMock

import pytest

from orchestration.assets import _sync_flag as sf

RUN = "61ed5a2e-f24f-4a48-b050-1339b9b48856"
DAY = date(2026, 10, 9)


def _utc(h, m=0, s=0):
    return datetime(2026, 10, 8, h, m, s, tzinfo=timezone.utc)  # 08/10 21:00 UTC = 09/10 04:00 VN


def _run(**kw):
    meta = kw.pop("metadata", {})
    row = {
        "id": RUN, "run_number": 7, "pipeline_id": "p-1", "triggered_by": "schedule",
        "parent_run_id": None, "created_at": _utc(21), "dagster_run_id": "d-1",
        "metadata": json.dumps(meta), "pipeline_name": "TTS_CU_FULLLOAD_ALL",
        "pipeline_sync_mode": "full_load", "target_db": "raw_daily", "source_system": "TTS cũ",
    }
    row.update(kw)
    return row


def _tr(**kw):
    row = {
        "id": "tr-1", "run_id": RUN, "pipeline_table_id": "pt-1", "source_schema": "QLSCDV",
        "source_table": "XL_XULY", "sink_table": "TTS_QLSCDV_XL_XULY", "status": "success",
        "rows_read": 100, "rows_written": 100, "started_at": _utc(21, 0, 30),
        "finished_at": _utc(21, 16, 0), "error_message": None, "seatunnel_job_id": "j-1",
        "created_at": _utc(21), "sync_mode": "full_load", "watermark_column": None,
    }
    row.update(kw)
    return row


def _hist_row(**kw):
    row = {c: None for c in sf.HIST_COLUMNS}
    row.update(RUN_ID=RUN, TARGET_TABLE="TTS_QLSCDV_XL_XULY", DATA_DATE=DAY, STATUS="SUCCESS",
               UPDATED_AT=datetime(2026, 10, 9, 4, 20))
    row.update(kw)
    return row


def _intent(rows, at=None, *, table="TTS_QLSCDV_XL_XULY", phase="resolved", kind="full", **detail):
    return {(RUN, table): {
        "validated_rows": rows, "resolved_at": (at or _utc(21, 15, 50)) if phase == "resolved" else None,
        "updated_at": at or _utc(21, 15, 50), "phase": phase,
        "detail": json.dumps({"kind": kind, **detail}),
    }}


def test_a_published_full_load_with_matching_counts_is_done():
    a = sf._build_attempt(_tr(), _run(), DAY, _intent(100))
    v = a.values
    assert v["STATUS"] == "SUCCESS" and v["FLAG_DONE"] == 1 and v["COUNT_MATCH"] == 1
    assert (v["SOURCE_COUNT"], v["LOADED_COUNT"], v["TARGET_COUNT"], v["DIFF_COUNT"]) == (100, 100, 100, 0)
    assert v["LOAD_TYPE"] == "FULL" and v["LOAD_METHOD"] == "ICEBERG_WAP"
    assert v["TRIGGER_TYPE"] == "SCHEDULE" and v["TARGET_DB"] == "raw_daily"
    # Wall-clock Vietnam time; each table job stamps its own start.
    assert v["START_TIME"] == datetime(2026, 10, 9, 4, 0, 30)
    assert v["READ_END_TIME"] is None
    assert v["LOAD_END_TIME"] == datetime(2026, 10, 9, 4, 16)
    assert v["PUBLISH_TIME"] == datetime(2026, 10, 9, 4, 15, 50)
    assert v["END_TIME"] == datetime(2026, 10, 9, 4, 16)
    assert v["DURATION_SEC"] == 930


def test_counts_that_disagree_are_never_done():
    a = sf._build_attempt(_tr(), _run(), DAY, _intent(99))
    assert a.values["COUNT_MATCH"] == 0 and a.values["FLAG_DONE"] == 0


def test_a_read_that_lost_rows_is_never_done():
    """The publish checks the branch against what was written, not the source."""
    a = sf._build_attempt(_tr(rows_read=120), _run(), DAY, _intent(100))
    assert a.values["COUNT_MATCH"] == 0 and a.values["FLAG_DONE"] == 0


def test_a_failed_table_is_not_done_and_keeps_its_error():
    a = sf._build_attempt(
        _tr(status="failed", error_message="ORA-01555: snapshot too old"), _run(), DAY, {},
    )
    v = a.values
    assert v["STATUS"] == "FAILED" and v["FLAG_DONE"] == 0 and v["PUBLISH_TIME"] is None
    assert "ORA-01555" in v["ERROR_MESSAGE"]


def test_a_range_reload_counts_the_range_it_published():
    meta = {
        "ingest_windows": {"BSS_BCSS_THIN": {"lo": "20260901", "hi": "20260901",
                                                 "watermark_column": "KY_CUOC"}},
        "trigger_request": {"backfill_tables": [{"table_id": "pt-1", "backfill_from": "20260901"}]},
    }
    a = sf._build_attempt(
        _tr(sink_table="BSS_BCSS_THIN", sync_mode="incremental", rows_read=16929441,
            rows_written=16929441),
        _run(metadata=meta, triggered_by="manual"), DAY,
        _intent(16929441, datetime(2026, 10, 8, 7, 19, 48, tzinfo=timezone.utc), table="BSS_BCSS_THIN",
                kind="range", base_in_range=16929440),
    )
    v = a.values
    assert v["LOAD_TYPE"] == "BACKFILL" and v["TRIGGER_TYPE"] == "MANUAL"
    assert (v["WINDOW_FROM"], v["WINDOW_TO"], v["WATERMARK_COLUMN"]) == ("20260901", "20260901", "KY_CUOC")
    assert v["TARGET_COUNT"] == 16929441 and v["DELETED_COUNT"] == 16929440
    assert v["FLAG_DONE"] == 1
    assert v["PUBLISH_TIME"] == datetime(2026, 10, 8, 14, 19, 48)


def test_a_retry_keeps_the_day_of_the_run_it_retries():
    """A 04:00 run retried after midnight is still that day's attempt."""
    import asyncio

    class Conn:
        async def fetch(self, sql, ids):
            return [{"id": "root", "parent_run_id": None,
                     "created_at": datetime(2026, 10, 8, 16, 59, tzinfo=timezone.utc)}]

    runs = {"retry": {"parent_run_id": "root",
                      "created_at": datetime(2026, 10, 8, 17, 30, tzinfo=timezone.utc)}}
    days = asyncio.run(sf._roots(Conn(), runs))
    assert days == {"retry": date(2026, 10, 8)}  # root 23:59 VN on 08/10


def _attempt(status, done, run, start_h, publish=None):
    values = {
        "RUN_ID": run, "TARGET_TABLE": "T", "DATA_DATE": DAY, "STATUS": status, "FLAG_DONE": done,
        "START_TIME": datetime(2026, 10, 9, start_h), "END_TIME": datetime(2026, 10, 9, start_h, 30),
        "PUBLISH_TIME": publish, "SOURCE_COUNT": 10, "TARGET_COUNT": 10, "COUNT_MATCH": 1,
        "PIPELINE_NAME": "P", "SOURCE_SYSTEM": "S", "SOURCE_OBJECT": "A.T", "TARGET_DB": "db",
        "LOAD_TYPE": "FULL", "WATERMARK_COLUMN": None, "WINDOW_FROM": None, "WINDOW_TO": None,
        "ERROR_MESSAGE": None if status == "SUCCESS" else "lỗi",
    }
    return sf.Attempt(values=values, started=None)


def test_a_later_failure_does_not_clear_the_days_flag():
    attempts = [
        _attempt("SUCCESS", 1, "r1", 4, publish=datetime(2026, 10, 9, 4, 20)),
        _attempt("FAILED", 0, "r2", 9),
    ]
    flag = sf.build_flag(("T", DAY), attempts, {"EXPECTED_START": datetime(2026, 10, 9, 4)})
    assert flag["FLAG_DONE"] == 1 and flag["STATUS"] == "FAILED"
    assert flag["DONE_RUN_ID"] == "r1" and flag["LAST_RUN_ID"] == "r2"
    assert flag["DONE_TIME"] == datetime(2026, 10, 9, 4, 20)
    assert flag["ATTEMPTS"] == 2 and flag["LAST_ERROR"] == "lỗi"
    assert flag["EXPECTED_START"] == datetime(2026, 10, 9, 4)


def test_a_scheduled_table_that_has_not_started_is_pending():
    flag = sf.build_flag(("T", DAY), [], {
        "EXPECTED_START": datetime(2026, 10, 9, 5), "PIPELINE_NAME": "CSDH_NET", "LOAD_TYPE": "FULL",
    })
    assert flag["STATUS"] == "PENDING" and flag["FLAG_DONE"] == 0 and flag["ATTEMPTS"] == 0
    assert sf.build_flag(("T", DAY), [], None) is None


@pytest.mark.parametrize("cron, day, expected", [
    ("0 4 * * *", date(2026, 10, 9), datetime(2026, 10, 9, 4, 0)),
    ("0 19 5,7,9,10 * *", date(2026, 10, 9), datetime(2026, 10, 9, 19, 0)),
    ("0 19 5,7,9,10 * *", date(2026, 10, 8), None),
    ("0 0 * * *", date(2026, 10, 9), datetime(2026, 10, 9, 0, 0)),
    ("not a cron", date(2026, 10, 9), None),
])
def test_the_scheduled_time_of_a_day(cron, day, expected):
    assert sf._first_fire(cron, day) == expected


class _NewestCursor:
    """Answers the stored stamps of the keys asked for."""

    def __init__(self, stored):
        self.stored, self.sql, self.params = stored, [], []

    def execute(self, sql, params):
        self.sql.append(sql)
        self.params.append(params)

    def fetchall(self):
        return [(*key, stamp) for key, stamp in self.stored.items()]


def test_an_older_snapshot_never_overwrites_a_newer_one():
    t0 = datetime(2026, 10, 22, 15, 0)
    cur = _NewestCursor({("A", DAY): t0, ("B", DAY): t0})
    rows = [
        {"TARGET_TABLE": "A", "DATA_DATE": DAY, "UPDATED_AT": t0 - timedelta(seconds=1)},  # older
        {"TARGET_TABLE": "B", "DATA_DATE": DAY, "UPDATED_AT": t0},                          # same
        {"TARGET_TABLE": "C", "DATA_DATE": DAY, "UPDATED_AT": t0},                          # new key
    ]
    kept = sf._sr_newest(cur, "SYNC_FLAG", ("TARGET_TABLE", "DATA_DATE"), rows)
    assert [r["TARGET_TABLE"] for r in kept] == ["B", "C"]
    # One lookup, in the native catalog whatever the session's catalog is.
    assert len(cur.sql) == 1 and "default_catalog.`" in cur.sql[0]
    assert cur.params[0] == ["A", "B", "C", DAY]
    ora = sf._ora_merge_sql("TBL_SYNC_FLAG_SR", sf.FLAG_COLUMNS, ("TARGET_TABLE", "DATA_DATE"))
    assert "WHERE s.UPDATED_AT >= t.UPDATED_AT" in ora


def test_rows_are_written_as_one_insert_per_batch():
    class Cur:
        def __init__(self):
            self.calls = []

        def executemany(self, sql, rows):
            self.calls.append((sql, len(rows)))

    cur = Cur()
    rows = [{c: None for c in sf.FLAG_COLUMNS} for _ in range(1201)]
    sf._sr_insert(cur, "SYNC_FLAG", sf.FLAG_COLUMNS, ("TARGET_TABLE", "DATA_DATE"), rows)
    assert [n for _, n in cur.calls] == [500, 500, 201]
    assert cur.calls[0][0].startswith("INSERT INTO default_catalog.`")


def test_the_flags_live_apart_from_the_singlestore_platforms():
    from app.core.config import settings

    # Same GOVDB account, same target names: one table would mix both.
    assert settings.SYNC_FLAG_ORACLE_TABLE == "TBL_SYNC_FLAG_SR"
    assert settings.SYNC_FLAG_HIST_ORACLE_TABLE == "TBL_SYNC_FLAG_SR_HIST"
    assert sf._sr_db() == (settings.SYNC_FLAG_DATABASE or settings.LAKE_INGEST_NAMESPACE)


def test_the_tables_hold_every_column_the_writer_sends():
    sr = "\n".join(sf.starrocks_ddl())
    ora = "\n".join(sf.oracle_ddl())
    for column in set(sf.HIST_COLUMNS) | set(sf.FLAG_COLUMNS):
        assert f"`{column}`" in sr, column
        assert f"  {column} " in ora, column
    # Primary-key tables: an INSERT of a stored key replaces its row.
    assert sr.count("PRIMARY KEY (") == 2 and "IF NOT EXISTS default_catalog.`" in sr


@pytest.mark.asyncio
async def test_flags_never_fail_a_load(monkeypatch):
    monkeypatch.setattr(sf.asyncpg, "connect", AsyncMock(side_effect=OSError("pg down")))
    result = await sf.sync_runs([RUN])
    assert "pg down" in result["error"]


@pytest.mark.asyncio
async def test_a_write_that_fails_on_one_store_still_writes_the_other(monkeypatch):
    monkeypatch.setattr(sf.settings, "SYNC_FLAG_ORACLE_ENABLED", True)  # the optional Oracle copy
    calls = []
    monkeypatch.setattr(sf, "write_starrocks", lambda *a: calls.append("sr") or [])

    def oracle_down(*a):
        raise ConnectionError("DB61 down")

    monkeypatch.setattr(sf, "write_oracle", oracle_down)
    monkeypatch.setattr(sf, "_oracle_params", AsyncMock(return_value={"host": "h"}))
    result = await sf._publish(object(), [_hist_row()], [])
    assert calls == ["sr"] and result["starrocks"] == "ok" and "DB61 down" in result["oracle"]



def test_the_run_id_column_holds_a_manual_hrm_run_id():
    # hrm:<pipeline>:<request>, 77 characters: it failed every sync of the
    # SingleStore platform for a day.
    run_id = "hrm:ffb3b8a8-cc76-47c6-898b-197204dd5dea:70ffb949-1d46-4154-9b0f-be4a3174cf6f"
    assert len(run_id) == 77
    assert "`DAGSTER_RUN_ID` VARCHAR(128)" in "\n".join(sf.starrocks_ddl())
    assert "  DAGSTER_RUN_ID VARCHAR2(128)" in "\n".join(sf.oracle_ddl())


class _RefusingLoad:
    """Refuses, as StarRocks does, a load holding any row whose first value is ``bad``."""

    def __init__(self):
        self.loads, self.written = 0, []

    def executemany(self, sql, rows):
        import pymysql

        self.loads += 1
        if any(r[0] == "bad" for r in rows):
            raise pymysql.err.ProgrammingError(1064, "Insert has filtered data, txn_id = 1")
        self.written += rows


def test_a_row_the_table_refuses_costs_only_that_row_in_a_few_loads():
    cur = _RefusingLoad()
    rows = [{"RUN_ID": f"r{i}", "T": "A"} for i in range(500)]
    rows[137]["RUN_ID"] = "bad"
    rejected = sf._sr_insert(cur, "SYNC_FLAG_HIST", ("RUN_ID", "T"), ("T", "RUN_ID"), rows)
    assert len(cur.written) == 499 and ("bad", "A") not in cur.written
    assert len(rejected) == 1 and rejected[0][0] is rows[137]
    assert rejected[0][1].startswith("A@bad: ") and "filtered data" in rejected[0][1]
    assert cur.loads <= 2 * 9 + 1  # halving, not a load per row


def test_a_store_that_cannot_be_reached_is_not_retried_in_halves():
    import pymysql

    class _Down:
        loads = 0

        def executemany(self, sql, rows):
            self.loads += 1
            raise pymysql.err.OperationalError(2013, "Lost connection to MySQL server during query")

    cur = _Down()
    with pytest.raises(pymysql.err.OperationalError):
        sf._sr_insert(cur, "SYNC_FLAG", ("RUN_ID",), ("RUN_ID",), [{"RUN_ID": "r"}] * 500)
    assert cur.loads == 1


def test_a_scheduled_time_that_has_come_is_not_rewritten_by_a_later_cron():
    passed, ahead, now = datetime(2026, 10, 26, 14, 30), datetime(2026, 10, 28, 9, 30), datetime(2026, 10, 27, 15, 0)

    class _Cur(_NewestCursor):
        def fetchall(self):
            return [("LARGE", DAY, now - timedelta(hours=1), passed), ("SEED", DAY, now - timedelta(hours=1), ahead)]

    rows = [{"TARGET_TABLE": t, "DATA_DATE": DAY, "UPDATED_AT": now, "EXPECTED_START": datetime(2026, 10, 26, 8)}
            for t in ("LARGE", "SEED", "NEW")]
    cur = _Cur({})
    kept = sf._sr_newest(cur, "SYNC_FLAG", ("TARGET_TABLE", "DATA_DATE"), rows, settled=sf.SETTLED_ONCE_PASSED)
    assert [r["EXPECTED_START"] for r in kept] == [passed, datetime(2026, 10, 26, 8), datetime(2026, 10, 26, 8)]
    assert ", `EXPECTED_START` FROM" in cur.sql[0]
    ora = sf._ora_merge_sql("TBL_SYNC_FLAG_SR", sf.FLAG_COLUMNS, ("TARGET_TABLE", "DATA_DATE"),
                            settled=sf.SETTLED_ONCE_PASSED)
    assert ("t.EXPECTED_START = CASE WHEN t.EXPECTED_START IS NULL OR t.EXPECTED_START > s.UPDATED_AT "
            "THEN s.EXPECTED_START ELSE t.EXPECTED_START END") in ora

def test_oracle_sets_aside_the_rows_it_refuses():
    class _BatchError:
        offset, message = 1, 'ORA-12899: value too large for column "DAGSTER_RUN_ID"'

    class _Cursor:
        def setinputsizes(self, *types):
            self.types = types

        def executemany(self, sql, rows, batcherrors=False):
            assert batcherrors
            self.rows = rows

        def getbatcherrors(self):
            return [_BatchError()]

    rows = [{"RUN_ID": "ok", "T": "A"}, {"RUN_ID": "bad", "T": "B"}]
    assert sf._ora_write(_Cursor(), "MERGE", ("RUN_ID", "T"), ("T", "RUN_ID"), rows) == [
        (rows[1], 'B@bad: ORA-12899: value too large for column "DAGSTER_RUN_ID"')
    ]


def test_oracle_keeps_the_fraction_of_a_second():
    import oracledb

    class _Cursor:
        def setinputsizes(self, *types):
            self.types = types

        def executemany(self, sql, rows, batcherrors=False):
            pass

        def getbatcherrors(self):
            return []

    cur = _Cursor()
    sf._ora_write(cur, "MERGE", sf.FLAG_COLUMNS, ("TARGET_TABLE", "DATA_DATE"),
                  [{c: None for c in sf.FLAG_COLUMNS}])
    types = dict(zip(sf.FLAG_COLUMNS, cur.types))
    assert types["LAST_END_TIME"] is oracledb.DB_TYPE_TIMESTAMP and types["UPDATED_AT"] is oracledb.DB_TYPE_TIMESTAMP
    # DATE columns on DB61 stay dates: the MERGE matches on DATA_DATE.
    assert types["DATA_DATE"] is None and types["EXPECTED_START"] is None


@pytest.mark.asyncio
async def test_rows_a_store_refused_are_reported_not_ok(monkeypatch):
    monkeypatch.setattr(sf.settings, "SYNC_FLAG_ORACLE_ENABLED", True)  # the optional Oracle copy
    row = _hist_row()
    monkeypatch.setattr(sf, "write_starrocks", lambda h, f, progress: [(row, "HRM_PUBLIC_HR_JOB@r1: Data too long")])
    monkeypatch.setattr(sf, "write_oracle", lambda p, h, f, progress: [])
    monkeypatch.setattr(sf, "_oracle_params", AsyncMock(return_value={"host": "h"}))
    result = await sf._publish(object(), [row], [])
    assert result["starrocks"] == "rejected 1: HRM_PUBLIC_HR_JOB@r1: Data too long"
    assert result["oracle"] == "ok"


def _snapshot_run(status="success", items=None):
    return _run(
        run_status=status, run_started_at=_utc(16, 0, 1), run_finished_at=_utc(16, 14, 6),
        pipeline_name="HRM Snapshot SSH", source_system="HRM",
        metadata={"source_code": "HRM", "target_database": "raw_daily", "table_reconciliation": items or [
            {"table": "child_department", "matched": True, "raw_rows": 15752, "source_rows": 15752,
             "current_rows": 15752, "history_rows": 15752},
            {"table": "employee", "matched": False, "raw_rows": 100, "source_rows": 100, "current_rows": 99},
        ]},
    )


def test_a_snapshot_run_flags_each_current_table():
    """HRM loads its own tables and keeps their counts in the run, not in table runs."""
    attempts = {a.values["TARGET_TABLE"]: a.values for a in sf._snapshot_attempts(_snapshot_run(), DAY)}
    ok = attempts["HRM_PUBLIC_CHILD_DEPARTMENT"]
    assert (ok["STATUS"], ok["FLAG_DONE"], ok["COUNT_MATCH"]) == ("SUCCESS", 1, 1)
    assert (ok["SOURCE_COUNT"], ok["LOADED_COUNT"], ok["TARGET_COUNT"]) == (15752, 15752, 15752)
    assert ok["LOAD_METHOD"] == "SNAPSHOT" and ok["TARGET_DB"] == "raw_daily"
    assert ok["START_TIME"] == datetime(2026, 10, 8, 23, 0, 1)
    bad = attempts["HRM_PUBLIC_EMPLOYEE"]
    assert (bad["STATUS"], bad["FLAG_DONE"], bad["COUNT_MATCH"]) == ("FAILED", 0, 0)
    assert bad["DIFF_COUNT"] == -1 and "không khớp" in bad["ERROR_MESSAGE"]


def _people_run(status, selected):
    return _run(
        run_status=status, run_started_at=_utc(16, 0, 1), run_finished_at=_utc(16, 14, 6),
        pipeline_name="People snapshot", source_system="PEOPLE",
        run_error="1 file lỗi — team: out of memory",
        metadata={"source_code": "PEOPLE", "target_database": "raw_daily", "selected_tables": selected,
                  "table_reconciliation": [
                      {"table": "department", "matched": True, "source_rows": 10, "current_rows": 10},
                      {"table": "employee", "matched": True, "source_rows": 20, "current_rows": 20},
                  ]},
    )


def test_a_failed_snapshot_owes_its_unloaded_files_a_failed_attempt():
    """One file of a snapshot failed out of memory; its table had no attempt
    at all, so its history never showed the failure."""
    run = _people_run("failed", ["department", "employee", "team"])
    attempts = {a.values["TARGET_TABLE"]: a.values for a in sf._snapshot_attempts(run, DAY)}
    lost = attempts["PEOPLE_PUBLIC_TEAM"]
    assert (lost["STATUS"], lost["FLAG_DONE"], lost["SOURCE_COUNT"]) == ("FAILED", 0, None)
    assert "out of memory" in lost["ERROR_MESSAGE"]
    assert len(attempts) == 3
    # A successful run owes nothing for files it did not reconcile.
    ok = _people_run("success", ["department", "employee", "team"])
    assert len(sf._snapshot_attempts(ok, DAY)) == 2


def test_the_snapshot_table_list_prefers_the_files_found():
    assert sf._snapshot_tables({"selected_tables": ["a", "b", "a"], "table_reconciliation": [{"table": "a"}]}) == ["a", "b"]
    assert sf._snapshot_tables({"selected_tables": [], "table_reconciliation": [{"table": "x"}, {"bad": 1}]}) == ["x"]
    assert sf._snapshot_tables({}) == []


@pytest.mark.asyncio
async def test_a_retry_of_some_files_does_not_shrink_the_snapshot_table_list():
    """A retry of one file listed only that file, and the flags of every other
    table of the snapshot were pruned. The list comes from a whole-snapshot run."""
    import inspect

    source = inspect.getsource(sf._scheduled)
    assert "'selected_files'" in source and "jsonb_array_length" in source
    snapshot = {
        "name": "PEOPLE_DAILY_SNAPSHOT", "source_system": "PEOPLE", "pipeline_created_at": _vn(1, 9),
        "snapshot_config": json.dumps({"kind": "snapshot_ssh", "operating_mode": "direct",
                                       "expected_windows": ["1200", "2300"], "source_code": "PEOPLE"}),
        "last_meta": json.dumps({"run_scope": "all_files", "selected_tables": ["a", "b", "c"],
                                 "table_reconciliation": [{"table": "a"}, {"table": "b"}]}),
    }
    out = await sf._scheduled(_SchedConn([], snapshots=[snapshot]), [date(2026, 10, 19)])
    assert {key[0] for key in out} == {"PEOPLE_PUBLIC_A", "PEOPLE_PUBLIC_B", "PEOPLE_PUBLIC_C"}


def test_a_running_snapshot_has_no_end_yet():
    attempts = sf._snapshot_attempts(_snapshot_run(status="running"), DAY)
    assert {a.values["STATUS"] for a in attempts} == {"RUNNING"}
    assert all(a.values["END_TIME"] is None and a.values["FLAG_DONE"] == 0 for a in attempts)


# ─── DONE only once published ───────────────────────────────────────────────

def test_a_loaded_branch_still_being_verified_is_not_done():
    """The table run says success the moment its load lands; the branch is
    still being counted and fast-forwarded."""
    a = sf._build_attempt(_tr(), _run(run_status="running"), DAY, _intent(None, phase="pending"))
    v = a.values
    assert v["STATUS"] == "PUBLISHING" and v["FLAG_DONE"] == 0
    assert v["PUBLISH_TIME"] is None and v["END_TIME"] is None and v["TARGET_COUNT"] is None


def test_a_branch_that_moved_main_is_published_before_its_refs_are_tidied():
    a = sf._build_attempt(_tr(), _run(run_status="running"), DAY, _intent(100, phase="published"))
    v = a.values
    assert v["STATUS"] == "SUCCESS" and v["FLAG_DONE"] == 1
    assert v["PUBLISH_TIME"] == datetime(2026, 10, 9, 4, 15, 50)  # its last update


def test_a_branch_never_published_by_a_run_that_ended_failed_it():
    """A publish refused (or a worker dead) between the load and the publish."""
    a = sf._build_attempt(_tr(), _run(run_status="partial_success"), DAY, _intent(None, phase="abandoned"))
    v = a.values
    assert v["STATUS"] == "FAILED" and v["FLAG_DONE"] == 0
    assert "publish" in v["ERROR_MESSAGE"]


def test_a_first_load_written_straight_into_main_is_done_when_its_counts_agree():
    for intents in ({}, _intent(None, phase="abandoned", direct=True)):
        v = sf._build_attempt(_tr(), _run(run_status="running"), DAY, intents).values
        assert v["STATUS"] == "SUCCESS" and v["FLAG_DONE"] == 1 and v["COUNT_MATCH"] == 1
        assert v["TARGET_COUNT"] == 100 and v["LOAD_METHOD"] == "ICEBERG"


def test_a_source_sets_first_load_counts_once_certified():
    table = "BILLING_CCS_ALL_HOADON_TONGHOP"
    tr = _tr(sink_table=table, rows_read=7135933, rows_written=7135933)
    certified = _intent(7135933, table=table, kind="source_set_first")
    v = sf._build_attempt(tr, _run(), DAY, certified).values
    assert v["FLAG_DONE"] == 1 and v["TARGET_COUNT"] == 7135933 and v["LOAD_METHOD"] == "ICEBERG"
    pending = _intent(None, table=table, kind="source_set_first", phase="pending")
    assert sf._build_attempt(tr, _run(run_status="running"), DAY, pending).values["STATUS"] == "PUBLISHING"
    # 22/10: the source counter of a four-reader first load saw one reader.
    v = sf._build_attempt({**tr, "rows_read": 1784813}, _run(), DAY, certified).values
    assert v["COUNT_MATCH"] == 0 and v["FLAG_DONE"] == 0


def test_a_table_its_ended_run_never_started_is_not_left_queued():
    """21/10: BI_MONTHLY_INCREMENTAL's readiness check timed out; its tables
    stayed `pending` and their flags waited on them as QUEUED."""
    error = "Readiness timeout sau 603s — check bea31ac3 chưa pass."
    ended = _utc(23, 10)
    tr = _tr(status="pending", started_at=None, finished_at=None, rows_read=0, rows_written=0)
    v = sf._build_attempt(tr, _run(run_status="failed", run_error=error, run_finished_at=ended), DAY, {}).values
    assert (v["STATUS"], v["FLAG_DONE"], v["ERROR_MESSAGE"]) == ("FAILED", 0, error)
    assert v["END_TIME"] == datetime(2026, 10, 9, 6, 10)
    v = sf._build_attempt(tr, _run(run_status="canceled", run_finished_at=ended), DAY, {}).values
    assert v["STATUS"] == "CANCELED" and v["ERROR_MESSAGE"]
    # Waiting for the source's readers is a run still to come.
    v = sf._build_attempt(tr, _run(run_status="waiting_source"), DAY, {}).values
    assert v["STATUS"] == "QUEUED" and v["ERROR_MESSAGE"] is None


def test_counts_nobody_measured_never_make_a_table_done():
    v = sf._build_attempt(
        _tr(rows_read=None, rows_written=None), _run(run_status="running"), DAY, {},
    ).values
    assert v["COUNT_MATCH"] is None and v["FLAG_DONE"] == 0


def test_a_snapshot_table_without_a_count_check_is_not_done():
    items = [{"table": "child_department", "raw_rows": 1, "source_rows": 1, "current_rows": 1}]
    v = sf._snapshot_attempts(_snapshot_run(items=items), DAY)[0].values
    assert v["COUNT_MATCH"] is None and v["FLAG_DONE"] == 0


# ─── a reload of history is not the day's load ──────────────────────────────

_T1 = "{{ to_yyyymmdd(run_date_offset(days=-1)) }}"


def _sliced(**kw):
    return _tr(sink_table="BI_T", sync_mode="incremental", watermark_column="DAY_KEY",
               watermark_initial=_T1, watermark_value_kind="yyyymmdd", rows_read=5, rows_written=5, **kw)


def _reload_meta(lo, hi=None):
    return {"trigger_request": {"backfill_tables": [
        {"table_id": "pt-1", "backfill_from": lo, "backfill_to": hi or lo}]}}


def test_a_reload_of_an_old_slice_does_not_complete_the_days_flag():
    meta = _reload_meta("20260901")
    a = sf._build_attempt(_sliced(), _run(metadata=meta, triggered_by="manual",
                                          run_status="success"), DAY, {}, meta)
    assert a.values["FLAG_DONE"] == 1 and a.values["LOAD_TYPE"] == "BACKFILL"  # in HIST
    assert a.fulfils is False
    flag = sf.build_flag(("BI_T", DAY), [a], {"EXPECTED_START": datetime(2026, 10, 9, 4)})
    assert flag["FLAG_DONE"] == 0 and flag["STATUS"] == "PENDING" and flag["ATTEMPTS"] == 0
    assert sf.build_flag(("BI_T", DAY), [a], None) is None


def test_a_reload_that_covers_the_days_slice_stands_in_for_it():
    meta = _reload_meta("20261001", "20261008")  # 09/10 at T-1 is 20261008
    a = sf._build_attempt(_sliced(), _run(metadata=meta, triggered_by="manual",
                                          run_status="success"), DAY, {}, meta)
    assert a.fulfils is True
    assert sf.build_flag(("BI_T", DAY), [a], None)["FLAG_DONE"] == 1


def test_a_retry_of_the_days_run_keeps_counting_for_the_day():
    """An auto retry pins its parent's slice: a range on the child, the day's
    regular load at the root."""
    child_meta = _reload_meta("20261008")
    a = sf._build_attempt(
        _sliced(), _run(metadata=child_meta, triggered_by="auto_retry", run_status="success",
                        parent_run_id="root"),
        DAY, {}, {"trigger_request": {"triggered_by": "schedule"}},
    )
    assert a.fulfils is True


def _reload_on(day, lo, hi=None, cron="0 8 * * *"):
    meta = _reload_meta(lo, hi)
    run = _run(metadata=meta, triggered_by="manual", run_status="success", pipeline_cron=cron)
    return sf._build_attempt(_sliced(), run, day, {}, meta)


def test_a_reload_by_hand_repairs_the_failed_day_whose_slice_it_loaded():
    # LARGE 25/10/2026: the 24/10 slice failed its wait, reloaded by hand on 26/10.
    a = _reload_on(date(2026, 10, 26), "20261024")
    assert a.fulfils is False and a.stands_in == [date(2026, 10, 25)]
    own, copy = sf._with_stand_ins(a)
    assert copy.key == ("BI_T", date(2026, 10, 25)) and copy.fulfils and copy.hist
    assert not own.hist
    failed = _attempt("FAILED", 0, "scheduled", 8)
    failed.values.update(TARGET_TABLE="BI_T", DATA_DATE=date(2026, 10, 25))
    day = ("BI_T", date(2026, 10, 25))
    hist, flags = sf._owed_rows({day}, {day: [failed, copy]}, {day: {"EXPECTED_START": datetime(2026, 10, 25, 14, 30)}})
    assert (flags[0]["FLAG_DONE"], flags[0]["ATTEMPTS"], flags[0]["DONE_RUN_ID"]) == (1, 2, RUN)
    assert [(h["RUN_ID"], h["DATA_DATE"], h["ATTEMPT"]) for h in hist] == [
        ("scheduled", date(2026, 10, 25), 1), (RUN, date(2026, 10, 25), 2)]


def test_a_reload_of_two_slices_completes_both_days_and_is_traced_once():
    a = _reload_on(date(2026, 10, 27), "20261024", "20261025")
    assert a.stands_in == [date(2026, 10, 25), date(2026, 10, 26)]
    copies = sf._with_stand_ins(a)[1:]
    keys = {c.key: [c] for c in copies}
    hist, flags = sf._owed_rows(set(keys), keys, {k: {} for k in keys})
    assert sorted((f["DATA_DATE"], f["FLAG_DONE"]) for f in flags) == [
        (date(2026, 10, 25), 1), (date(2026, 10, 26), 1)]
    # SYNC_FLAG_HIST holds one row per run and table: under the first day.
    assert [h["DATA_DATE"] for h in hist] == [date(2026, 10, 25)]


def test_a_reload_that_also_loads_its_own_day_is_traced_under_it():
    a = _reload_on(date(2026, 10, 27), "20261025", "20261026")
    assert a.fulfils and a.hist and a.stands_in == [date(2026, 10, 26)]
    assert [c.hist for c in sf._with_stand_ins(a)] == [True, False]


@pytest.mark.parametrize("meta, expected", [
    ({"scheduled_occurrence": "2026-10-27T03:30:00+00:00"}, date(2026, 10, 27)),
    ({"scheduled_readiness": {"occurrence": "2026-10-25T17:30:00+00:00"}}, date(2026, 10, 26)),
    ({"trigger_request": {"triggered_by": "reconcile", "reason":
      "đối soát dữ liệu (lần 2): 3 bảng chưa có dữ liệu của lần chạy 2026-10-25T14:30"}}, date(2026, 10, 25)),
    ({"trigger_request": {"triggered_by": "manual", "reason": "lần chạy 2026-10-25T14:30"}}, None),
    ({}, None),
])
def test_the_day_of_the_occurrence_a_run_loads(meta, expected):
    assert sf._occurrence_day(meta) == expected


@pytest.mark.asyncio
async def test_a_rerun_after_midnight_counts_for_the_day_of_its_occurrence():
    held = {"trigger_request": {"triggered_by": "reconcile",
                                "reason": "đối soát dữ liệu (lần 2): 3 bảng chưa có dữ liệu của lần chạy 2026-10-25T14:30"}}

    class _Pg:
        async def fetch(self, sql, ids):
            return []

    run = _run(created_at=datetime(2026, 10, 25, 17, 36, tzinfo=timezone.utc), metadata=held)
    chains = await sf._chains(_Pg(), {RUN: run})
    assert chains[RUN][0] == date(2026, 10, 25)


def test_a_reload_stands_in_only_for_days_its_schedule_runs():
    a = _reload_on(date(2026, 10, 27), "20261021", "20261025", cron="0 19 5,24 * *")
    assert a.stands_in == [date(2026, 10, 24)]


def test_a_reload_older_than_a_week_stays_history():
    a = _reload_on(date(2026, 10, 27), "20261018")
    assert a.fulfils is False and a.stands_in == [] and sf._with_stand_ins(a) == [a]


def test_a_regular_load_never_stands_in_for_another_day():
    run = _run(metadata={"ingest_windows": {"BI_T": {"lo": "20261020", "hi": "20261026"}}},
               run_status="success", pipeline_cron="0 8 * * *")
    a = sf._build_attempt(_sliced(), run, date(2026, 10, 27), {})
    assert a.fulfils is True and a.stands_in == [] and a.hist


def test_a_reload_of_a_cursor_table_never_stands_in_for_its_day():
    meta = _reload_meta("2026-10-01 00:00:00", "2026-10-09 00:00:00")
    a = sf._build_attempt(
        _tr(sink_table="C", sync_mode="incremental", watermark_column="UPDATED_AT",
            watermark_initial=None),
        _run(metadata=meta, run_status="success"), DAY, {}, meta,
    )
    assert a.fulfils is False


# ─── a late retry still counts for its day ─────────────────────────────────

@pytest.mark.asyncio
async def test_a_retry_days_later_is_found_when_the_day_is_rebuilt(db_session, admin_user):
    import asyncpg

    from app.core.config import settings
    from app.models.connection import Connection
    from app.models.pipeline import Pipeline
    from app.models.pipeline_run import PipelineRun
    from app.models.pipeline_table import PipelineTableRun

    conn = Connection(name="sf", slug="sf", db_type="oracle", host="h", port=1, database_name="d",
                      username="u", roles=["source"])
    db_session.add(conn)
    await db_session.flush()
    pipe = Pipeline(name="sf", source_connection_id=conn.id, source_table="LATE_T",
                    sink_table="LATE_T", status="active", created_by=admin_user.id,
                    pipeline_type="batch")
    db_session.add(pipe)
    await db_session.flush()
    root = PipelineRun(pipeline_id=pipe.id, run_number=1, status="failed", triggered_by="schedule",
                       created_at=_utc(21))  # 09/10 04:00 VN
    db_session.add(root)
    await db_session.flush()
    child = PipelineRun(pipeline_id=pipe.id, run_number=2, status="success",
                        triggered_by="manual", parent_run_id=root.id,
                        created_at=datetime(2026, 10, 13, 2, tzinfo=timezone.utc))
    db_session.add(child)
    await db_session.flush()
    for run, status in ((root, "failed"), (child, "success")):
        db_session.add(PipelineTableRun(
            run_id=run.id, sink_table="LATE_T", source_table="LATE_T", ordinal=0, status=status,
            rows_read=7, rows_written=7,
        ))
    await db_session.commit()

    pg = await asyncpg.connect(settings.DATABASE_URL.replace("postgresql+asyncpg://", "postgresql://", 1))
    try:
        grouped = await sf._attempts_for_days(pg, {("LATE_T", DAY)})
    finally:
        await pg.close()

    attempts = grouped[("LATE_T", DAY)]
    assert {a.values["RUN_ID"] for a in attempts} == {str(root.id), str(child.id)}
    flag = sf.build_flag(("LATE_T", DAY), attempts, None)
    assert flag["FLAG_DONE"] == 1 and flag["DONE_RUN_ID"] == str(child.id)


# ─── seeds that no schedule owes ────────────────────────────────────────────

class _SchedConn:
    def __init__(self, rows, snapshots=(), revisions=()):
        self.rows, self.snapshots, self.revisions = rows, list(snapshots), list(revisions)

    async def fetch(self, sql, *args):
        if "pipeline_revisions" in sql:
            return self.revisions
        return self.rows if "pipeline_tables" in sql else self.snapshots


def _vn(d, h, m=0):
    return datetime(2026, 10, d, h - 7, m, tzinfo=timezone.utc) if h >= 7 else \
        datetime(2026, 10, d - 1, h + 17, m, tzinfo=timezone.utc)


def _sched_row(**kw):
    row = {
        "name": "BI_DAILY_FULLLOAD", "cron_expression": "30 2 * * *", "pipeline_sync_mode": "full_load",
        "sink_database": "raw_daily", "source_system": "BI", "source_schema": "OCDM_STAGE",
        "source_table": "DWB_DD_CHIPHI", "sink_table": "BI_OCDM_STAGE_DWB_DD_CHIPHI", "sync_mode": None,
        "pipeline_created_at": _vn(1, 9), "table_created_at": _vn(1, 9),
    }
    row.update(kw)
    return row


@pytest.mark.asyncio
async def test_a_pipeline_created_after_its_slot_owes_nothing_that_day():
    conn = _SchedConn([_sched_row(pipeline_created_at=_vn(19, 10, 38), table_created_at=_vn(19, 10, 38))])
    out = await sf._scheduled(conn, [date(2026, 10, 19), date(2026, 10, 20)])
    assert ("BI_OCDM_STAGE_DWB_DD_CHIPHI", date(2026, 10, 19)) not in out
    assert out[("BI_OCDM_STAGE_DWB_DD_CHIPHI", date(2026, 10, 20))]["EXPECTED_START"] == datetime(2026, 10, 20, 2, 30)


@pytest.mark.asyncio
async def test_a_table_added_after_the_run_owes_nothing_that_day():
    conn = _SchedConn([_sched_row(table_created_at=_vn(19, 10, 38))])
    out = await sf._scheduled(conn, [date(2026, 10, 19), date(2026, 10, 20)])
    assert set(out) == {("BI_OCDM_STAGE_DWB_DD_CHIPHI", date(2026, 10, 20))}


@pytest.mark.asyncio
async def test_a_source_set_is_seeded_on_its_first_evening_of_the_month_only():
    row = _sched_row(cron_expression="0 20 3-9 * *", is_source_set=True)
    out = await sf._scheduled(_SchedConn([row]), [date(2026, 10, 3), date(2026, 10, 4)])
    assert set(out) == {("BI_OCDM_STAGE_DWB_DD_CHIPHI", date(2026, 10, 3))}
    out = await sf._scheduled(_SchedConn([{**row, "is_source_set": False}]), [date(2026, 10, 3), date(2026, 10, 4)])
    assert len(out) == 2


def test_a_late_source_set_load_completes_the_month_s_seeded_flag():
    cron = "0 20 3-9 * *"
    assert sf._source_set_flag_day(cron, date(2026, 11, 3)) == date(2026, 11, 3)
    assert sf._source_set_flag_day(cron, date(2026, 11, 6)) == date(2026, 11, 3)
    assert sf._source_set_flag_day(cron, date(2026, 10, 22)) == date(2026, 10, 22)


@pytest.mark.asyncio
async def test_collect_attempts_files_a_source_set_load_under_its_seed_day():
    run = _run(created_at=datetime(2026, 11, 5, 13, 0, tzinfo=timezone.utc), pipeline_cron="0 20 3-9 * *",
               pipeline_name="BILLING_MONTHLY_TONGHOP", pipeline_sync_mode="incremental", run_status="success")
    tr = _tr(sink_table="BILLING_CCS_ALL_HOADON_TONGHOP", sync_mode="incremental", is_source_set=True,
             watermark_initial=None, watermark_value_kind=None)

    class _Conn:
        async def fetch(self, sql, *args):
            if "FROM pipeline_table_runs tr" in sql:
                return [tr]
            if "batch_publish_intents" in sql:
                return []
            return [run]

    attempts = await sf.collect_attempts(_Conn(), [RUN])
    assert [a.key for a in attempts] == [("BILLING_CCS_ALL_HOADON_TONGHOP", date(2026, 11, 3))]


class _DeleteCursor:
    def __init__(self):
        self.sql, self.params = [], []

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, sql, params=None):
        self.sql.append(sql)
        if params is not None:
            self.params.append(list(params))

    def executemany(self, sql, rows):
        self.sql.append(sql)
        self.params += [list(r) for r in rows]


class _DeleteConn:
    def __init__(self, cursor):
        self._cursor = cursor
        self.call_timeout = None

    def cursor(self):
        return self._cursor

    def commit(self):
        pass

    def close(self):
        pass


def test_a_seed_is_deleted_only_if_nothing_ran_for_it(monkeypatch):
    day = date(2026, 10, 20)
    cur = _DeleteCursor()
    monkeypatch.setattr(sf, "_sr_connect", lambda read_timeout=60: _DeleteConn(cur))
    sf.drop_seeds_starrocks([("BI_OCDM_STAGE_DWB_DATA_HRM_KENHNGOAI", day), ("BI_X", day)])
    # One DELETE per day: each statement is a load transaction.
    assert cur.params == [[day, "BI_OCDM_STAGE_DWB_DATA_HRM_KENHNGOAI", "BI_X"]]
    # A run that starts the table in between keeps its row.
    assert all("`STATUS` = 'PENDING' AND `ATTEMPTS` = 0" in q for q in cur.sql if q.startswith("DELETE"))


def test_oracle_deletes_the_same_seeds(monkeypatch):
    cur = _DeleteCursor()
    monkeypatch.setattr(sf, "_ora_connect", lambda params: _DeleteConn(cur))
    sf.drop_seeds_oracle({}, [("GONE", date(2026, 10, 20))])
    assert cur.params == [["GONE", datetime(2026, 10, 20)]]
    assert all("STATUS = 'PENDING' AND ATTEMPTS = 0" in q for q in cur.sql)


@pytest.mark.asyncio
async def test_the_worker_prunes_today_and_tomorrow_against_what_is_owed(monkeypatch):
    today = datetime.now(sf._tz()).date()
    tomorrow = today + timedelta(days=1)

    class _Pg:
        async def fetch(self, *a):
            return []

        async def close(self):
            pass

    seen = {}

    async def publish(conn, hist, flags, prune=None, redis=None):
        seen["prune"] = prune
        return {}

    monkeypatch.setattr(sf.asyncpg, "connect", AsyncMock(return_value=_Pg()))
    monkeypatch.setattr(sf, "collect_attempts", AsyncMock(return_value=[]))
    monkeypatch.setattr(sf, "_scheduled", AsyncMock(return_value={
        ("A", today): {"EXPECTED_START": datetime.combine(today, datetime.min.time())},
    }))
    monkeypatch.setattr(sf, "_attempts_for_days", AsyncMock(return_value={}))
    monkeypatch.setattr(sf, "_publish", publish)
    await sf.maintain(redis=object())
    assert seen["prune"] == {today: {"A"}, tomorrow: set()}


# ─── only what the automatic loads owe (user, 22/10/2026) ──────────────────

def test_only_the_table_days_a_schedule_owes_get_rows():
    """A trial table, a table loaded by hand only, a reload of history: run
    history, not flags."""
    owed, by_hand = ("T", DAY), ("ZZ_TEST_T", DAY)
    scheduled_run = _attempt("FAILED", 0, "r1", 4)
    history_reload = _attempt("SUCCESS", 1, "r2", 6)
    history_reload.fulfils = False
    rerun = _attempt("SUCCESS", 1, "r3", 9, publish=datetime(2026, 10, 9, 9, 20))
    trial = _attempt("SUCCESS", 1, "r4", 10)
    trial.values["TARGET_TABLE"] = "ZZ_TEST_T"
    grouped = {owed: [scheduled_run, history_reload, rerun], by_hand: [trial]}
    hist, flags = sf._owed_rows({owed, by_hand}, grouped, {owed: {"EXPECTED_START": datetime(2026, 10, 9, 4)}})
    assert [(h["RUN_ID"], h["ATTEMPT"]) for h in hist] == [("r1", 1), ("r3", 2)]
    assert len(flags) == 1 and flags[0]["TARGET_TABLE"] == "T"
    # The day's rerun by hand completes it.
    assert (flags[0]["FLAG_DONE"], flags[0]["DONE_RUN_ID"], flags[0]["ATTEMPTS"]) == (1, "r3", 2)


@pytest.mark.asyncio
async def test_a_run_of_a_table_no_schedule_owes_writes_nothing(monkeypatch):
    class _Pg:
        async def close(self):
            pass

    trial = _attempt("SUCCESS", 1, "r4", 10)
    trial.values["TARGET_TABLE"] = "ZZ_TEST_T"
    publish = AsyncMock()
    monkeypatch.setattr(sf.asyncpg, "connect", AsyncMock(return_value=_Pg()))
    monkeypatch.setattr(sf, "collect_attempts", AsyncMock(return_value=[trial]))
    monkeypatch.setattr(sf, "_scheduled", AsyncMock(return_value={}))
    monkeypatch.setattr(sf, "_publish", publish)
    assert await sf.sync_runs(["r4"]) == {"hist": 0, "flags": 0}
    publish.assert_not_awaited()


# ─── 03/11/2026: a load that read nothing, a run refused before its tables ──

def test_a_load_that_read_nothing_is_empty_not_done():
    """DBTB_NHANVIEN_CS, period 10/2026 read on 02/11: the source had none of
    it yet (9 million rows the month before); its flag said DONE."""
    meta = {
        "ingest_windows": {"TTS_QLSCDV_XL_XULY": {"watermark_column": "KY_CUOC", "lo": "20261001", "hi": "20261001"}},
    }
    v = sf._build_attempt(_tr(rows_read=0, rows_written=0, sync_mode="incremental"),
                          _run(metadata=meta, run_status="success"), DAY, {}).values
    assert (v["STATUS"], v["FLAG_DONE"], v["COUNT_MATCH"]) == ("EMPTY", 0, 1)
    assert "0 dòng" in v["ERROR_MESSAGE"] and "20261001..20261001" in v["ERROR_MESSAGE"]
    assert v["PUBLISH_TIME"] is None
    flag = sf.build_flag(("TTS_QLSCDV_XL_XULY", DAY), [sf.Attempt(values=v, started=_utc(21))],
                         {"EXPECTED_START": datetime(2026, 10, 9, 4)})
    assert (flag["FLAG_DONE"], flag["STATUS"]) == (0, "EMPTY") and "0 dòng" in flag["LAST_ERROR"]


def test_an_empty_full_load_is_not_done_either():
    v = sf._build_attempt(_tr(rows_read=0, rows_written=0), _run(run_status="success"), DAY, _intent(0)).values
    assert (v["STATUS"], v["FLAG_DONE"]) == ("EMPTY", 0)


def test_an_empty_snapshot_table_is_not_done():
    items = [{"table": "employee", "matched": True, "raw_rows": 0, "source_rows": 0, "current_rows": 0}]
    v = sf._snapshot_attempts(_snapshot_run(items=items), DAY)[0].values
    assert (v["STATUS"], v["FLAG_DONE"]) == ("EMPTY", 0) and "0 dòng" in v["ERROR_MESSAGE"]


def _pt(ordinal, sink, **kw):
    row = {"id": f"pt-{ordinal}", "pipeline_id": "p-1", "ordinal": ordinal, "source_schema": "TINHCUOC",
           "source_table": sink, "sink_table": sink, "sync_mode": None, "watermark_column": None,
           "created_at": _utc(1), "is_source_set": False}
    row.update(kw)
    return row


GUARD = "Không xác nhận được schema Oracle trong thời gian an toàn; pipeline chưa chạy."


def test_a_run_refused_before_its_table_runs_is_an_attempt_of_each_table():
    """BSS_MONTHLY_FULLLOAD 01/11/2026: three runs refused by the schema
    guard before creating their table runs; the flags said nothing was tried."""
    run = _run(run_status="failed", run_error=GUARD, run_started_at=None,
               run_finished_at=_utc(21, 0, 8), retry_of_table_ordinals=None)
    tables = [_pt(0, "A_T"), _pt(1, "B_T", sync_mode="incremental", watermark_column="NGAY")]
    attempts = sf._unstarted_attempts(run, tables, DAY, {})
    assert [a.values["TARGET_TABLE"] for a in attempts] == ["A_T", "B_T"]
    v = attempts[1].values
    assert (v["STATUS"], v["FLAG_DONE"], v["ERROR_MESSAGE"]) == ("FAILED", 0, GUARD)
    assert (v["LOAD_TYPE"], v["WATERMARK_COLUMN"], v["DATA_DATE"]) == ("INCREMENTAL", "NGAY", DAY)
    assert v["START_TIME"] == datetime(2026, 10, 9, 4) and v["END_TIME"] == datetime(2026, 10, 9, 4, 0, 8)
    flag = sf.build_flag(("A_T", DAY), [attempts[0]] * 3, {"EXPECTED_START": datetime(2026, 10, 9, 4)})
    assert (flag["STATUS"], flag["ATTEMPTS"], flag["FLAG_DONE"], flag["LAST_ERROR"]) == ("FAILED", 3, 0, GUARD)


def test_an_unstarted_run_counts_only_for_the_tables_it_was_for():
    tables = [_pt(0, "A_T"), _pt(1, "B_T"), _pt(2, "LATE_T", created_at=_utc(22))]
    subset = _run(run_status="failed", metadata={"trigger_request": {"table_ordinals": [1]}})
    assert [a.values["TARGET_TABLE"] for a in sf._unstarted_attempts(subset, tables, DAY, {})] == ["B_T"]
    retry = _run(run_status="canceled", retry_of_table_ordinals=[0])
    got = sf._unstarted_attempts(retry, tables, DAY, {})
    assert [(a.values["TARGET_TABLE"], a.values["STATUS"]) for a in got] == [("A_T", "CANCELED")]
    gated = _run(run_status="failed", metadata={"scheduled_readiness": {"occurrence": "x", "table_ids": ["pt-0"]}})
    assert [a.values["TARGET_TABLE"] for a in sf._unstarted_attempts(gated, tables, DAY, {})] == ["A_T"]
    # A table added after the run was never part of it.
    whole = _run(run_status="failed")
    assert "LATE_T" not in {a.values["TARGET_TABLE"] for a in sf._unstarted_attempts(whole, tables, DAY, {})}
    # A reload of history refused early is no attempt of the day.
    reload = {"trigger_request": {"backfill_from": "20261001", "backfill_to": "20261002"}}
    assert sf._unstarted_attempts(whole, tables, DAY, reload) == []
    # Still queued or running: its table runs are on their way.
    assert sf._unstarted_attempts(_run(run_status="running"), tables, DAY, {}) == []


def test_an_unstarted_run_is_for_the_tables_its_ordinals_named_then():
    """BI_DAILY_INCREMENTAL_LARGE 04/11/2026 09:35: GEO (ordinal 1) left the
    pipeline and DNA_DAY became ordinal 1; six runs refused on GEO's source
    were then read as failed loads of DNA_DAY."""
    tables = [_pt(0, "PROD_SBRP"), _pt(1, "DNA_DAY", id="pt-dna"), _pt(2, "DNA_MTD")]
    before = {"tables": [{"ordinal": 0, "sink_table": "PROD_SBRP"}, {"ordinal": 1, "sink_table": "GEO"},
                         {"ordinal": 2, "sink_table": "DNA_DAY"}, {"ordinal": 3, "sink_table": "DNA_MTD"}]}
    after = {"tables": [{"ordinal": 0, "sink_table": "PROD_SBRP"}, {"ordinal": 1, "sink_table": "DNA_DAY"},
                        {"ordinal": 2, "sink_table": "DNA_MTD"}]}
    revisions = [{"created_at": _utc(1), "config": json.dumps(before)},
                 {"created_at": _utc(23), "config": after}]
    geo_only = _run(run_status="failed", run_error=GUARD, metadata={"trigger_request": {"table_ordinals": [1]}})
    assert sf._unstarted_attempts(geo_only, tables, DAY, {}, revisions) == []
    dna = _run(run_status="failed", run_error=GUARD, metadata={"trigger_request": {"table_ordinals": [2]}})
    assert [a.values["TARGET_TABLE"] for a in sf._unstarted_attempts(dna, tables, DAY, {}, revisions)] == ["DNA_DAY"]
    # A retry names its tables by id, which no renumbering moves.
    by_id = _run(run_status="failed", metadata={"trigger_request": {"table_ordinals": [1], "retry_table_ids": ["pt-dna"]}})
    assert [a.values["TARGET_TABLE"] for a in sf._unstarted_attempts(by_id, tables, DAY, {}, revisions)] == ["DNA_DAY"]
    gone = _run(run_status="failed", metadata={"trigger_request": {"table_ordinals": [1], "retry_table_ids": ["pt-geo"]}})
    assert sf._unstarted_attempts(gone, tables, DAY, {}, revisions) == []


async def test_a_run_refused_before_its_table_runs_is_found_for_the_day(db_session, admin_user):
    import asyncpg

    from app.core.config import settings
    from app.models.connection import Connection
    from app.models.pipeline import Pipeline
    from app.models.pipeline_run import PipelineRun
    from app.models.pipeline_table import PipelineTable

    conn = Connection(name="sf2", slug="sf2", db_type="oracle", host="h", port=1, database_name="d",
                      username="u", roles=["source"])
    db_session.add(conn)
    await db_session.flush()
    pipe = Pipeline(name="sf2", source_connection_id=conn.id, source_table="EARLY_T",
                    sink_table="EARLY_T", status="active", created_by=admin_user.id,
                    pipeline_type="batch", sync_mode="full_load")
    db_session.add(pipe)
    await db_session.flush()
    db_session.add(PipelineTable(pipeline_id=pipe.id, source_table="EARLY_T", sink_table="EARLY_T",
                                 ordinal=0, created_at=_utc(1)))
    refused = PipelineRun(pipeline_id=pipe.id, run_number=1, status="failed", triggered_by="reconcile",
                          error_message=GUARD, created_at=_utc(21), finished_at=_utc(21, 0, 8),
                          run_metadata={"scheduled_occurrence": "2026-10-08T21:00:00+00:00"})
    db_session.add(refused)
    await db_session.commit()

    pg = await asyncpg.connect(settings.DATABASE_URL.replace("postgresql+asyncpg://", "postgresql://", 1))
    try:
        grouped = await sf._attempts_for_days(pg, {("EARLY_T", DAY)})
    finally:
        await pg.close()
    attempts = grouped[("EARLY_T", DAY)]
    assert [(a.values["RUN_ID"], a.values["STATUS"], a.values["TRIGGER_TYPE"]) for a in attempts] == [
        (str(refused.id), "FAILED", "RECONCILE")]


def test_a_reload_whose_pipeline_table_was_replaced_is_still_a_reload():
    """DNA_MTD was dropped from BI_DAILY_INCREMENTAL_LARGE and added back on
    28/10/2026: its table runs lost their link, and the reload of 24/10 run by
    hand on 26/10 became that day's regular load."""
    meta = {
        "trigger_request": {"backfill_tables": [{"table_id": "pt-old", "backfill_from": "20261024",
                                                  "backfill_to": "20261024"}]},
        "config_snapshot": {"tables": [{"id": "pt-old", "sink_table": "TTS_QLSCDV_XL_XULY",
                                        "watermark_initial": "{{ to_yyyymmdd(run_date_offset(days=-1)) }}"}]},
    }
    tr = _tr(pipeline_table_id=None, sync_mode="incremental", watermark_initial=None, watermark_value_kind=None)
    run = _run(metadata=meta, run_status="success")
    assert sf._table_id(meta, tr) == "pt-old"
    assert sf._table_setting(meta, tr, "watermark_initial") == "{{ to_yyyymmdd(run_date_offset(days=-1)) }}"
    v = sf._build_attempt(tr, run, DAY, {}, meta).values
    assert v["LOAD_TYPE"] == "BACKFILL"


@pytest.mark.asyncio
async def test_a_day_is_owed_only_by_the_cron_in_force_when_its_time_came():
    """BI_DAILY_INCREMENTAL_LARGE: 14:30 became 08:00 at 09:21 on 26/10/2026 —
    neither time ran that day. A flag seeded by today's cron would wait forever."""
    row = _sched_row(pipeline_id="p-large", name="BI_DAILY_INCREMENTAL_LARGE", cron_expression="0 8 * * *",
                     pipeline_created_at=_vn(1, 9), table_created_at=_vn(1, 9))
    revisions = [
        {"pipeline_id": "p-large", "created_at": _vn(23, 8, 6), "config": {"schedule_type": "cron", "cron_expression": "30 14 * * *"}},
        {"pipeline_id": "p-large", "created_at": _vn(26, 9, 21), "config": {"schedule_type": "cron", "cron_expression": "30 14 * * *"}},
        {"pipeline_id": "p-large", "created_at": _vn(26, 9, 21), "config": {"schedule_type": "cron", "cron_expression": "0 8 * * *"}},
    ]
    out = await sf._scheduled(_SchedConn([row], revisions=revisions),
                              [date(2026, 10, 25), date(2026, 10, 26), date(2026, 10, 27)])
    table = row["sink_table"]
    assert out[(table, date(2026, 10, 25))]["EXPECTED_START"] == datetime(2026, 10, 25, 14, 30)
    assert (table, date(2026, 10, 26)) not in out
    assert out[(table, date(2026, 10, 27))]["EXPECTED_START"] == datetime(2026, 10, 27, 8, 0)


def test_a_day_the_cron_changed_before_its_old_time_runs_the_new_one():
    periods = sf._cron_periods([
        {"created_at": _vn(20, 9), "config": {"schedule_type": "cron", "cron_expression": "0 18 2,5,10 * *"}},
        {"created_at": _vn(28, 9, 19), "config": {"schedule_type": "cron", "cron_expression": "0 18 1,2,10 * *"}},
    ], "0 18 1,2,10 * *")
    assert sf._fire_in_force(periods, date(2026, 11, 1)) == datetime(2026, 11, 1, 18, 0)
    assert sf._fire_in_force(periods, date(2026, 10, 5)) == datetime(2026, 10, 5, 18, 0)
    assert sf._fire_in_force(periods, date(2026, 11, 5)) is None
    # Paused to manual, then back on a cron: the manual stretch owes nothing.
    periods = sf._cron_periods([
        {"created_at": _vn(20, 9), "config": {"schedule_type": "cron", "cron_expression": "0 4 * * *"}},
        {"created_at": _vn(21, 1), "config": {"schedule_type": "manual", "cron_expression": "0 4 * * *"}},
        {"created_at": _vn(22, 12), "config": {"schedule_type": "cron", "cron_expression": "0 4 * * *"}},
    ], "0 4 * * *")
    assert [sf._fire_in_force(periods, date(2026, 10, d)) for d in (20, 21, 22, 23)] == [
        datetime(2026, 10, 20, 4), None, None, datetime(2026, 10, 23, 4)]
