"""Readiness checks can probe Oracle sources.

BI completion flags (DB61 PARTB_ETL_DEF_FLAG → BI ocdm_stage.stg_etl_log)
live on Oracle; before 29/09/2026 `_probe_check` answered "chưa hỗ trợ" for
every Oracle connection, so a flag-gated pipeline could never start.
"""
import asyncio
import sys
import types
from types import SimpleNamespace

from app.modules.pipeline import readiness_service as rs


class _Cursor:
    def __init__(self, rows):
        self.rows, self.sql = rows, None

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, sql):
        self.sql = sql

    def fetchmany(self, n):
        return self.rows[:n]


class _Db:
    def __init__(self, rows):
        self.cur = _Cursor(rows)
        self.closed = False
        self.call_timeout = None

    def cursor(self):
        return self.cur

    def close(self):
        self.closed = True


def _conn():
    return SimpleNamespace(db_type="oracle", host="h", port=1521, database_name="PDB",
                           username="u", encrypted_password=b"x", password_iv=b"y")


def _run(monkeypatch, rows):
    db = _Db(rows)
    fake = types.SimpleNamespace(connect=lambda **kw: db)
    monkeypatch.setitem(sys.modules, "oracledb", fake)
    monkeypatch.setattr(rs, "decrypt_password", lambda *_: "pw")
    import app.core.oracle_client as oc

    monkeypatch.setattr(oc, "ensure_thick_mode", lambda: None)
    result = asyncio.run(rs._probe_check(_conn(), "select 1 from ocdm_stage.stg_etl_log where x = 1;"))
    return result, db


def test_a_flag_row_means_ready(monkeypatch):
    (rows, err), db = _run(monkeypatch, [("SP", 20260927)])
    assert (rows, err) == (1, None)
    assert db.cur.sql.endswith("x = 1")  # trailing ';' removed for the driver
    assert db.call_timeout == 25_000 and db.closed


def test_no_flag_row_means_not_ready(monkeypatch):
    (rows, err), _ = _run(monkeypatch, [])
    assert (rows, err) == (0, None)


def test_driver_errors_are_reported_not_raised(monkeypatch):
    def _boom(**kw):
        raise RuntimeError("ORA-12541: no listener")

    monkeypatch.setitem(sys.modules, "oracledb", types.SimpleNamespace(connect=_boom))
    monkeypatch.setattr(rs, "decrypt_password", lambda *_: "pw")
    import app.core.oracle_client as oc

    monkeypatch.setattr(oc, "ensure_thick_mode", lambda: None)
    rows, err = asyncio.run(rs._probe_check(_conn(), "select 1 from dual"))
    assert rows is None and "ORA-12541" in err


# ─── A flag whose step the source is running again (audit 27/10/2026) ─────

ACCS_RENDERED = (
    "SELECT 1 FROM DUAL WHERE\n"
    "(SELECT COUNT(DISTINCT l.DATA_PROCESS_DAY) FROM OCDM_STAGE.STG_ETL_LOG l\n"
    " WHERE l.DATA_PROCESS_DAY BETWEEN 20261024 AND 20261025\n"
    " AND l.ETL_PROCESSOR_NAME='DWB_ACCS_MTHD_HIST_SP' AND l.ETL_TASK_NAME='DWB_ACCS_MTHD_HIST#FINISH'"
    " AND l.ETL_ENDTIME IS NOT NULL) = 2\n"
    "AND (SELECT COUNT(DISTINCT l.DATA_PROCESS_DAY) FROM OCDM_STAGE.STG_ETL_LOG l\n"
    " WHERE l.DATA_PROCESS_DAY BETWEEN 20261024 AND 20261025\n"
    " AND l.ETL_PROCESSOR_NAME='M_MERGE_POST_RESELLER_STAFF' AND l.ETL_ENDTIME IS NOT NULL) = 2"
)


class _FlagCursor:
    """The flag query returns `flag_rows`; the rerun count query returns `running`."""

    def __init__(self, db):
        self.db = db
        self.description = None
        self._rows = []

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, sql, binds=None):
        self.db.calls.append((sql, binds))
        if binds is None:
            self.description = self.db.columns
            self._rows = list(self.db.flag_rows)
        else:
            if isinstance(self.db.running, Exception):
                raise self.db.running
            self._rows = [(self.db.running,)]

    def fetchmany(self, n):
        rows, self._rows = self._rows[:n], self._rows[n:]
        return rows

    def fetchone(self):
        return self._rows[0] if self._rows else None


class _FlagDb:
    def __init__(self, flag_rows, running, columns=(("1",),)):
        self.flag_rows, self.running, self.columns = flag_rows, running, columns
        self.calls, self.call_timeout = [], None

    def cursor(self):
        return _FlagCursor(self)

    def close(self):
        pass


def _probe_with(monkeypatch, db, sql):
    monkeypatch.setitem(sys.modules, "oracledb", types.SimpleNamespace(connect=lambda **kw: db))
    monkeypatch.setattr(rs, "decrypt_password", lambda *_: "pw")
    import app.core.oracle_client as oc

    monkeypatch.setattr(oc, "ensure_thick_mode", lambda: None)
    return asyncio.run(rs._probe_check(_conn(), sql))


def test_rerun_probe_reads_the_flags_steps_and_days():
    sql, binds = rs._rerun_probe(ACCS_RENDERED)
    assert "FROM OCDM_STAGE.STG_ETL_LOG o" in sql and "o.DATA_PROCESS_DAY BETWEEN :lo AND :hi" in sql
    assert "o.ETL_STARTTIME > SYSDATE - 1" in sql
    assert binds == {"lo": 20261024, "hi": 20261025,
                     "p0": "DWB_ACCS_MTHD_HIST_SP", "p1": "M_MERGE_POST_RESELLER_STAFF"}
    single = rs._rerun_probe("select etl_processor_name, data_process_day, etl_endtime from ocdm_stage.stg_etl_log a "
                             "where etl_processor_name = 'DWD_GEO_RVN_MTD_SP' and a.data_process_day = 20261025")
    assert single[1] == {"lo": 20261025, "hi": 20261025, "p0": "DWD_GEO_RVN_MTD_SP"}
    # Nothing to ask about: no ETL-log step or no period.
    assert rs._rerun_probe("select 1 from ocdm_stage.stg_etl_log where x = 1") is None
    assert rs._rerun_probe("SELECT 1 FROM DUAL") is None


def test_a_finished_flag_waits_while_the_source_runs_the_period_again(monkeypatch):
    db = _FlagDb([(1,)], running=1)
    assert _probe_with(monkeypatch, db, ACCS_RENDERED) == (0, None)
    db = _FlagDb([(1,)], running=0)
    assert _probe_with(monkeypatch, db, ACCS_RENDERED) == (1, None)


def test_a_flag_not_reached_asks_nothing_more(monkeypatch):
    db = _FlagDb([], running=1)
    assert _probe_with(monkeypatch, db, ACCS_RENDERED) == (0, None)
    assert len(db.calls) == 1


def test_a_failing_rerun_probe_leaves_the_flags_answer(monkeypatch):
    db = _FlagDb([(1,)], running=RuntimeError("ORA-00942"))
    assert _probe_with(monkeypatch, db, ACCS_RENDERED) == (1, None)
