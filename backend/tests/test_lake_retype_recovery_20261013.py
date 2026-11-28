"""Retype swaps on the lake survive a lost rename reply or a dead process (13/10 audit F09).

The catalog is a real pyiceberg SqlCatalog; intents and locks live in the test
Postgres. Only the StarRocks fingerprint of the copy is faked (it is equal).
"""
from __future__ import annotations

import asyncio
import json

import pyarrow as pa
import pytest
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.schema import Schema
from pyiceberg.types import DecimalType, NestedField
from sqlalchemy import text

from orchestration.assets import _numeric_heal as heal
from orchestration.assets import _retype_recovery as recovery

NS = "zz_retype"


@pytest.fixture
def catalog(tmp_path, monkeypatch):
    cat = SqlCatalog("t", uri=f"sqlite:///{tmp_path}/c.db", warehouse=f"file://{tmp_path}")
    cat.create_namespace(NS)
    schema = Schema(NestedField(1, "A", DecimalType(22, 0), required=False))
    tbl = cat.create_table((NS, "T"), schema=schema)
    tbl.append(pa.table({"A": pa.array([1, 2, 3], type=pa.decimal128(22, 0))}))
    import app.integrations.iceberg_client as client

    monkeypatch.setattr(client, "get_iceberg_catalog", lambda: cat)
    return cat


@pytest.fixture
def no_starrocks(monkeypatch):
    class _Conn:
        def close(self):
            pass

    async def _connect():
        return _Conn()

    async def _rows(conn, sql, params=()):
        return [(3,)]

    async def _long(conn, sql, params, **_kw):
        return [(3,)]

    async def _noop(*_a, **_k):
        return None

    async def _inline(fn, **_kw):
        return fn()

    monkeypatch.setattr(heal, "_sr_connect", _connect)
    monkeypatch.setattr(heal, "_sr_rows", _rows)
    monkeypatch.setattr(heal, "_sr_long", _long)
    monkeypatch.setattr(heal, "refresh_starrocks", _noop)
    monkeypatch.setattr(heal, "_in_thread_keeping_alive", _inline)


def _uuid(cat, name):
    from pyiceberg.exceptions import NoSuchTableError

    try:
        return str(cat.load_table((NS, name)).metadata.table_uuid)
    except NoSuchTableError:
        return None


def _names(cat):
    return sorted(ident[-1] for ident in cat.list_tables(NS))


def _failing_rename(cat, monkeypatch, *, source, commit):
    """The rename of `source` fails once; with `commit` it lands first."""
    real = cat.rename_table
    state = {"failed": False}

    def rename(src, dst):
        if src[-1].startswith(source) and not state["failed"]:
            state["failed"] = True
            if commit:
                real(src, dst)
            raise ConnectionError("rename reply lost")
        return real(src, dst)

    monkeypatch.setattr(cat, "rename_table", rename)


async def _retype(**kw):
    async def _noop():
        return None

    return await heal.retype_lake_table(
        namespace=NS, table="T", tag="run1", changes={"A": DecimalType(38, 18)},
        chunk_column=None, max_rows=None, heartbeat=_noop, stopped=_noop,
        log=lambda _m: None, **kw,
    )


async def _phases(db_session):
    rows = (await db_session.execute(text(
        "SELECT phase FROM batch_publish_intents WHERE detail->>'kind' = 'retype' ORDER BY created_at"
    ))).all()
    return [r[0] for r in rows]


@pytest.mark.asyncio
async def test_a_clean_swap_serves_the_retyped_copy(db_session, catalog, no_starrocks):
    original = _uuid(catalog, "T")

    evidence = await _retype()

    assert _uuid(catalog, "T") != original
    assert str(catalog.load_table((NS, "T")).schema().find_field("A").field_type) == "decimal(38, 18)"
    assert _names(catalog) == ["T"] and evidence["old_table"] is None
    assert await _phases(db_session) == ["retype_done"]


@pytest.mark.asyncio
async def test_a_first_rename_that_landed_but_lost_its_reply_is_finished(
    db_session, catalog, no_starrocks, monkeypatch,
):
    """The audit's case: T renamed away, error raised, candidate dropped, no T."""
    original = _uuid(catalog, "T")
    _failing_rename(catalog, monkeypatch, source="T", commit=True)

    await _retype()

    assert _uuid(catalog, "T") not in (None, original)
    assert _names(catalog) == ["T"]
    assert await _phases(db_session) == ["retype_done"]


@pytest.mark.asyncio
async def test_a_first_rename_that_never_landed_leaves_the_table_as_it_was(
    db_session, catalog, no_starrocks, monkeypatch,
):
    original = _uuid(catalog, "T")
    _failing_rename(catalog, monkeypatch, source="T", commit=False)

    with pytest.raises(heal.RetypeError, match="trả về"):
        await _retype()

    assert _uuid(catalog, "T") == original
    assert _names(catalog) == ["T"]
    assert await _phases(db_session) == ["retype_undone"]


@pytest.mark.asyncio
async def test_a_second_rename_that_landed_but_lost_its_reply_is_done(
    db_session, catalog, no_starrocks, monkeypatch,
):
    original = _uuid(catalog, "T")
    _failing_rename(catalog, monkeypatch, source="T__std_", commit=True)

    await _retype()

    assert _uuid(catalog, "T") not in (None, original)
    assert _names(catalog) == ["T"]
    assert await _phases(db_session) == ["retype_done"]


@pytest.mark.asyncio
async def test_a_second_rename_that_failed_is_finished_from_the_verified_copy(
    db_session, catalog, no_starrocks, monkeypatch,
):
    original = _uuid(catalog, "T")
    _failing_rename(catalog, monkeypatch, source="T__std_", commit=False)

    await _retype()

    assert _uuid(catalog, "T") not in (None, original)
    assert _names(catalog) == ["T"]


@pytest.mark.asyncio
async def test_a_process_that_died_between_the_renames_is_settled_by_the_healer(
    db_session, catalog,
):
    original = _uuid(catalog, "T")
    copy = catalog.create_table((NS, "T__std_x"), schema=catalog.load_table((NS, "T")).schema())
    snapshot = catalog.load_table((NS, "T")).current_snapshot().snapshot_id
    await recovery.open_intent(
        namespace=NS, table="T", side="T__std_x", old="T__old_run1_x",
        detail={"original_uuid": original, "side_uuid": str(copy.metadata.table_uuid),
                "source_snapshot_id": snapshot, "keep_old": False},
    )
    catalog.rename_table((NS, "T"), (NS, "T__old_run1_x"))  # then the process died

    settled = await recovery.settle_open(min_age_seconds=0)

    assert settled["retype_done"] == [f"{NS}.T"]
    assert _uuid(catalog, "T") == str(copy.metadata.table_uuid)
    assert _names(catalog) == ["T"]


@pytest.mark.asyncio
async def test_rows_written_to_the_original_after_the_copy_are_not_thrown_away(
    db_session, catalog,
):
    original = _uuid(catalog, "T")
    copy = catalog.create_table((NS, "T__std_x"), schema=catalog.load_table((NS, "T")).schema())
    snapshot = catalog.load_table((NS, "T")).current_snapshot().snapshot_id
    await recovery.open_intent(
        namespace=NS, table="T", side="T__std_x", old="T__old_run1_x",
        detail={"original_uuid": original, "side_uuid": str(copy.metadata.table_uuid),
                "source_snapshot_id": snapshot, "keep_old": False},
    )
    catalog.rename_table((NS, "T"), (NS, "T__old_run1_x"))
    catalog.load_table((NS, "T__old_run1_x")).append(
        pa.table({"A": pa.array([4], type=pa.decimal128(22, 0))})
    )

    settled = await recovery.settle_open(min_age_seconds=0)

    assert settled["retype_undone"] == [f"{NS}.T"]
    assert _uuid(catalog, "T") == original
    assert _names(catalog) == ["T"]


@pytest.mark.asyncio
async def test_a_table_someone_else_created_under_the_name_is_left_alone(db_session, catalog):
    original = _uuid(catalog, "T")
    copy = catalog.create_table((NS, "T__std_x"), schema=catalog.load_table((NS, "T")).schema())
    await recovery.open_intent(
        namespace=NS, table="T", side="T__std_x", old="T__old_run1_x",
        detail={"original_uuid": original, "side_uuid": str(copy.metadata.table_uuid),
                "source_snapshot_id": None, "keep_old": False},
    )
    catalog.rename_table((NS, "T"), (NS, "T__old_run1_x"))
    catalog.create_table((NS, "T"), schema=copy.schema())  # a load created it afresh

    settled = await recovery.settle_open(min_age_seconds=0)

    assert settled["retype_stuck"] == [f"{NS}.T"]
    assert _names(catalog) == ["T", "T__old_run1_x", "T__std_x"]


@pytest.mark.asyncio
async def test_two_retypes_of_one_table_never_overlap(db_session, catalog, no_starrocks):
    held = await recovery.lock(NS, "T")
    try:
        with pytest.raises(heal.RetypeError, match="tiến trình khác"):
            await _retype()
    finally:
        await held.close()


@pytest.mark.asyncio
async def test_a_run_refuses_a_table_whose_swap_is_unsettled(db_session, admin_user, catalog):
    from app.models.connection import Connection
    from app.models.pipeline import Pipeline
    from app.models.pipeline_run import PipelineRun
    from app.models.pipeline_table import PipelineTableRun

    conn = Connection(name="rt", slug="rt", db_type="oracle", host="h", port=1, database_name="d",
                      username="u", roles=["source"])
    db_session.add(conn)
    await db_session.flush()
    pipe = Pipeline(name="rt", source_connection_id=conn.id, source_table="T", sink_table="T",
                    sink_database=NS, sink_schema=NS, status="active", created_by=admin_user.id)
    db_session.add(pipe)
    await db_session.flush()
    run = PipelineRun(pipeline_id=pipe.id, run_number=1, status="running", triggered_by="manual")
    db_session.add(run)
    await db_session.flush()
    db_session.add(PipelineTableRun(run_id=run.id, sink_table="T", source_table="T", ordinal=0,
                                    status="pending"))
    await db_session.commit()
    intent = await recovery.open_intent(
        namespace=NS, table="T", side="T__std_x", old="T__old_x",
        detail={"original_uuid": "a", "side_uuid": "b"},
    )
    await recovery.set_phase(intent, recovery.STUCK, settled=json.dumps({}))

    assert await recovery.unsettled_for_run(str(run.id)) == [f"{NS}.T"]
