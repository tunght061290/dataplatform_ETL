"""Schema guard falls back to JDBC thin when Instant Client cannot open the source.

billing (Oracle 11.2.0.4) answers ORA-28547 to python-oracledb thick mode while
SeaTunnel reads it fine over JDBC; before the fallback every batch run from it
stopped at the guard (BILLING_FULLLOAD_DS66, 16/10/2026).
"""
from __future__ import annotations

import sys
import types
import uuid
from datetime import datetime
from typing import Any

import pytest

from app.core.exceptions import ValidationException
from app.models.connection import Connection
from app.models.pipeline_table import PipelineTable
from app.services import batch_drift_jdbc
from app.services.batch_drift_service import BatchDriftService

_ORA_28547 = "ORA-28547: connection to server failed, probable Oracle Net admin error"


def _conn() -> Connection:
    return Connection(
        id=uuid.uuid4(),
        name="billing",
        slug="billing",
        sink_table_prefix="billing",
        db_type="oracle",
        host="127.0.0.1",
        port=1521,
        database_name="billing",
        username="reader",
        encrypted_password=b"ciphertext",
        password_iv=b"iv",
    )


def _table(schema: str, name: str) -> PipelineTable:
    return PipelineTable(
        id=uuid.uuid4(),
        pipeline_id=uuid.uuid4(),
        source_schema=schema,
        source_table=name,
        sink_table=f"BILLING_{schema}_{name}",
        field_mappings=[],
        ordinal=0,
    )


def _oracledb_refuses(monkeypatch, message: str) -> None:
    def _connect(**_kwargs):
        raise RuntimeError(message)

    monkeypatch.setitem(sys.modules, "oracledb", types.SimpleNamespace(connect=_connect))
    monkeypatch.setattr("app.core.oracle_client.ensure_thick_mode", lambda: None)
    monkeypatch.setattr("app.core.security.decrypt_password", lambda *_args: "secret")


def _jdbc_answers(monkeypatch, answer) -> list[dict[str, Any]]:
    calls: list[dict[str, Any]] = []

    async def _op(op: str, cfg: dict, timeout: int = 25) -> dict:
        assert op == "query_multi"
        calls.append({"cfg": cfg, "timeout": timeout})
        return {"ok": True, "results": answer(cfg["queries"])}

    monkeypatch.setattr(batch_drift_jdbc, "jdbc_oracle_op", _op)
    return calls


@pytest.mark.asyncio
async def test_object_tokens_fall_back_to_jdbc_on_ora_28547(monkeypatch) -> None:
    _oracledb_refuses(monkeypatch, _ORA_28547)

    def _answer(queries):
        out = {}
        for q in queries:
            if q["key"].startswith("objects_"):
                assert "TO_CHAR(last_ddl_time" in q["sql"]
                assert "owner='REPORT'" in q["sql"]
                out[q["key"]] = {
                    "rows": [
                        ["DANHBA_KHDN_TTBH", 812345.0, "2026-03-01 07:15:00", "VALID", "TABLE"],
                        ["V_BROKEN", 812346.0, "2026-03-02 08:00:00", "INVALID", "VIEW"],
                    ]
                }
            else:
                assert q["sql"] == 'SELECT * FROM "REPORT"."V_BROKEN" WHERE 1=0'
                out[q["key"]] = {"error": "ORA-04063: view has errors\nmore"}
        return out

    calls = _jdbc_answers(monkeypatch, _answer)
    tokens = await BatchDriftService(None)._fetch_oracle_ddl_tokens(  # type: ignore[arg-type]
        _conn(), [_table("REPORT", "DANHBA_KHDN_TTBH"), _table("REPORT", "V_BROKEN")]
    )

    table = tokens[("REPORT", "DANHBA_KHDN_TTBH")]
    assert table.object_id == 812345
    # Same naive wall clock python-oracledb would return, so the cached token
    # still matches and the run takes the fast path.
    assert table.last_ddl_at == datetime(2026, 3, 1, 7, 15)
    assert table.status == "VALID" and table.probe_error is None
    view = tokens[("REPORT", "V_BROKEN")]
    assert view.object_type == "VIEW"
    assert view.probe_error == "ORA-04063: view has errors | more"
    assert len(calls) == 2  # one JVM for the dictionary, one for the probe
    assert calls[0]["cfg"]["password"] == "secret"


@pytest.mark.asyncio
async def test_object_tokens_do_not_probe_when_all_valid(monkeypatch) -> None:
    _oracledb_refuses(monkeypatch, _ORA_28547)
    calls = _jdbc_answers(
        monkeypatch,
        lambda queries: {
            q["key"]: {"rows": [["T1", 1.0, "2026-01-01 00:00:00", "VALID", "TABLE"]]}
            for q in queries
        },
    )

    tokens = await BatchDriftService(None)._fetch_oracle_ddl_tokens(  # type: ignore[arg-type]
        _conn(), [_table("REPORT", "T1")]
    )

    assert tokens[("REPORT", "T1")].probe_error is None
    assert len(calls) == 1


@pytest.mark.asyncio
async def test_other_oracle_errors_do_not_reach_jdbc(monkeypatch) -> None:
    """A wrong password retried over JDBC would only lock the account faster."""
    _oracledb_refuses(monkeypatch, "ORA-01017: invalid username/password; logon denied")
    calls = _jdbc_answers(monkeypatch, lambda queries: {})

    with pytest.raises(ValidationException) as err:
        await BatchDriftService(None)._fetch_oracle_ddl_tokens(  # type: ignore[arg-type]
            _conn(), [_table("REPORT", "T1")]
        )

    assert "ORA-01017" in err.value.detail["cause"]
    assert calls == []


@pytest.mark.asyncio
async def test_jdbc_failure_still_fails_closed(monkeypatch) -> None:
    _oracledb_refuses(monkeypatch, _ORA_28547)

    async def _op(op: str, cfg: dict, timeout: int = 25) -> dict:
        raise RuntimeError("timeout (35s) với ojdbc8.jar")

    monkeypatch.setattr(batch_drift_jdbc, "jdbc_oracle_op", _op)

    with pytest.raises(ValidationException) as err:
        await BatchDriftService(None)._fetch_oracle_ddl_tokens(  # type: ignore[arg-type]
            _conn(), [_table("REPORT", "T1")]
        )

    assert "ojdbc8" in err.value.detail["cause"]


@pytest.mark.asyncio
async def test_column_refresh_falls_back_to_jdbc(monkeypatch) -> None:
    _oracledb_refuses(monkeypatch, _ORA_28547)

    def _answer(queries):
        out = {}
        for q in queries:
            if q["key"].startswith("columns_"):
                out[q["key"]] = {
                    "rows": [
                        ["DANHBA_KHDN_TTBH", "DONVIQL_ID", "NUMBER", 22.0, 12.0, 0.0, "Y"],
                        ["DANHBA_KHDN_TTBH", "EZPAY", "NUMBER", 22.0, None, None, "Y"],
                        ["DANHBA_KHDN_TTBH", "SOMAY", "VARCHAR2", 40.0, None, None, "N"],
                    ]
                }
            else:
                out[q["key"]] = {"rows": [["DANHBA_KHDN_TTBH", "DONVIQL_ID"]]}
        return out

    _jdbc_answers(monkeypatch, _answer)
    results = await BatchDriftService(None)._fetch_oracle_columns_bulk(  # type: ignore[arg-type]
        _conn(), [_table("REPORT", "DANHBA_KHDN_TTBH")], include_partition_keys=True
    )

    columns, error = results[0]
    assert error is None
    assert [c["catalog_data_type"] for c in columns] == ["NUMBER(12,0)", "NUMBER", "VARCHAR2(40)"]
    assert [c["is_partition_key"] for c in columns] == [True, False, False]
    assert [c["is_nullable"] for c in columns] == [True, True, False]


@pytest.mark.asyncio
async def test_column_refresh_reports_jdbc_error_to_caller(monkeypatch) -> None:
    _oracledb_refuses(monkeypatch, _ORA_28547)
    _jdbc_answers(
        monkeypatch,
        lambda queries: {q["key"]: {"error": "ORA-00942: table or view does not exist"} for q in queries},
    )

    results = await BatchDriftService(None)._fetch_oracle_columns_bulk(  # type: ignore[arg-type]
        _conn(), [_table("REPORT", "GONE")], include_partition_keys=False
    )

    assert results[0][0] is None
    assert "ORA-00942" in str(results[0][1])
