"""SQL Workspace resolves lake table names case-insensitively (2026-09-26)."""
from __future__ import annotations

import pytest

from app.services import lake_identifier_case as lic


def test_pick_keeps_exact_ambiguous_and_unknown():
    index = lic._index(["bi_x", "CSDH_Y", "Dup", "DUP"])
    assert lic._pick("BI_X", index) == "bi_x"
    assert lic._pick("csdh_y", index) == "CSDH_Y"
    assert lic._pick("bi_x", index) == "bi_x"
    assert lic._pick("dup", index) == "dup"  # two candidates → leave to StarRocks
    assert lic._pick("nope", index) == "nope"


def test_replace_handles_catalog_backticks_and_word_boundaries():
    sql = "SELECT * FROM iceberg_catalog.`Raw`.`BI_X` JOIN raw.BI_X2 ON 1=1"
    out = lic._replace(sql, ("iceberg_catalog", "Raw", "BI_X"), "raw", "bi_x")
    assert out == "SELECT * FROM iceberg_catalog.raw.bi_x JOIN raw.BI_X2 ON 1=1"


def test_replace_does_not_touch_other_catalog_prefix():
    sql = "SELECT * FROM other.raw.BI_X"
    assert lic._replace(sql, ("", "raw", "BI_X"), "raw", "bi_x") == sql


def test_refs_skips_cte_and_bare_names():
    refs = lic._refs("WITH c AS (SELECT 1) SELECT * FROM c JOIN raw.T ON 1=1 JOIN t2")
    assert refs == [("", "raw", "T")]


def test_target_catalog_routes_bare_raw_to_iceberg(monkeypatch):
    monkeypatch.setattr(lic.settings, "STARROCKS_ICEBERG_CATALOG", "iceberg_catalog")
    assert lic._target_catalog("", "RAW") == "iceberg_catalog"
    assert lic._target_catalog("", "mart") == "default_catalog"
    assert lic._target_catalog("cat", "raw") == "cat"


@pytest.mark.asyncio
async def test_resolve_rewrites_with_cached_listing(monkeypatch):
    monkeypatch.setattr(lic.settings, "DATALAKE_DIALECT", "starrocks")
    monkeypatch.setattr(lic.settings, "STARROCKS_ICEBERG_CATALOG", "iceberg_catalog")

    class _Conn:
        def close(self):
            pass

    async def _connect(**_kw):
        return _Conn()

    listings = {
        ("iceberg_catalog", None): lic._index(["raw", "staging"]),
        ("iceberg_catalog", "raw"): lic._index(["bi_ocdm_x", "CSDH_Y"]),
    }

    async def _listing(_conn, catalog, db):
        return listings[(catalog, db)]

    monkeypatch.setattr(lic.aiomysql, "connect", _connect)
    monkeypatch.setattr(lic, "_listing", _listing)
    out = await lic.resolve_identifier_case(
        "SELECT * FROM RAW.BI_OCDM_X a JOIN raw.csdh_y b ON 1=1 LIMIT 100"
    )
    assert out == "SELECT * FROM raw.bi_ocdm_x a JOIN raw.CSDH_Y b ON 1=1 LIMIT 100"


@pytest.mark.asyncio
async def test_resolve_returns_sql_unchanged_when_lookup_fails(monkeypatch):
    monkeypatch.setattr(lic.settings, "DATALAKE_DIALECT", "starrocks")

    async def _boom(**_kw):
        raise OSError("starrocks down")

    monkeypatch.setattr(lic.aiomysql, "connect", _boom)
    sql = "SELECT * FROM raw.BI_X"
    assert await lic.resolve_identifier_case(sql) == sql
