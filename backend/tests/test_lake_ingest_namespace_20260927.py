"""Ingest targets moved from `raw` to a configurable namespace (2026-09-27)."""
from __future__ import annotations

import pytest

from app.core import lake_namespaces as ln


def test_raw_stays_recognised_next_to_the_new_namespace(monkeypatch):
    monkeypatch.setattr(ln.settings, "LAKE_INGEST_NAMESPACE", "raw_daily")
    assert ln.ingest_namespace() == "raw_daily"
    assert ln.ingest_namespaces() == ("raw_daily", "raw")
    assert ln.is_ingest_namespace("RAW_DAILY") and ln.is_ingest_namespace("raw")
    assert ln.is_iceberg_namespace("quarantine")
    assert not ln.is_iceberg_namespace("mart")


def test_default_deployment_is_unchanged(monkeypatch):
    monkeypatch.setattr(ln.settings, "LAKE_INGEST_NAMESPACE", "raw")
    assert ln.ingest_namespaces() == ("raw",)


def test_workspace_expands_the_new_namespace_to_the_iceberg_catalog(monkeypatch):
    from app.services.lake_sql_refs import expand_short_iceberg_refs

    monkeypatch.setattr(ln.settings, "LAKE_INGEST_NAMESPACE", "raw_daily")
    monkeypatch.setattr(ln.settings, "STARROCKS_ICEBERG_CATALOG", "iceberg_catalog")
    sql = "SELECT * FROM raw_daily.BI_X a JOIN raw.OLD b ON 1=1 JOIN mart.M c ON 1=1"
    assert expand_short_iceberg_refs(sql) == (
        "SELECT * FROM iceberg_catalog.raw_daily.BI_X a "
        "JOIN iceberg_catalog.raw.OLD b ON 1=1 JOIN mart.M c ON 1=1"
    )


def test_case_resolver_routes_the_new_namespace_to_iceberg(monkeypatch):
    from app.services import lake_identifier_case as lic

    monkeypatch.setattr(ln.settings, "LAKE_INGEST_NAMESPACE", "raw_daily")
    monkeypatch.setattr(lic.settings, "STARROCKS_ICEBERG_CATALOG", "iceberg_catalog")
    assert lic._target_catalog("", "raw_daily") == "iceberg_catalog"
    assert lic._target_catalog("", "mart") == "default_catalog"




def test_new_pipelines_default_to_the_ingest_namespace(monkeypatch):
    from app.schemas.pipeline import PipelineCreate

    monkeypatch.setattr(ln.settings, "LAKE_INGEST_NAMESPACE", "raw_daily")
    fields = PipelineCreate.model_fields
    assert fields["sink_database"].default_factory() == "raw_daily"
    assert fields["sink_schema"].default_factory() == "raw_daily"
