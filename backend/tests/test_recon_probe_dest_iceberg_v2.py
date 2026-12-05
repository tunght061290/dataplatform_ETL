"""Regression test cho `_probe_dest` count path trên Iceberg V2 + upsert sink.

BUG NỀN (verified CDC_CCBS_1 NEO_USER_WEB 2026-06-26):
  Iceberg current snapshot = 586 rows, 1 data file, 0 delete files (kiểm
  qua PyIceberg + parquet record_count + S3 list). Nhưng StarRocks External
  Catalog cache snapshot CŨ từ thời CDC giữa chừng — IcebergScanNode
  cardinality=1172 với phantom equality-delete files. SR optimizer đôi khi
  đi qua metadata fast-path (1172) đôi khi qua delete-apply path (586),
  rất flaky. Recon click "Test ngay" lần 1 MATCH (586=586) → lần 2 UNMATCH
  (586 vs 1172).

FIX (29/10/2026, 4b7c97b): mọi count đi qua SR với GROUP BY pk rồi SUM số
dòng mỗi nhóm (buộc đi aggregator + apply delete, né fast-path bug, vẫn giữ
dòng trùng). Không dùng `snapshot.summary['total-records']` nữa: tổng snapshot
không phải số dòng người dùng SELECT được.
  3. Best-effort REFRESH EXTERNAL TABLE async sau khi probe — để SR Workspace
     user nhìn trực tiếp cũng nhất quán (verified 20/20 lần ổn định sau
     REFRESH).

Test không cần SR thật / Iceberg catalog thật — stub các helper async.
"""
from __future__ import annotations

import asyncio
import uuid
from unittest.mock import AsyncMock, patch

import pytest

from app.models.pipeline import Pipeline
from app.models.pipeline_table import PipelineTable
from app.services import reconciliation_service as rs


def _pipe() -> Pipeline:
    return Pipeline(
        id=uuid.uuid4(),
        name="RECON_TEST",
        sink_database="raw",
        sink_schema="raw",
        sink_table="ccbs_ccs_admin_neo_user_web",
        pipeline_type="batch",
        sync_mode="full_load",
        source_connection_id=uuid.uuid4(),
    )


def _pt() -> PipelineTable:
    return PipelineTable(
        id=uuid.uuid4(),
        pipeline_id=uuid.uuid4(),
        source_schema="CCS_ADMIN",
        source_table="NEO_USER_WEB",
        sink_table="ccbs_ccs_admin_neo_user_web",
        field_mappings=[],
        sync_mode="full_load",
    )


@pytest.mark.asyncio
async def test_full_load_count_reads_sr_not_the_snapshot_summary() -> None:
    """rendered_cond='1=1' cũng đếm qua SR; tổng snapshot PyIceberg không được dùng."""
    captured: dict[str, str] = {}

    async def _stub_exec(sql: str) -> int:
        captured["sql"] = sql
        return 586

    with patch.object(rs, "_load_sink_total_records_async",
                      AsyncMock(side_effect=AssertionError("snapshot summary must not be used"))), \
         patch.object(rs, "_load_sink_pks_async", AsyncMock(return_value=["user_name"])), \
         patch.object(rs, "_exec_starrocks_one_int", _stub_exec):
        probe = await rs._probe_dest(
            _pipe(), _pt(), "1=1", "count", None, None,
        )

    assert probe.count == 586
    assert "SUM(recon_rows)" in captured["sql"]


@pytest.mark.asyncio
async def test_full_load_groups_by_pk_and_keeps_duplicate_rows() -> None:
    """PK known → SR đếm từng nhóm khoá rồi cộng lại: né fast-path bug mà
    không gộp mất dòng trùng (COUNT trên DISTINCT key sẽ gộp)."""
    captured: dict[str, str] = {}

    async def _stub_exec(sql: str) -> int:
        captured["sql"] = sql
        return 586

    with patch.object(rs, "_load_sink_total_records_async",
                      AsyncMock(return_value=None)), \
         patch.object(rs, "_load_sink_pks_async",
                      AsyncMock(return_value=["user_name"])), \
         patch.object(rs, "_exec_starrocks_one_int", _stub_exec):
        probe = await rs._probe_dest(
            _pipe(), _pt(), "1=1", "count", None, None,
        )

    assert probe.count == 586
    assert captured["sql"] == (
        "SELECT COALESCE(SUM(recon_rows), 0) FROM (SELECT COUNT(*) AS recon_rows "
        "FROM iceberg_catalog.raw.ccbs_ccs_admin_neo_user_web WHERE 1=1 "
        "GROUP BY `user_name`) counted_groups"
    )


@pytest.mark.asyncio
async def test_full_load_bare_count_when_no_pyiceberg_no_pk() -> None:
    """Bảng batch (không PK, không Iceberg V2) → bare COUNT(*)."""
    captured: dict[str, str] = {}

    async def _stub_exec(sql: str) -> int:
        captured["sql"] = sql
        return 100

    with patch.object(rs, "_load_sink_total_records_async",
                      AsyncMock(return_value=None)), \
         patch.object(rs, "_load_sink_pks_async", AsyncMock(return_value=[])), \
         patch.object(rs, "_exec_starrocks_one_int", _stub_exec):
        probe = await rs._probe_dest(
            _pipe(), _pt(), "1=1", "count", None, None,
        )

    assert probe.count == 100
    assert captured["sql"].startswith("SELECT COUNT(*) FROM iceberg_catalog")
    assert "GROUP BY" not in captured["sql"]


@pytest.mark.asyncio
async def test_incremental_day_window_skips_pyiceberg_uses_group_by_pk() -> None:
    """Day-window incremental: PyIceberg summary không filter được → buộc
    qua SR; nhưng vẫn GROUP BY pk để né fast-path bug.

    Predicate ngày phải nằm INSIDE subquery để áp dụng TRƯỚC GROUP BY pk.
    """
    captured: dict[str, str] = {}

    async def _stub_exec(sql: str) -> int:
        captured["sql"] = sql
        return 42

    iceberg_called = False

    async def _spy_iceberg(*a, **k) -> int | None:
        nonlocal iceberg_called
        iceberg_called = True
        return 586

    with patch.object(rs, "_load_sink_total_records_async", _spy_iceberg), \
         patch.object(rs, "_load_sink_pks_async",
                      AsyncMock(return_value=["id"])), \
         patch.object(rs, "_exec_starrocks_one_int", _stub_exec):
        await rs._probe_dest(
            _pipe(), _pt(),
            "created_at >= DATE('2026-06-25')",
            "count", None, None,
        )

    assert not iceberg_called, (
        "Day-window phải BỎ qua PyIceberg shortcut — total-records không "
        "filter được theo ngày"
    )
    sql = captured["sql"]
    assert "WHERE created_at >= DATE('2026-06-25') GROUP BY `id`" in sql


@pytest.mark.asyncio
async def test_full_load_with_TRUE_predicate_is_counted_the_same_way() -> None:
    """rendered_cond 'TRUE' (legacy custom rule) đi cùng đường SR + GROUP BY pk."""
    captured: dict[str, str] = {}

    async def _stub_exec(sql: str) -> int:
        captured["sql"] = sql
        return 586

    with patch.object(rs, "_load_sink_pks_async", AsyncMock(return_value=["user_name"])), \
         patch.object(rs, "_exec_starrocks_one_int", _stub_exec):
        probe = await rs._probe_dest(
            _pipe(), _pt(), "TRUE", "count", None, None,
        )
    assert probe.count == 586
    assert "WHERE TRUE GROUP BY `user_name`" in captured["sql"]
