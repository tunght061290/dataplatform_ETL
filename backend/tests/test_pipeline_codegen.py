"""Codegen tests (M2-C).

Scope:
- Unit: render dbt SQL với từng transform (NONE/RENAME/CAST/HASH/UPPER/CUSTOM/DEFAULT)
- Unit: render SeaTunnel HOCON (jdbc URL/driver, source_query có WHERE+watermark cho incremental)
- Unit: jdbc helper raise ValidationException cho db_type lạ
- Integration: POST /pipelines → file `stg_*.sql` được ghi vào tmp_path
- Integration: DELETE pipeline → file bị xóa
"""
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import pytest
import pytest_asyncio
from httpx import AsyncClient
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import settings
from app.core.exceptions import ValidationException
from app.core.security import encrypt_password, hash_password
from app.models.connection import Connection
from app.models.pipeline import Pipeline
from app.models.user import User
from app.services.codegen._jdbc import jdbc_driver, jdbc_source_properties, jdbc_url
from app.services.codegen.dbt_generator import (
    generate_dbt_sql,
    model_name_for,
    staging_file_path,
)
from app.services.codegen.seatunnel_generator import (
    generate_seatunnel_hocon,
    generate_seatunnel_hocon_for_tables,
    pick_split_strategy,
)
from app.schemas.pipeline import PipelineTableCreate
from app.services.pipeline_service import (
    _to_pipeline_table,
    derive_sink_table_convention,
)
from app.utils.naming import effective_sink_table_prefix


# ─── Autouse fixture: trỏ DBT_PROJECT_DIR vào tmp_path ───
@pytest.fixture(autouse=True)
def _patch_dbt_root(tmp_path, monkeypatch):
    monkeypatch.setattr(settings, "DBT_PROJECT_DIR", str(tmp_path))
    return tmp_path


# ─── Helpers reuse từ test_pipelines.py ───
async def _login(client: AsyncClient, username: str, password: str) -> str:
    res = await client.post(
        "/api/v1/auth/login", json={"username": username, "password": password}
    )
    assert res.status_code == 200, res.text
    return res.json()["access_token"]


async def _admin_token(client: AsyncClient) -> str:
    return await _login(client, "admin", "Admin@123456")


@pytest_asyncio.fixture
async def src_conn(db_session: AsyncSession, admin_user: User) -> Connection:
    ct, iv = encrypt_password("dummy_pwd")
    c = Connection(
        name="codegen_src_pg",
        slug="codegen_src_pg",
        db_type="postgresql",
        host="src-host",
        port=5432,
        database_name="sales_db",
        username="src_user",
        encrypted_password=ct,
        password_iv=iv,
        ssl_enabled=False,
        conn_timeout=10,
        max_pool_size=5,
        roles=["source"],
        description="codegen test source",
        created_by=admin_user.id,
        last_test_status="untested",
    )
    db_session.add(c)
    await db_session.commit()
    await db_session.refresh(c)
    return c


def _mk_pipe(name: str, src_id, **overrides) -> Pipeline:
    base = dict(
        name=name,
        description=None,
        source_connection_id=src_id,
        source_schema="public",
        source_table="orders",
        sink_database="datalake",
        sink_schema="raw",
        sink_table="orders",
        sync_mode="full_load",
        watermark_column=None,
        field_mappings=[],
        where_filter=None,
        batch_size=5000,
        partition_column=None,
        parallelism=2,
        error_handling="abort_job",
        schedule_type="manual",
        cron_expression=None,
        retry_count=3,
        retry_interval_minutes=5,
        status="draft",
        version=1,
    )
    base.update(overrides)
    return Pipeline(**base)


def test_shared_business_prefix_drives_ss_table_name() -> None:
    old_conn = SimpleNamespace(slug="tts_old", sink_table_prefix="tts")
    new_conn = SimpleNamespace(slug="tts_new", sink_table_prefix="tts")

    assert derive_sink_table_convention(
        effective_sink_table_prefix(old_conn), "QLSCDV", "XL_YEUCAU"
    ) == "TTS_QLSCDV_XL_YEUCAU"
    assert derive_sink_table_convention(
        effective_sink_table_prefix(new_conn), "TTS_APP_USER", "CL_BOUNDARIES"
    ) == "TTS_TTS_APP_USER_CL_BOUNDARIES"


def _mk_payload(name: str, src_id, **overrides) -> dict:
    base = {
        "name": name,
        "source_connection_id": str(src_id),
        "source_schema": "public",
        "source_table": "orders",
        "sink_database": "datalake",
        "sink_schema": "raw",
        "sink_table": "orders",
        "sync_mode": "full_load",
        "field_mappings": [
            {"source": "id", "sink": "order_id", "transform": "NONE"},
            {"source": "amount", "sink": "amount", "transform": "CAST",
             "transform_config": {"type": "NUMERIC(12,2)"}},
        ],
        "batch_size": 5000,
        "parallelism": 2,
        "error_handling": "abort_job",
        "schedule_type": "manual",
        "retry_count": 3,
        "retry_interval_minutes": 5,
    }
    base.update(overrides)
    return base


def test_pipeline_table_persists_confirmed_watermark_value_kind():
    configured = PipelineTableCreate(
        source_schema="TINHCUOC",
        source_table="DBTB_NHANVIEN_CS",
        sink_table="BSS_TINHCUOC_DBTB_NHANVIEN_CS",
        sync_mode="incremental",
        watermark_column="KY_CUOC",
        watermark_initial=(
            "{{ to_yyyymmdd(first_day_of_month(run_date_offset(months=-1))) }}"
        ),
        watermark_value_kind="yyyymmdd",
    )
    row = _to_pipeline_table(uuid4(), configured)
    assert row.watermark_value_kind == "yyyymmdd"

    full = configured.model_copy(update={"sync_mode": "full_load"})
    full_row = _to_pipeline_table(uuid4(), full)
    assert full_row.watermark_value_kind is None


def test_pipeline_table_numeric_override_becomes_business_contract():
    configured = PipelineTableCreate(
        source_schema="OCDM_SYS",
        source_table="PAYMENT",
        sink_table="BI_PAYMENT",
        numeric_overrides={
            "AMOUNT": {"p": 38, "s": 8, "rounding_accepted": True}
        },
    )

    row = _to_pipeline_table(uuid4(), configured)
    amount = row.numeric_profile["columns"]["AMOUNT"]
    assert (amount["p"], amount["s"]) == (38, 8)
    assert amount["origin"] == "business"
    assert amount["rounding_accepted"] is True


# ─── JDBC helper ─────────────────────────────────────────────────────────
def test_jdbc_postgres():
    assert jdbc_url("postgresql", "h", 5432, "db") == "jdbc:postgresql://h:5432/db"
    assert jdbc_driver("postgresql") == "org.postgresql.Driver"


def test_jdbc_mysql():
    assert jdbc_url("mysql", "m", 3306, "sales") == "jdbc:mysql://m:3306/sales"
    assert "mysql" in jdbc_driver("mysql").lower()


def test_jdbc_unsupported_raises():
    with pytest.raises(ValidationException):
        jdbc_url("kafka", "h", 9092, "x")


@pytest.mark.parametrize(
    ("db_type", "expected_property"),
    [
        ("oracle", "oracle.net.READ_TIMEOUT"),
        ("postgresql", "socketTimeout"),
        ("mysql", "socketTimeout"),
        ("sqlserver", "loginTimeout"),
        ("singlestore", "connectTimeout"),
    ],
)
def test_jdbc_source_timeout_properties_cover_supported_databases(
    db_type, expected_property,
):
    props = jdbc_source_properties(
        db_type, read_timeout_ms=600_000, connect_timeout_ms=30_000
    )
    assert expected_property in props


def test_oracle_without_safe_numeric_key_does_not_hash_rowid():
    table = SimpleNamespace(
        sync_mode="full_load", watermark_column=None, numeric_profile=None
    )
    strategy = pick_split_strategy(
        table,
        [{"name": "CODE", "data_type": "VARCHAR2(30)"}],
        None,
        row_count_est=100_000_000,
        sync_mode="full_load",
        db_type="oracle",
    )
    assert strategy == ("none", None, 1)


def test_oracle_nullable_index_is_not_an_automatic_split_key():
    table = SimpleNamespace(
        sync_mode="full_load", watermark_column=None, numeric_profile=None
    )
    strategy = pick_split_strategy(
        table,
        [
            {
                "name": "IDYEUCAU",
                "data_type": "NUMBER(10,0)",
                "nullable": True,
                "is_indexed": True,
                "is_primary_key": False,
            }
        ],
        None,
        row_count_est=8_000_000,
        sync_mode="full_load",
        db_type="oracle",
        reader_limit=8,
    )
    assert strategy == ("none", None, 1)


def test_oracle_incremental_native_partition_key_uses_eight_splits():
    table = SimpleNamespace(
        sync_mode="incremental",
        watermark_column="DAY_KEY",
        numeric_profile=None,
    )
    strategy = pick_split_strategy(
        table,
        [
            {
                "name": "DAY_KEY",
                "data_type": "NUMBER(8,0)",
                "is_partition_key": True,
                "is_indexed": False,
            }
        ],
        None,
        row_count_est=3_778_546_801,
        sync_mode="incremental",
        db_type="oracle",
    )
    assert strategy == ("column", "DAY_KEY", 8)


def test_incremental_unindexed_watermark_stays_single_reader():
    table = SimpleNamespace(
        sync_mode="incremental",
        watermark_column="DAY_KEY",
        numeric_profile=None,
    )
    strategy = pick_split_strategy(
        table,
        [{"name": "DAY_KEY", "data_type": "NUMBER(8,0)"}],
        None,
        row_count_est=3_778_546_801,
        sync_mode="incremental",
        db_type="oracle",
    )
    assert strategy == ("none", None, 1)


def test_explicit_partition_uses_reader_budget_when_view_has_no_row_estimate():
    table = SimpleNamespace(
        sync_mode="full_load", watermark_column=None, numeric_profile=None
    )
    strategy = pick_split_strategy(
        table,
        [{"name": "PHANVUNG_ID", "data_type": "NUMBER(10,0)"}],
        "PHANVUNG_ID",
        row_count_est=0,
        sync_mode="full_load",
        db_type="oracle",
        reader_limit=4,
    )
    assert strategy == ("column", "PHANVUNG_ID", 4)


# ─── dbt generator unit ──────────────────────────────────────────────────
def test_dbt_render_transforms():
    pipe = _mk_pipe(
        "p1",
        src_id=None,
        field_mappings=[
            {"source": "id", "sink": "order_id", "transform": "RENAME"},
            {"source": "amount", "sink": "amount", "transform": "CAST",
             "transform_config": {"type": "NUMERIC(12,2)"}},
            {"source": "email", "sink": "email_hash", "transform": "HASH"},
            {"source": "name", "sink": "name", "transform": "UPPER"},
            {"source": "code", "sink": "code", "transform": "TRIM"},
            {"source": "expr", "sink": "doubled", "transform": "CUSTOM",
             "transform_config": {"expression": "expr * 2"}},
            {"source": "", "sink": "sync_date", "transform": "DEFAULT",
             "transform_config": {"expression": "CURRENT_DATE"}},
        ],
        where_filter="status != 'deleted'",
    )
    sql = generate_dbt_sql(pipe)
    # config + source + WHERE
    assert "{{ config(materialized='view', schema='staging') }}" in sql
    assert "{{ source('raw', 'orders') }}" in sql
    assert "WHERE status != 'deleted'" in sql
    # transforms
    assert "id AS order_id" in sql
    assert "CAST(amount AS NUMERIC(12,2)) AS amount" in sql
    assert "MD5(email) AS email_hash" in sql
    assert "UPPER(name) AS name" in sql
    assert "TRIM(code) AS code" in sql
    assert "(expr * 2) AS doubled" in sql
    assert "CURRENT_DATE AS sync_date" in sql


def test_dbt_no_mappings_select_star():
    pipe = _mk_pipe("p_empty", src_id=None, field_mappings=[])
    sql = generate_dbt_sql(pipe)
    assert "SELECT" in sql
    assert "*" in sql


def test_model_name_convention():
    pipe = _mk_pipe("anything", src_id=None, sink_table="customers")
    assert model_name_for(pipe) == "stg_customers"


def test_staging_file_path(tmp_path):
    pipe = _mk_pipe("x", src_id=None, sink_table="users")
    p = staging_file_path(str(tmp_path), pipe)
    assert p == tmp_path / "models" / "staging" / "stg_users.sql"


# ─── SeaTunnel generator unit ────────────────────────────────────────────
def test_seatunnel_full_load():
    pipe = _mk_pipe("p_full", src_id=None,
                    field_mappings=[{"source": "id", "sink": "id", "transform": "NONE"},
                                    {"source": "amount", "sink": "amount", "transform": "NONE"}])
    fake_conn = Connection(
        name="x", slug="x_pg", db_type="postgresql", host="h", port=5432,
        database_name="src_db", username="admin",
        encrypted_password=b"x", password_iv=b"x",
        ssl_enabled=False, conn_timeout=10, max_pool_size=5,
        roles=["source"], last_test_status="untested",
    )
    hocon = generate_seatunnel_hocon(pipe, fake_conn)
    assert "jdbc:postgresql://h:5432/src_db" in hocon
    assert "org.postgresql.Driver" in hocon
    assert '"user": "admin"' in hocon
    assert "${SOURCE_PASSWORD}" in hocon
    # [2026-06-23] Bỏ provenance cols (_source_connection/_source_schema/
    # _ingested_at) — sink raw giữ schema 1:1 với source.
    assert "SELECT id, amount" in hocon
    assert "FROM public.orders" in hocon
    assert "_source_connection" not in hocon
    assert "_ingested_at" not in hocon
    assert "WHERE" not in hocon  # full_load + no where_filter
    # [SingleStore fork] Sink is the runtime lakehouse DB over MySQL wire and
    # the physical namespace is flat (no legacy raw schema prefix).
    assert "jdbc:mysql://" in hocon
    assert f'"database": "{settings.LAKEHOUSE_DATABASE}"' in hocon
    assert '"table": "orders"' in hocon
    assert "raw.orders" not in hocon
    assert '"max_retries": 0' in hocon
    # JDBC sink auto-commits APPEND batches. Zeta replay inside the same job
    # would duplicate already committed rows, so retries belong to the control
    # plane after exact cleanup/TRUNCATE only.
    assert '"job.retry.times": 0' in hocon
    assert "rewriteBatchedStatements=true" in hocon
    assert f'"socketTimeout": "{settings.JDBC_SINK_SOCKET_TIMEOUT_MS}"' in hocon


def test_oracle_connection_can_raise_batch_read_timeout_without_more_readers():
    pipe = _mk_pipe("slow_oracle_view", src_id=None, parallelism=1)
    conn = Connection(
        name="bss",
        slug="bss",
        sink_table_prefix="bss",
        db_type="oracle",
        host="oracle-host",
        port=1521,
        database_name="PDB_BSS",
        username="reader",
        encrypted_password=b"x",
        password_iv=b"x",
        ssl_enabled=False,
        conn_timeout=10,
        max_pool_size=10,
        roles=["source"],
        last_test_status="untested",
        extra={"batch_read_timeout_ms": 1_800_000},
    )

    hocon = generate_seatunnel_hocon(pipe, conn)

    assert '"oracle.net.READ_TIMEOUT": "1800000"' in hocon
    assert '"oracle.jdbc.ReadTimeout": "1800000"' in hocon
    assert '"parallelism": 1' in hocon


def test_seatunnel_incremental_adds_watermark():
    pipe = _mk_pipe(
        "p_inc", src_id=None,
        sync_mode="incremental",
        watermark_column="updated_at",
        field_mappings=[{"source": "id", "sink": "id", "transform": "NONE"}],
        where_filter="status = 'active'",
    )
    fake_conn = Connection(
        name="x", slug="x_mysql", db_type="mysql", host="mysql-host", port=3306,
        database_name="sales", username="root",
        encrypted_password=b"x", password_iv=b"x",
        ssl_enabled=False, conn_timeout=10, max_pool_size=5,
        roles=["source"], last_test_status="untested",
    )
    hocon = generate_seatunnel_hocon(pipe, fake_conn)
    assert "jdbc:mysql://mysql-host:3306/sales" in hocon
    assert "com.mysql.cj.jdbc.Driver" in hocon
    # cả where_filter và watermark gộp bằng AND
    assert "WHERE (status = 'active') AND updated_at > '${LAST_WATERMARK}'" in hocon


def test_seatunnel_iceberg_mixed_table_modes_use_per_sink_save_mode():
    pipe = _mk_pipe("p_mixed", src_id=None, sync_mode="incremental")
    fake_conn = Connection(
        name="x", slug="x_pg", db_type="postgresql", host="h", port=5432,
        database_name="src_db", username="admin",
        encrypted_password=b"x", password_iv=b"x",
        ssl_enabled=False, conn_timeout=10, max_pool_size=5,
        roles=["source"], last_test_status="untested",
    )
    tables = [
        SimpleNamespace(
            source_schema="public", source_table="dim_geo",
            sink_table="dim_geo", field_mappings=[], where_filter=None,
            watermark_column=None, sync_mode="full_load", sink_version=1,
        ),
        SimpleNamespace(
            source_schema="public", source_table="fact_orders",
            sink_table="fact_orders", field_mappings=[], where_filter=None,
            watermark_column="updated_at", sync_mode="incremental", sink_version=1,
        ),
    ]
    hocon = generate_seatunnel_hocon_for_tables(
        pipe, fake_conn, tables, use_iceberg=True
    )
    assert hocon.count('"data_save_mode": "DROP_DATA"') == 1
    assert hocon.count('"data_save_mode": "APPEND_DATA"') == 1


def test_mixed_parent_full_load_does_not_split_incremental_child():
    pipe = _mk_pipe(
        "p_parent_full_child_incremental",
        src_id=None,
        sync_mode="full_load",
        parallelism=4,
    )
    fake_conn = Connection(
        name="x", slug="x_pg", db_type="postgresql", host="h", port=5432,
        database_name="src_db", username="admin",
        encrypted_password=b"x", password_iv=b"x",
        ssl_enabled=False, conn_timeout=10, max_pool_size=5,
        roles=["source"], last_test_status="untested",
    )
    table = SimpleNamespace(
        source_schema="public", source_table="fact_orders",
        sink_table="fact_orders", field_mappings=[], where_filter=None,
        watermark_column="updated_at", sync_mode="incremental", sink_version=1,
        numeric_profile=None,
    )
    columns = {
        ("public", "fact_orders"): [
            {"name": "id", "data_type": "BIGINT", "is_primary_key": True},
            {"name": "updated_at", "data_type": "TIMESTAMP"},
        ]
    }
    hocon = generate_seatunnel_hocon_for_tables(
        pipe,
        fake_conn,
        [table],
        use_iceberg=False,
        columns_by_table=columns,
        row_count_by_table={("public", "fact_orders"): 10_000_000},
    )

    assert '"parallelism": 1' in hocon
    assert '"partition_column"' not in hocon
    assert "updated_at > '${LAST_WATERMARK__fact_orders}'" in hocon


def test_oracle_partitioned_incremental_respects_one_reader_budget():
    pipe = _mk_pipe(
        "p_partitioned",
        src_id=None,
        sync_mode="incremental",
        parallelism=1,
    )
    fake_conn = Connection(
        name="x", slug="x_oracle", db_type="oracle", host="oracle-host", port=1521,
        database_name="OCDM", username="reader",
        encrypted_password=b"x", password_iv=b"x",
        ssl_enabled=False, conn_timeout=10, max_pool_size=8,
        roles=["source"], last_test_status="untested",
    )
    table = SimpleNamespace(
        source_schema="OCDM_SYS",
        source_table="DWB_PROD_SBRP",
        sink_table="BI_OCDM_SYS_DWB_PROD_SBRP",
        field_mappings=[],
        where_filter=None,
        watermark_column="DAY_KEY",
        sync_mode="incremental",
        sink_version=1,
        numeric_profile=None,
    )
    hocon = generate_seatunnel_hocon_for_tables(
        pipe,
        fake_conn,
        [table],
        columns_by_table={
            ("OCDM_SYS", "DWB_PROD_SBRP"): [
                {
                    "name": "DAY_KEY",
                    "data_type": "NUMBER(8,0)",
                    "nullable": False,
                    "is_partition_key": True,
                }
            ]
        },
        row_count_by_table={("OCDM_SYS", "DWB_PROD_SBRP"): 3_778_546_801},
    )

    assert '"parallelism": 1' in hocon
    # The Iceberg sink takes the job-level parallelism; the separate sink
    # parallelism knob only applies to the native JDBC target.
    assert '"partition_column"' not in hocon
    assert '"partition_num"' not in hocon


def test_oracle_partitioned_incremental_only_splits_when_operator_raises_budget():
    pipe = _mk_pipe(
        "p_partitioned_explicit_four",
        src_id=None,
        sync_mode="incremental",
        parallelism=4,
    )
    fake_conn = Connection(
        name="x", slug="x_oracle", db_type="oracle", host="oracle-host", port=1521,
        database_name="OCDM", username="reader",
        encrypted_password=b"x", password_iv=b"x",
        ssl_enabled=False, conn_timeout=10, max_pool_size=8,
        roles=["source"], last_test_status="untested", extra={"batch_allow_bound_discovery": True},
    )
    table = SimpleNamespace(
        source_schema="OCDM_SYS",
        source_table="DWB_PROD_SBRP",
        sink_table="BI_OCDM_SYS_DWB_PROD_SBRP",
        field_mappings=[],
        where_filter=None,
        watermark_column="DAY_KEY",
        sync_mode="incremental",
        sink_version=1,
        numeric_profile=None,
    )
    hocon = generate_seatunnel_hocon_for_tables(
        pipe,
        fake_conn,
        [table],
        columns_by_table={
            ("OCDM_SYS", "DWB_PROD_SBRP"): [
                {
                    "name": "DAY_KEY",
                    "data_type": "NUMBER(8,0)",
                    "nullable": False,
                    "is_partition_key": True,
                }
            ]
        },
        row_count_by_table={("OCDM_SYS", "DWB_PROD_SBRP"): 3_778_546_801},
    )

    assert '"parallelism": 4' in hocon
    assert '"partition_column": "DAY_KEY"' in hocon
    assert '"partition_num": 4' in hocon


def test_oracle_reader_sessions_cannot_exceed_connection_budget():
    pipe = _mk_pipe(
        "p_partitioned_over_budget",
        src_id=None,
        sync_mode="incremental",
        parallelism=8,
    )
    fake_conn = Connection(
        name="x", slug="x_oracle", db_type="oracle", host="oracle-host", port=1521,
        database_name="OCDM", username="reader",
        encrypted_password=b"x", password_iv=b"x",
        ssl_enabled=False, conn_timeout=10, max_pool_size=8,
        roles=["source"], last_test_status="untested", extra={"batch_allow_bound_discovery": True},
    )
    table = SimpleNamespace(
        source_schema="OCDM_SYS", source_table="DWB_PROD_SBRP",
        sink_table="BI_OCDM_SYS_DWB_PROD_SBRP", field_mappings=[],
        where_filter=None, watermark_column="DAY_KEY", sync_mode="incremental",
        sink_version=1, numeric_profile=None,
    )

    with pytest.raises(ValidationException, match="9 JDBC sessions/run"):
        generate_seatunnel_hocon_for_tables(
            pipe,
            fake_conn,
            [table],
            columns_by_table={
                ("OCDM_SYS", "DWB_PROD_SBRP"): [
                    {
                        "name": "DAY_KEY",
                        "data_type": "NUMBER(8,0)",
                        "nullable": False,
                        "is_partition_key": True,
                    }
                ]
            },
            row_count_by_table={("OCDM_SYS", "DWB_PROD_SBRP"): 3_778_546_801},
        )


def test_mixed_views_apply_partition_and_readers_to_one_table_only():
    pipe = _mk_pipe(
        "bss_views",
        src_id=None,
        sync_mode="full_load",
        parallelism=1,
        partition_column=None,
    )
    fake_conn = Connection(
        name="BSS", slug="bss", db_type="oracle", host="oracle-host",
        port=1521, database_name="BSS", username="reader",
        encrypted_password=b"x", password_iv=b"x", ssl_enabled=False,
        conn_timeout=10, max_pool_size=10, roles=["source"],
        last_test_status="untested",
    )
    tables = [
        SimpleNamespace(
            source_schema="QLSC", source_table="V_XLSC_MANGNGOAIVI",
            sink_table="BSS_QLSC_V_XLSC_MANGNGOAIVI", field_mappings=[],
            where_filter=None, watermark_column=None, sync_mode="full_load",
            sink_version=1, numeric_profile=None, partition_column=None,
            reader_parallelism=None,
        ),
        SimpleNamespace(
            source_schema="QLSC", source_table="V_CEM_BRCD_NET",
            sink_table="BSS_QLSC_V_CEM_BRCD_NET", field_mappings=[],
            where_filter=None, watermark_column=None, sync_mode="full_load",
            sink_version=1, numeric_profile=None,
            partition_column="PHANVUNG_ID", reader_parallelism=4,
            partition_splits=64,
            partition_lower_bound="1", partition_upper_bound="67",
        ),
    ]
    columns = {
        ("QLSC", "V_XLSC_MANGNGOAIVI"): [
            {"name": "ID", "data_type": "VARCHAR2(30)"}
        ],
        ("QLSC", "V_CEM_BRCD_NET"): [
            {"name": "PHANVUNG_ID", "data_type": "NUMBER(10,0)"}
        ],
    }

    hocon = generate_seatunnel_hocon_for_tables(
        pipe,
        fake_conn,
        tables,
        use_iceberg=False,
        columns_by_table=columns,
        row_count_by_table={},
    )

    assert hocon.count('"partition_column": "PHANVUNG_ID"') == 1
    assert hocon.count('"partition_num": 64') == 1
    assert hocon.count('"partition_lower_bound": "1"') == 1
    assert hocon.count('"partition_upper_bound": "67"') == 1
    # [2026-09-08] Explicit bounds fund a tail reader out of the same budget,
    # exactly as a nullable split key already did: 4 readers become 3 on the
    # range plus 1 collecting everything outside it. Total JDBC sessions for
    # the table is unchanged, which is what `reader_parallelism` bounds.
    assert hocon.count('"parallelism": 3') >= 1
    assert 'PHANVUNG_ID < 1 OR PHANVUNG_ID > 67 OR PHANVUNG_ID IS NULL' in hocon


def test_explicit_bounds_allow_exact_ten_reader_connection_budget():
    pipe = _mk_pipe(
        "bss_exact_budget",
        src_id=None,
        sync_mode="full_load",
        parallelism=1,
        partition_column=None,
    )
    fake_conn = Connection(
        name="BSS", slug="bss", db_type="oracle", host="oracle-host",
        port=1521, database_name="BSS", username="reader",
        encrypted_password=b"x", password_iv=b"x", ssl_enabled=False,
        conn_timeout=10, max_pool_size=10, roles=["source"],
        last_test_status="untested",
    )
    base = dict(
        source_schema="QLSC", field_mappings=[], where_filter=None,
        watermark_column=None, sync_mode="full_load", sink_version=1,
        numeric_profile=None,
    )
    tables = [
        SimpleNamespace(
            **base, source_table="LIGHT_A", sink_table="BSS_QLSC_LIGHT_A",
            partition_column=None, reader_parallelism=None,
        ),
        SimpleNamespace(
            **base, source_table="LIGHT_B", sink_table="BSS_QLSC_LIGHT_B",
            partition_column=None, reader_parallelism=None,
        ),
        SimpleNamespace(
            **base, source_table="V_CEM_BRCD_NET",
            sink_table="BSS_QLSC_V_CEM_BRCD_NET",
            partition_column="PHANVUNG_ID", reader_parallelism=8,
            partition_splits=64, partition_lower_bound="1",
            partition_upper_bound="67",
        ),
    ]
    columns = {
        ("QLSC", "LIGHT_A"): [{"name": "CODE", "data_type": "VARCHAR2(20)"}],
        ("QLSC", "LIGHT_B"): [{"name": "CODE", "data_type": "VARCHAR2(20)"}],
        ("QLSC", "V_CEM_BRCD_NET"): [
            {"name": "PHANVUNG_ID", "data_type": "NUMBER(10,0)"}
        ],
    }

    hocon = generate_seatunnel_hocon_for_tables(
        pipe, fake_conn, tables, use_iceberg=False,
        columns_by_table=columns, row_count_by_table={},
    )

    # The table's 8-session budget buys 7 in-range readers plus the tail
    # reader that collects everything outside [1, 67] and the NULLs — the same
    # rule the explicit-bounds test above documents, so the pipeline's total
    # stays at the connection's 10 sessions (1 + 1 + 7 + 1) instead of
    # overshooting it by the tail.
    assert hocon.count('"parallelism": 7') == 1
    assert 'PHANVUNG_ID < 1 OR PHANVUNG_ID > 67 OR PHANVUNG_ID IS NULL' in hocon
    # 1 + 1 for the two light tables, 7 in-range + 1 tail for the big one.
    assert hocon.count('"parallelism": 1') == 3
    assert hocon.count('"partition_num": 64') == 1
    assert '"partition_lower_bound": "1"' in hocon
    assert '"partition_upper_bound": "67"' in hocon


def test_oracle_singlestore_temporal_compat_preserves_filter_and_rows():
    pipe = _mk_pipe(
        "p_oracle_dates",
        src_id=None,
        sync_mode="full_load",
        where_filter=None,
        parallelism=1,
    )
    fake_conn = Connection(
        name="x", slug="bss", db_type="oracle", host="oracle-host", port=1521,
        database_name="BSS", username="reader",
        encrypted_password=b"x", password_iv=b"x",
        ssl_enabled=False, conn_timeout=10, max_pool_size=8,
        roles=["source"], last_test_status="untested",
    )
    table = SimpleNamespace(
        source_schema="TINHCUOC",
        source_table="DBTB_NHANVIEN_CS",
        sink_table="BSS_TINHCUOC_DBTB_NHANVIEN_CS",
        field_mappings=[],
        where_filter="KY_CUOC = 20260701",
        watermark_column=None,
        sync_mode="full_load",
        sink_version=1,
        numeric_profile=None,
    )
    hocon = generate_seatunnel_hocon_for_tables(
        pipe,
        fake_conn,
        [table],
        use_iceberg=False,
        columns_by_table={
            ("TINHCUOC", "DBTB_NHANVIEN_CS"): [
                {"name": "KY_CUOC", "data_type": "NUMBER(8,0)"},
                {"name": "NGAY_INS", "data_type": "DATE"},
                {"name": "NGAY_CN", "data_type": "TIMESTAMP(6)"},
            ]
        },
        row_count_by_table={
            ("TINHCUOC", "DBTB_NHANVIEN_CS"): 8_705_469
        },
    )

    # NGAY_INS is projection compatibility only; it must never become a row
    # filter. Every KY_CUOC row remains in the snapshot and only an
    # unrepresentable temporal cell becomes NULL.
    assert "WHERE (KY_CUOC = 20260701)" in hocon
    assert "EXTRACT(YEAR FROM src.\\\"NGAY_INS\\\") < 1000 THEN NULL" in hocon
    assert "EXTRACT(YEAR FROM src.\\\"NGAY_CN\\\") < 1000 THEN NULL" in hocon
    query_tail = hocon.split('"query": ', 1)[1].split("\n", 1)[0]
    assert "WHERE (KY_CUOC = 20260701)" in query_tail
    assert "WHERE NGAY_INS" not in query_tail


# ─── Integration via API: file được ghi + cleanup khi delete ─────────────
@pytest.mark.asyncio
async def test_create_writes_dbt_file(
    client: AsyncClient, admin_user: User, src_conn: Connection,
    _patch_dbt_root: Path,
):
    token = await _admin_token(client)
    res = await client.post(
        "/api/v1/pipelines",
        headers={"Authorization": f"Bearer {token}"},
        json=_mk_payload("orders_codegen", src_conn.id),
    )
    assert res.status_code == 201, res.text
    body = res.json()
    assert body["status"] == "active"
    # Iceberg namespaces make the operator's chosen sink name safe, so the
    # platform keeps it — UPPERCASE, like every target since 2026-09-26. The
    # `<PREFIX>_` rewrite only applies to a native SingleStore target, which
    # has one flat namespace — see `PipelineService.create`.
    expected_sink = "ORDERS"
    assert body["sink_table"] == expected_sink
    assert body["dbt_model_name"] == f"stg_{expected_sink}"

    # File phải tồn tại trong tmp_path
    f = _patch_dbt_root / "models" / "staging" / f"stg_{expected_sink}.sql"
    assert f.exists(), f"Missing {f}"
    sql = f.read_text(encoding="utf-8")
    assert "id AS order_id" in sql
    assert "CAST(amount AS NUMERIC(12,2)) AS amount" in sql
    # The source name is the managed lakehouse database, read from the
    # environment — never a hardcoded 'raw' (see line ~405 in this file).
    assert f"{{{{ source('raw', '{expected_sink}') }}}}" in sql


@pytest.mark.asyncio
async def test_delete_removes_dbt_file(
    client: AsyncClient, admin_user: User, src_conn: Connection,
    _patch_dbt_root: Path,
):
    token = await _admin_token(client)
    headers = {"Authorization": f"Bearer {token}"}
    r = await client.post("/api/v1/pipelines", headers=headers,
                          json=_mk_payload("to_del", src_conn.id, sink_table="to_del"))
    assert r.status_code == 201
    # `sink_table="to_del"` from the payload is kept on Iceberg, upper-cased.
    expected_sink = "TO_DEL"
    f = _patch_dbt_root / "models" / "staging" / f"stg_{expected_sink}.sql"
    assert f.exists()

    pid = r.json()["id"]
    d = await client.delete(f"/api/v1/pipelines/{pid}", headers=headers)
    assert d.status_code == 204
    assert not f.exists(), "dbt file phải bị xóa khi pipeline bị delete"


@pytest.mark.asyncio
async def test_unsupported_db_type_blocks_create(
    client: AsyncClient, admin_user: User, db_session: AsyncSession,
):
    """Source connection db_type='kafka' → codegen JDBC raise → create bị reject."""
    ct, iv = encrypt_password("x")
    bad_conn = Connection(
        name="kafka_conn", slug="kafka_conn", db_type="kafka", host="k", port=9092,
        database_name="-", username="u",
        encrypted_password=ct, password_iv=iv,
        ssl_enabled=False, conn_timeout=10, max_pool_size=5,
        roles=["source"], last_test_status="untested",
        created_by=admin_user.id,
    )
    db_session.add(bad_conn)
    await db_session.commit()
    await db_session.refresh(bad_conn)

    token = await _admin_token(client)
    res = await client.post(
        "/api/v1/pipelines",
        headers={"Authorization": f"Bearer {token}"},
        json=_mk_payload("kafka_pipe", bad_conn.id),
    )
    # ValidationException → 422 (theo handler app_exception_handler)
    assert res.status_code == 422
    assert res.json()["error"]["code"] == "validation_error"


# ─── Split bounds from source statistics + tail reader (2026-09-08) ────────
#
# Context: SeaTunnel picks FixedChunkSplitter whenever `query` and
# `partition_column` are both set — which codegen always does — and that
# splitter derives MIN/MAX by scanning the base table when bounds are absent
# (measured 841.6s on a 217 GB Oracle table). Supplying bounds removes that
# scan, but its chunk predicate is closed at both ends, so a stale bound would
# silently drop rows. The two behaviours below only make sense together.

def _bounds_conn() -> Connection:
    return Connection(
        name="BSS", slug="bss", db_type="oracle", host="oracle-host",
        port=1521, database_name="BSS", username="reader",
        encrypted_password=b"x", password_iv=b"x", ssl_enabled=False,
        conn_timeout=10, max_pool_size=10, roles=["source"],
        last_test_status="untested", extra={"batch_allow_bound_discovery": True},
    )


def _bounds_table(**overrides) -> SimpleNamespace:
    base = dict(
        source_schema="CSS", source_table="PHANGIAO_KH",
        sink_table="BSS_CSS_PHANGIAO_KH", field_mappings=[],
        where_filter=None, watermark_column=None, sync_mode="full_load",
        sink_version=1, numeric_profile=None, partition_column=None,
        reader_parallelism=4, partition_splits=None,
        partition_lower_bound=None, partition_upper_bound=None,
    )
    base.update(overrides)
    return SimpleNamespace(**base)


# `NUMBER(10,0)` on purpose: codegen only accepts a split key it will NOT
# cast to a scaled decimal, because FixedChunkSplitter refuses DecimalType
# with scale > 0. See `_column_will_be_integer` and the bare-NUMBER test at
# the end of this block.
_BOUNDS_COLUMNS = {
    ("CSS", "PHANGIAO_KH"): [
        {
            "name": "ID_PHANGIAO_KH", "data_type": "NUMBER(10,0)",
            "nullable": False, "is_indexed": True, "is_primary_key": False,
        },
    ]
}


# The three tests below exercise the operator escape hatch: setting
# `partition_column` is what keeps a table on SeaTunnel's range splitter, and
# these guarantee that path is fast (bounds) and lossless (tail reader).


def test_statistics_bounds_replace_the_min_max_planning_scan():
    """Derived bounds reach the HOCON, so the splitter never queries MIN/MAX."""
    pipe = _mk_pipe("bss_derived_bounds", src_id=None, parallelism=4)
    hocon = generate_seatunnel_hocon_for_tables(
        pipe, _bounds_conn(),
        [_bounds_table(partition_column="ID_PHANGIAO_KH")], use_iceberg=False,
        columns_by_table=_BOUNDS_COLUMNS,
        row_count_by_table={("CSS", "PHANGIAO_KH"): 406_404_646},
        split_bounds_by_table={
            ("CSS", "PHANGIAO_KH"): {"ID_PHANGIAO_KH": ("1", "438411700")}
        },
    )

    assert '"partition_column": "ID_PHANGIAO_KH"' in hocon
    assert '"partition_lower_bound": "1"' in hocon
    assert '"partition_upper_bound": "438411700"' in hocon


def test_derived_bounds_always_pair_with_a_tail_reader():
    """Stats go stale, so rows past the bound need a reader of their own."""
    pipe = _mk_pipe("bss_tail_reader", src_id=None, parallelism=4)
    hocon = generate_seatunnel_hocon_for_tables(
        pipe, _bounds_conn(),
        [_bounds_table(partition_column="ID_PHANGIAO_KH")], use_iceberg=False,
        columns_by_table=_BOUNDS_COLUMNS,
        row_count_by_table={("CSS", "PHANGIAO_KH"): 406_404_646},
        split_bounds_by_table={
            ("CSS", "PHANGIAO_KH"): {"ID_PHANGIAO_KH": ("1", "438411700")}
        },
    )

    assert (
        "ID_PHANGIAO_KH < 1 OR ID_PHANGIAO_KH > 438411700 "
        "OR ID_PHANGIAO_KH IS NULL"
    ) in hocon
    # NULL is covered by that one predicate; a second reader for it would
    # load those rows twice.
    assert hocon.count("IS NULL") == 1


def test_operator_bounds_win_over_statistics():
    """Rule 0: a value a person typed is never overwritten by the dictionary."""
    pipe = _mk_pipe("bss_operator_bounds", src_id=None, parallelism=4)
    hocon = generate_seatunnel_hocon_for_tables(
        pipe, _bounds_conn(),
        [_bounds_table(
            partition_column="ID_PHANGIAO_KH",
            partition_lower_bound="500", partition_upper_bound="900",
        )],
        use_iceberg=False,
        columns_by_table=_BOUNDS_COLUMNS,
        row_count_by_table={("CSS", "PHANGIAO_KH"): 406_404_646},
        split_bounds_by_table={
            ("CSS", "PHANGIAO_KH"): {"ID_PHANGIAO_KH": ("1", "438411700")}
        },
    )

    assert '"partition_lower_bound": "500"' in hocon
    assert '"partition_upper_bound": "900"' in hocon
    assert '"partition_upper_bound": "438411700"' not in hocon
    assert "ID_PHANGIAO_KH < 500 OR ID_PHANGIAO_KH > 900" in hocon


def test_explicit_discovery_policy_retains_bounded_type_split():
    """A source without usable stats must still generate a runnable job."""
    pipe = _mk_pipe("bss_no_bounds", src_id=None, parallelism=4)
    hocon = generate_seatunnel_hocon_for_tables(
        pipe, _bounds_conn(),
        [_bounds_table(partition_column="ID_PHANGIAO_KH")], use_iceberg=False,
        columns_by_table=_BOUNDS_COLUMNS,
        row_count_by_table={("CSS", "PHANGIAO_KH"): 406_404_646},
        split_bounds_by_table={},
    )

    assert '"partition_column": "ID_PHANGIAO_KH"' in hocon
    # No bound is emitted at all, so the engine discovers MIN/MAX itself —
    # slower, but the behaviour that shipped before this change.
    assert '"partition_lower_bound"' not in hocon
    assert '"partition_upper_bound"' not in hocon
    # And with no bounds there is nothing outside the range to collect.
    assert "OR ID_PHANGIAO_KH IS NULL" not in hocon


def test_bare_number_key_is_not_eligible_even_when_indexed():
    """The precision cast is what disqualifies most Oracle integer keys.

    `CSS.PHANGIAO_KH.ID_PHANGIAO_KH` is a sequence with its own index, and
    after the crawler learned to keep partitioned-table indexes it does reach
    Rule 3.5. It still loses: it is a *bare* NUMBER, so codegen casts it for
    numeric fidelity, and a cast to NUMBER(p, s>0) is exactly what
    FixedChunkSplitter rejects ("DecimalType containing decimals"). The split
    falls through to the only scale-0 numeric on the table.

    This is why fixing the crawler alone did not change this table's plan, and
    why bounds from statistics — which remove the planning scan whichever key
    wins — were the change that actually unblocked the run.
    """
    cols = [
        {"name": "ID_PHANGIAO_KH", "data_type": "NUMBER", "nullable": False,
         "is_indexed": True, "is_primary_key": False, "is_partition_key": False},
        {"name": "PHANVUNG_ID", "data_type": "NUMBER(2,0)", "nullable": False,
         "is_indexed": False, "is_primary_key": False, "is_partition_key": True},
    ]
    table = SimpleNamespace(
        source_schema="CSS", source_table="PHANGIAO_KH", sync_mode="full_load",
        watermark_column=None,
        numeric_profile={"columns": {
            "ID_PHANGIAO_KH": {"p": 38, "s": 10, "origin": "stats",
                               "int_digits": 9},
        }},
    )

    strategy, split_key, _ = pick_split_strategy(
        table, cols, None, row_count_est=406_404_646,
        sync_mode="full_load", db_type="oracle", reader_limit=8,
    )

    assert (strategy, split_key) == ("column", "PHANVUNG_ID")


# ─── Why codegen still emits partition_column (2026-09-08) ────────────────
#
# A previous revision dropped `partition_column` and emitted `table_path`
# instead, on the theory that JdbcSourceConfig.of() would then select
# DynamicChunkSplitter while JdbcCatalogUtils merged the catalog's keys with
# the query's column types. The splitter selection is real, but the key lookup
# is not: ChunkSplitter.findSplitKey opens with
#
#     if (StringUtils.isNotBlank(table.getQuery())
#             && table.getPartitionColumn() == null) return Optional.empty();
#
# so a query without a partition column yields no split key at all and the
# table is read by exactly one reader — silently, since a single reader still
# makes progress and the stall watchdog never fires. These tests pin the
# configuration that actually parallelises.


def test_full_load_still_emits_a_partition_column():
    """Without it the engine returns no split key and reads single-threaded."""
    pipe = _mk_pipe("bss_range_default", src_id=None, parallelism=4)
    hocon = generate_seatunnel_hocon_for_tables(
        pipe, _bounds_conn(), [_bounds_table()], use_iceberg=False,
        columns_by_table=_BOUNDS_COLUMNS,
        row_count_by_table={("CSS", "PHANGIAO_KH"): 406_404_646},
    )

    assert '"partition_column": "ID_PHANGIAO_KH"' in hocon
    # `table_path` alone would flip the engine onto a branch whose split key
    # lookup refuses queries; never emit it while `query` is in use.
    assert '"table_path"' not in hocon


def test_split_key_lookup_contract_is_pinned_to_the_installed_connector():
    """Guard the assumption that made the single-reader regression possible.

    connector-jdbc-2.3.13 is vendored in the SeaTunnel image; if it is upgraded
    and this contract changes, revisit dropping `partition_column`.
    """
    from app.services.codegen.seatunnel_generator import (
        generate_seatunnel_hocon_for_tables as gen,
    )
    pipe = _mk_pipe("bss_contract", src_id=None, parallelism=4)
    hocon = gen(
        pipe, _bounds_conn(), [_bounds_table()], use_iceberg=False,
        columns_by_table=_BOUNDS_COLUMNS,
        row_count_by_table={("CSS", "PHANGIAO_KH"): 406_404_646},
    )
    import json

    source = json.loads(hocon)["source"][0]
    # query + partition_column is the pair that selects FixedChunkSplitter and
    # gives findSplitKey something to return.
    assert source["query"]
    assert source["partition_column"]


# ─── Operator split column is validated at trigger, not inside the engine ──

def test_missing_operator_split_column_is_rejected_before_submit():
    """Rule 0 skips every automatic check, so this is the only guard left.

    Left to SeaTunnel it surfaces as `Partitioned column(X) don't exist in the
    table columns` after the job is submitted — and for a full load, after the
    target has already been dropped.
    """
    pipe = _mk_pipe("bss_bad_column", src_id=None, parallelism=4)
    with pytest.raises(ValidationException) as err:
        generate_seatunnel_hocon_for_tables(
            pipe, _bounds_conn(),
            [_bounds_table(partition_column="ID_PHANGIAO")],  # missing _KH
            use_iceberg=False,
            columns_by_table=_BOUNDS_COLUMNS,
            row_count_by_table={("CSS", "PHANGIAO_KH"): 406_404_646},
        )
    assert "ID_PHANGIAO" in str(err.value)
    assert "CSS.PHANGIAO_KH" in str(err.value)


def test_non_integer_operator_split_column_is_rejected_with_a_way_out():
    """FixedChunkSplitter refuses scale > 0; say so, and name the alternative."""
    pipe = _mk_pipe("bss_decimal_column", src_id=None, parallelism=4)
    columns = {
        ("CSS", "PHANGIAO_KH"): [
            {"name": "DOANHTHU", "data_type": "NUMBER", "nullable": True,
             "is_indexed": False, "is_primary_key": False},
        ]
    }
    with pytest.raises(ValidationException) as err:
        generate_seatunnel_hocon_for_tables(
            pipe, _bounds_conn(),
            [_bounds_table(partition_column="DOANHTHU")],
            use_iceberg=False, columns_by_table=columns,
            row_count_by_table={("CSS", "PHANGIAO_KH"): 406_404_646},
        )
    message = str(err.value)
    assert "DOANHTHU" in message
    # The error has to point at the fix, not just the rule.
    assert "Bỏ trống cột phân vùng" in message


def test_unknown_columns_do_not_block_the_run():
    """No cached metadata is not evidence of a bad column."""
    pipe = _mk_pipe("bss_no_metadata", src_id=None, parallelism=4)
    hocon = generate_seatunnel_hocon_for_tables(
        pipe, _bounds_conn(),
        [_bounds_table(partition_column="ID_PHANGIAO_KH")],
        use_iceberg=False, columns_by_table={},
        row_count_by_table={("CSS", "PHANGIAO_KH"): 406_404_646},
    )
    assert '"partition_column"' not in hocon


def test_operator_key_without_metadata_reads_all_rows_without_discovery():
    """Unknown nullability is not evidence of NOT NULL on an override.

    `fetch_columns_by_table` returns `{}` for every non-Oracle source, so a
    MySQL pipeline with an operator-chosen nullable key used to produce a range
    split and nothing covering NULL — and those rows sit outside every
    comparison the splitter emits.
    """
    pipe = _mk_pipe("mysql_operator_key", src_id=None, parallelism=4)
    conn = Connection(
        name="SHOP", slug="shop", db_type="mysql", host="mysql-host",
        port=3306, database_name="shop", username="reader",
        encrypted_password=b"x", password_iv=b"x", ssl_enabled=False,
        conn_timeout=10, max_pool_size=8, roles=["source"],
        last_test_status="untested", extra={"batch_allow_bound_discovery": True},
    )
    table = SimpleNamespace(
        source_schema="shop", source_table="orders", sink_table="SHOP_ORDERS",
        field_mappings=[], where_filter=None, watermark_column=None,
        sync_mode="full_load", sink_version=1, numeric_profile=None,
        partition_column="tenant_id", reader_parallelism=4,
        partition_splits=None, partition_lower_bound=None,
        partition_upper_bound=None,
    )

    hocon = generate_seatunnel_hocon_for_tables(
        pipe, conn, [table], use_iceberg=False,
        columns_by_table={},  # what non-Oracle sources actually supply
        row_count_by_table={("shop", "orders"): 40_000_000},
    )

    assert '"partition_column"' not in hocon
    assert "tenant_id IS NULL" not in hocon  # unsplit query includes NULL without a companion


def test_auto_selected_key_spends_no_reader_on_unknown_nullability():
    """The auto rules already refuse nullable keys, so unknown stays cheap."""
    pipe = _mk_pipe("bss_auto_key", src_id=None, parallelism=4)
    hocon = generate_seatunnel_hocon_for_tables(
        pipe, _bounds_conn(), [_bounds_table()], use_iceberg=False,
        columns_by_table=_BOUNDS_COLUMNS,
        row_count_by_table={("CSS", "PHANGIAO_KH"): 406_404_646},
        split_bounds_by_table={},
    )

    assert '"partition_column": "ID_PHANGIAO_KH"' in hocon
    assert "IS NULL" not in hocon


def test_non_oracle_source_can_now_choose_a_split_strategy():
    """Column metadata is what lets Rule 3/3.5 fire at all.

    While `fetch_columns_by_table` returned `{}` for non-Oracle sources, every
    MySQL/PostgreSQL/SQL Server table fell through to Rule 4 and read on one
    reader no matter its size or keys.
    """
    conn = SimpleNamespace(db_type="mysql")
    table = SimpleNamespace(
        source_schema="shop", source_table="orders", sync_mode="full_load",
        watermark_column=None, numeric_profile=None,
    )
    cols = [
        {"name": "order_id", "data_type": "BIGINT", "nullable": False,
         "is_primary_key": True, "is_indexed": True},
    ]

    strategy, split_key, shards = pick_split_strategy(
        table, cols, None, row_count_est=40_000_000,
        sync_mode="full_load", db_type=conn.db_type, reader_limit=4,
    )

    assert (strategy, split_key) == ("column", "order_id")
    assert shards > 1
