"""Pipeline CRUD tests (M2-B Phase 3.1).

Scope:
- CRUD: list/create/get/update/delete (admin+de)
- Validation: cdc → 422, incremental thiếu watermark → 400, cron thiếu cron_expression → 400
- FK: source_connection_id không tồn tại → 404
- Conflict: trùng tên → 409
- RBAC: DA / Business 403; unauthenticated 401
- Lifecycle: status='active' → block update config (chỉ status đổi được)
"""
import uuid

import pytest
import pytest_asyncio
from httpx import AsyncClient
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import settings
from app.core.security import encrypt_password, hash_password
from app.models.connection import Connection
from app.models.pipeline import Pipeline
from app.models.pipeline_table import PipelineTable
from app.models.user import User


# ─── Autouse: redirect dbt codegen ra tmp_path để KHÔNG đụng repo thật ───
@pytest.fixture(autouse=True)
def _patch_dbt_root(tmp_path, monkeypatch):
    monkeypatch.setattr(settings, "DBT_PROJECT_DIR", str(tmp_path))
    from app.services import singlestore_target_guard
    async def empty_target_catalog(_names):
        return []
    monkeypatch.setattr(singlestore_target_guard, "existing_managed_tables", empty_target_catalog)
    monkeypatch.setattr(settings, "LAKEHOUSE_URL", "mysql://test:test@unreachable-test-target:3306/batch_test")
    monkeypatch.setattr(settings, "STARROCKS_URL", "mysql://test:test@unreachable-test-target:3306/batch_test")
    return tmp_path


# ─── Helpers ─────────────────────────────────────────────────────────────
async def _login(client: AsyncClient, username: str, password: str) -> str:
    res = await client.post(
        "/api/v1/auth/login", json={"username": username, "password": password}
    )
    assert res.status_code == 200, res.text
    return res.json()["access_token"]


async def _admin_token(client: AsyncClient) -> str:
    return await _login(client, "admin", "Admin@123456")


@pytest_asyncio.fixture
async def da_user(db_session: AsyncSession) -> User:
    u = User(
        username="da_user",
        email="da@example.com",
        full_name="Data Analyst",
        hashed_password=hash_password("Dapass@123"),
        roles=["da"],
        is_active=True,
    )
    db_session.add(u)
    await db_session.commit()
    await db_session.refresh(u)
    return u


@pytest_asyncio.fixture
async def src_conn(db_session: AsyncSession, admin_user: User) -> Connection:
    """Tạo 1 source connection (postgresql) để dùng làm source_connection_id."""
    ct, iv = encrypt_password("dummy_pwd")
    c = Connection(
        name="pipe_src_pg",
        slug="pipe_src_pg",
        db_type="postgresql",
        host="postgres",
        port=5432,
        database_name="dataplatform_test",
        username="root",
        encrypted_password=ct,
        password_iv=iv,
        ssl_enabled=False,
        conn_timeout=10,
        max_pool_size=5,
        roles=["source"],
        description="Pipeline test source",
        created_by=admin_user.id,
        last_test_status="untested",
    )
    db_session.add(c)
    await db_session.commit()
    await db_session.refresh(c)
    return c


def _mk_payload(name: str, src_id: uuid.UUID, **overrides) -> dict:
    base = {
        "name": name,
        "description": "Test pipeline",
        "source_connection_id": str(src_id),
        "source_schema": "public",
        "source_table": "orders",
        # Post-072 2-layer: sink_database default = 'raw' (Iceberg namespace).
        # "datalake" was pre-mig-072 placeholder, no longer matches generator.
        "sink_database": "raw",
        "sink_schema": "raw",
        "sink_table": "orders",
        "sync_mode": "full_load",
        "field_mappings": [
            {"source": "id", "sink": "order_id", "transform": "NONE"},
            {"source": "amount", "sink": "amount", "transform": "CAST",
             "transform_config": {"type": "NUMERIC(12,2)"}},
        ],
        "where_filter": "status != 'deleted'",
        "batch_size": 5000,
        "parallelism": 2,
        "error_handling": "abort_job",
        "schedule_type": "manual",
        "retry_count": 3,
        "retry_interval_minutes": 5,
    }
    base.update(overrides)
    return base


# ─── CRUD ────────────────────────────────────────────────────────────────
@pytest.mark.asyncio
async def test_create_pipeline(client: AsyncClient, admin_user: User, src_conn: Connection):
    token = await _admin_token(client)
    res = await client.post(
        "/api/v1/pipelines",
        headers={"Authorization": f"Bearer {token}"},
        json=_mk_payload("orders_sync", src_conn.id),
    )
    assert res.status_code == 201, res.text
    body = res.json()
    assert body["name"] == "orders_sync"
    # M2-C: codegen success → status='active' ngay khi create
    assert body["status"] == "active"
    assert body["version"] == 1
    assert body["sync_mode"] == "full_load"
    assert body["source_connection_id"] == str(src_conn.id)
    assert len(body["field_mappings"]) == 2
    assert body["field_mappings"][0]["sink"] == "order_id"
    # M2-C: artifacts đã sinh. The sink name the operator chose is kept —
    # Iceberg namespaces make it unambiguous, so only a native SingleStore
    # target rewrites it to <PREFIX>_<SCHEMA>_<TABLE>.
    assert body["dbt_model_name"] == "stg_ORDERS"
    assert body["seatunnel_job_config"] is not None
    assert "Jdbc" in body["seatunnel_job_config"]
    # Iceberg sink: the table is addressed by namespace, and a full load
    # replaces the target rather than appending to it.
    assert '"Iceberg"' in body["seatunnel_job_config"]
    assert '"namespace": "raw"' in body["seatunnel_job_config"]
    assert '"table": "ORDERS"' in body["seatunnel_job_config"]


@pytest.mark.asyncio
async def test_create_duplicate_name_409(
    client: AsyncClient, admin_user: User, src_conn: Connection
):
    token = await _admin_token(client)
    headers = {"Authorization": f"Bearer {token}"}
    r1 = await client.post("/api/v1/pipelines", headers=headers,
                           json=_mk_payload("dup", src_conn.id))
    assert r1.status_code == 201, r1.text
    r2 = await client.post("/api/v1/pipelines", headers=headers,
                           json=_mk_payload("dup", src_conn.id))
    assert r2.status_code == 409
    assert r2.json()["error"]["code"] == "conflict"


@pytest.mark.asyncio
async def test_create_unknown_source_connection_404(
    client: AsyncClient, admin_user: User
):
    token = await _admin_token(client)
    fake_id = uuid.uuid4()
    res = await client.post(
        "/api/v1/pipelines",
        headers={"Authorization": f"Bearer {token}"},
        json=_mk_payload("orphan", fake_id),
    )
    assert res.status_code == 404
    assert res.json()["error"]["code"] == "not_found"


@pytest.mark.asyncio
async def test_create_cdc_rejected_422(
    client: AsyncClient, admin_user: User, src_conn: Connection
):
    """D-022 — sync_mode='cdc' bị Pydantic chặn ở validator → 422."""
    token = await _admin_token(client)
    res = await client.post(
        "/api/v1/pipelines",
        headers={"Authorization": f"Bearer {token}"},
        json=_mk_payload("cdc_pipe", src_conn.id, sync_mode="cdc",
                         watermark_column="updated_at"),
    )
    assert res.status_code == 422


@pytest.mark.asyncio
async def test_unimplemented_skip_or_sink_retry_is_rejected(
    client: AsyncClient, admin_user: User, src_conn: Connection
):
    """Never advertise silent row loss or replay an uncertain JDBC commit."""
    token = await _admin_token(client)
    for mode in ("skip_row", "retry_3_times"):
        res = await client.post(
            "/api/v1/pipelines",
            headers={"Authorization": f"Bearer {token}"},
            json=_mk_payload(f"unsafe_{mode}", src_conn.id, error_handling=mode),
        )
        assert res.status_code == 422


@pytest.mark.asyncio
async def test_create_incremental_without_watermark_400(
    client: AsyncClient, admin_user: User, src_conn: Connection
):
    token = await _admin_token(client)
    res = await client.post(
        "/api/v1/pipelines",
        headers={"Authorization": f"Bearer {token}"},
        json=_mk_payload("inc_no_wm", src_conn.id, sync_mode="incremental"),
    )
    assert res.status_code == 422  # ValidationException = 422 theo exceptions.py
    assert res.json()["error"]["code"] == "validation_error"


@pytest.mark.asyncio
async def test_source_filter_cannot_duplicate_watermark_or_run_arbitrary_sql(
    client: AsyncClient, admin_user: User, src_conn: Connection
):
    token = await _admin_token(client)
    headers = {"Authorization": f"Bearer {token}"}

    for suffix, where_filter in (
        ("watermark", "DAY_KEY >= 20260805"),
        ("function", "UPPER(status) = 'ACTIVE'"),
        ("or", "region_cd = 'HN' OR region_cd = 'HCM'"),
    ):
        payload = _mk_payload(
            f"unsafe_filter_{suffix}",
            src_conn.id,
            sync_mode="incremental",
            watermark_column="DAY_KEY",
            where_filter=where_filter,
        )
        res = await client.post("/api/v1/pipelines", headers=headers, json=payload)
        assert res.status_code == 422, res.text
        assert res.json()["error"]["code"] == "validation_error"


@pytest.mark.asyncio
async def test_incremental_filter_change_requires_one_full_reload(
    client: AsyncClient,
    admin_user: User,
    src_conn: Connection,
    db_session: AsyncSession,
):
    token = await _admin_token(client)
    headers = {"Authorization": f"Bearer {token}"}
    created = await client.post(
        "/api/v1/pipelines",
        headers=headers,
        json=_mk_payload(
            "filter_checkpoint_guard",
            src_conn.id,
            sync_mode="incremental",
            watermark_column="DAY_KEY",
            where_filter="status = 'ACTIVE'",
        ),
    )
    assert created.status_code == 201, created.text

    pipe = await db_session.get(Pipeline, uuid.UUID(created.json()["id"]))
    assert pipe is not None
    pipe.status = "inactive"
    pipe.last_sync_state = {"last_watermark": "20260809"}
    await db_session.commit()

    blocked = await client.put(
        f"/api/v1/pipelines/{pipe.id}",
        headers=headers,
        json={"where_filter": "region_cd = 'HN'"},
    )
    assert blocked.status_code == 409, blocked.text
    assert "Full load" in blocked.text

    safe = await client.put(
        f"/api/v1/pipelines/{pipe.id}",
        headers=headers,
        json={
            "sync_mode": "full_load",
            "where_filter": "region_cd = 'HN'",
        },
    )
    assert safe.status_code == 200, safe.text
    assert safe.json()["sync_mode"] == "full_load"


@pytest.mark.asyncio
async def test_watermark_initial_persisted_for_incremental(
    client: AsyncClient, admin_user: User, src_conn: Connection
):
    """[2026-06-11] Mốc bắt đầu: bảng incremental có watermark_initial → lưu +
    trả về trong GET. Bảng full_load thì watermark_initial bị coerce NULL."""
    token = await _admin_token(client)
    payload = _mk_payload(
        "wm_initial_pipe",
        src_conn.id,
        sync_mode="incremental",
        tables=[
            {
                "source_schema": "public",
                "source_table": "summary_ioc",
                "sink_table": "bi_summary_ioc",
                "sync_mode": "incremental",
                "watermark_column": "DAY_KEY",
                "watermark_initial": "20240101",
            },
            {
                "source_schema": "public",
                "source_table": "dim_prod",
                "sink_table": "bi_dim_prod",
                "sync_mode": "full_load",
                # full_load gửi kèm initial → BE phải bỏ qua (coerce NULL).
                "watermark_initial": "19990101",
            },
        ],
    )
    res = await client.post(
        "/api/v1/pipelines",
        headers={"Authorization": f"Bearer {token}"},
        json=payload,
    )
    assert res.status_code == 201, res.text
    pid = res.json()["id"]

    got = await client.get(
        f"/api/v1/pipelines/{pid}",
        headers={"Authorization": f"Bearer {token}"},
    )
    tables = {t["source_table"]: t for t in got.json()["tables"]}
    assert tables["summary_ioc"]["watermark_initial"] == "20240101"
    assert tables["summary_ioc"]["sync_mode"] == "incremental"
    # full_load → mốc bị bỏ qua.
    assert tables["dim_prod"]["watermark_initial"] is None


@pytest.mark.asyncio
async def test_create_cron_without_expression_400(
    client: AsyncClient, admin_user: User, src_conn: Connection
):
    token = await _admin_token(client)
    res = await client.post(
        "/api/v1/pipelines",
        headers={"Authorization": f"Bearer {token}"},
        json=_mk_payload("cron_no_expr", src_conn.id, schedule_type="cron"),
    )
    assert res.status_code == 422
    assert res.json()["error"]["code"] == "validation_error"


@pytest.mark.asyncio
async def test_invalid_sink_table_ident_422(
    client: AsyncClient, admin_user: User, src_conn: Connection
):
    """sink_table='1bad-name' — không phải SQL identifier → Pydantic 422."""
    token = await _admin_token(client)
    res = await client.post(
        "/api/v1/pipelines",
        headers={"Authorization": f"Bearer {token}"},
        json=_mk_payload("bad_ident", src_conn.id, sink_table="1bad-name"),
    )
    assert res.status_code == 422


@pytest.mark.asyncio
async def test_list_with_filters(
    client: AsyncClient, admin_user: User, src_conn: Connection
):
    token = await _admin_token(client)
    headers = {"Authorization": f"Bearer {token}"}
    await client.post("/api/v1/pipelines", headers=headers,
                      json=_mk_payload("p_orders", src_conn.id))
    await client.post("/api/v1/pipelines", headers=headers,
                      json=_mk_payload("p_customers", src_conn.id,
                                       source_table="customers",
                                       sink_table="customers"))

    r_all = await client.get("/api/v1/pipelines", headers=headers)
    assert r_all.status_code == 200
    assert r_all.json()["total"] == 2

    # Search
    r_search = await client.get("/api/v1/pipelines?search=orders", headers=headers)
    assert r_search.json()["total"] == 1
    assert r_search.json()["items"][0]["name"] == "p_orders"

    # status filter — M2-C: cả 2 pipeline đều active sau create (codegen OK)
    r_draft = await client.get("/api/v1/pipelines?status=draft", headers=headers)
    assert r_draft.json()["total"] == 0
    r_active = await client.get("/api/v1/pipelines?status=active", headers=headers)
    assert r_active.json()["total"] == 2

    # [PERF AUDIT 2026-06-10] List endpoint MUST NOT embed seatunnel_job_config
    # (5-10KB HOCON/pipeline → O(N×10KB) bloat ở 100+ pipelines). FE chỉ đọc
    # ở detail view. Verify field=None trên list nhưng != None ở detail.
    list_items = r_all.json()["items"]
    assert all(p["seatunnel_job_config"] is None for p in list_items), \
        "seatunnel_job_config phải None trên list view (perf)"
    # Detail KHÔNG strip — phải có config thực
    detail = await client.get(
        f"/api/v1/pipelines/{list_items[0]['id']}", headers=headers
    )
    assert detail.json()["seatunnel_job_config"] is not None
    assert "Jdbc" in detail.json()["seatunnel_job_config"]


@pytest.mark.asyncio
async def test_list_search_matches_table_names_and_run_state(
    client: AsyncClient, admin_user: User, src_conn: Connection, db_session: AsyncSession
):
    """Operators search by the table they know: source, SCHEMA.TABLE or target."""
    from app.models.pipeline_run import PipelineRun

    token = await _admin_token(client)
    headers = {"Authorization": f"Bearer {token}"}
    alpha = await client.post("/api/v1/pipelines", headers=headers,
                              json=_mk_payload("p_alpha", src_conn.id,
                                               source_table="invoices",
                                               sink_table="fact_invoice"))
    await client.post("/api/v1/pipelines", headers=headers,
                      json=_mk_payload("p_beta", src_conn.id,
                                       source_table="customers",
                                       sink_table="customers"))

    # SS renames the target on save (<CONN>_<SCHEMA>_<TABLE>), Lake keeps it;
    # a slice of it is found either way.
    sink = alpha.json()["tables"][0]["sink_table"]
    for q in ("INVOICES", "public.invoices", sink[1:-1]):
        res = await client.get("/api/v1/pipelines", params={"search": q}, headers=headers)
        assert [p["name"] for p in res.json()["items"]] == ["p_alpha"], q

    db_session.add(PipelineRun(
        pipeline_id=uuid.UUID(alpha.json()["id"]), run_number=1,
        status="failed", triggered_by="manual",
    ))
    db_session.add(PipelineRun(
        pipeline_id=uuid.UUID(alpha.json()["id"]), run_number=2,
        status="running", triggered_by="manual",
    ))
    await db_session.commit()

    # Only the latest run counts: p_alpha failed once but is running now.
    running = await client.get("/api/v1/pipelines?run_state=running", headers=headers)
    assert [p["name"] for p in running.json()["items"]] == ["p_alpha"]
    failed = await client.get("/api/v1/pipelines?run_state=failed", headers=headers)
    assert failed.json()["total"] == 0
    bad = await client.get("/api/v1/pipelines?run_state=nope", headers=headers)
    assert bad.status_code == 422

    # ⌘K: a table hit names the pipeline and says which table matched.
    from app.modules.search.service import GlobalSearchService

    hits = await GlobalSearchService(db=db_session)._search_pipelines("invoices", 5)
    label = sink if "invoices" in sink.lower() else f"public.invoices → {sink}"
    assert [(h.name, h.matched_tables) for h in hits] == [("p_alpha", [label])]
    hits = await GlobalSearchService(db=db_session)._search_pipelines("p_alpha", 5)
    assert [(h.name, h.matched_tables) for h in hits] == [("p_alpha", [])]


@pytest.mark.asyncio
async def test_get_404(client: AsyncClient, admin_user: User):
    token = await _admin_token(client)
    res = await client.get(
        f"/api/v1/pipelines/{uuid.uuid4()}",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert res.status_code == 404


@pytest.mark.asyncio
async def test_update_partial_bumps_version(
    client: AsyncClient, admin_user: User, src_conn: Connection
):
    token = await _admin_token(client)
    headers = {"Authorization": f"Bearer {token}"}
    r = await client.post("/api/v1/pipelines", headers=headers,
                          json=_mk_payload("p_upd", src_conn.id))
    pid = r.json()["id"]
    assert r.json()["version"] == 1

    # M2-C: create→active. Phải đưa về inactive trước khi đổi config.
    inact = await client.put(
        f"/api/v1/pipelines/{pid}", headers=headers, json={"status": "inactive"}
    )
    assert inact.status_code == 200
    assert inact.json()["version"] == 1  # status-only: KHÔNG bump

    upd = await client.put(
        f"/api/v1/pipelines/{pid}",
        headers=headers,
        json={"description": "updated", "batch_size": 20000},
    )
    assert upd.status_code == 200
    body = upd.json()
    assert body["description"] == "updated"
    assert body["batch_size"] == 20000
    assert body["version"] == 2


@pytest.mark.asyncio
async def test_status_update_preserves_schema_snapshot_and_sink_version(
    client: AsyncClient,
    db_session: AsyncSession,
    admin_user: User,
    src_conn: Connection,
):
    """A harmless PUT must not turn the next run into a fake first snapshot."""
    token = await _admin_token(client)
    headers = {"Authorization": f"Bearer {token}"}
    created = await client.post(
        "/api/v1/pipelines",
        headers=headers,
        json=_mk_payload("p_preserve_schema_snapshot", src_conn.id),
    )
    assert created.status_code == 201, created.text
    pipeline_id = uuid.UUID(created.json()["id"])

    table = (
        await db_session.execute(
            select(PipelineTable).where(PipelineTable.pipeline_id == pipeline_id)
        )
    ).scalar_one()
    snapshot = [{"name": "id", "data_type": "BIGINT", "is_nullable": False}]
    table.source_schema_snapshot = snapshot
    table.sink_version = 3
    await db_session.commit()

    updated = await client.put(
        f"/api/v1/pipelines/{pipeline_id}",
        headers=headers,
        json={"status": "inactive"},
    )
    assert updated.status_code == 200, updated.text
    assert updated.json()["tables"][0]["sink_version"] == 3

    db_session.expire_all()
    preserved = (
        await db_session.execute(
            select(PipelineTable).where(PipelineTable.pipeline_id == pipeline_id)
        )
    ).scalar_one()
    assert preserved.source_schema_snapshot == snapshot
    assert preserved.sink_version == 3


@pytest.mark.asyncio
async def test_update_blocked_when_active(
    client: AsyncClient, admin_user: User, src_conn: Connection
):
    """Pipeline active → đổi config bị 409. Đổi status thì OK."""
    token = await _admin_token(client)
    headers = {"Authorization": f"Bearer {token}"}
    r = await client.post("/api/v1/pipelines", headers=headers,
                          json=_mk_payload("p_active", src_conn.id))
    pid = r.json()["id"]

    # Đặt active
    upd_status = await client.put(
        f"/api/v1/pipelines/{pid}", headers=headers, json={"status": "active"}
    )
    assert upd_status.status_code == 200
    assert upd_status.json()["status"] == "active"
    # status-only: KHÔNG bump version
    assert upd_status.json()["version"] == 1

    # Đổi config khi active → 409
    bad = await client.put(
        f"/api/v1/pipelines/{pid}", headers=headers,
        json={"batch_size": 99999},
    )
    assert bad.status_code == 409
    assert bad.json()["error"]["code"] == "conflict"

    # Quay lại inactive → đổi được
    back = await client.put(
        f"/api/v1/pipelines/{pid}", headers=headers, json={"status": "inactive"}
    )
    assert back.status_code == 200
    upd2 = await client.put(
        f"/api/v1/pipelines/{pid}", headers=headers, json={"batch_size": 99999}
    )
    assert upd2.status_code == 200
    assert upd2.json()["batch_size"] == 99999


@pytest.mark.asyncio
async def test_delete(client: AsyncClient, admin_user: User, src_conn: Connection):
    token = await _admin_token(client)
    headers = {"Authorization": f"Bearer {token}"}
    r = await client.post("/api/v1/pipelines", headers=headers,
                          json=_mk_payload("p_del", src_conn.id))
    pid = r.json()["id"]

    d = await client.delete(f"/api/v1/pipelines/{pid}", headers=headers)
    assert d.status_code == 204

    g = await client.get(f"/api/v1/pipelines/{pid}", headers=headers)
    assert g.status_code == 404


# ─── RBAC ────────────────────────────────────────────────────────────────
@pytest.mark.asyncio
async def test_rbac_unauthenticated(client: AsyncClient):
    res = await client.get("/api/v1/pipelines")
    assert res.status_code == 401


@pytest.mark.asyncio
async def test_rbac_da_forbidden(
    client: AsyncClient, admin_user: User, da_user: User, src_conn: Connection
):
    da_token = await _login(client, "da_user", "Dapass@123")
    headers = {"Authorization": f"Bearer {da_token}"}

    r_list = await client.get("/api/v1/pipelines", headers=headers)
    assert r_list.status_code == 403

    r_post = await client.post(
        "/api/v1/pipelines", headers=headers,
        json=_mk_payload("da_pipe", src_conn.id),
    )
    assert r_post.status_code == 403
