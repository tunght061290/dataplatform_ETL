"""Iceberg client — write raw/mart tables via PyIceberg REST catalog.

Sprint A (2026-05-14). Cung cấp catalog factory + helper `ensure_namespace`
cho các module ingest/transform.

2026-05-26 — Hard cutover to Lakekeeper REST catalog. JDBC SqlCatalog backend
removed.

2026-05-27 — Silver layer dropped (Path C). The `create_silver_view`/
`drop_silver_view` helpers were removed along with `BronzeNotReadyError`
and `ViewCreateError`; CDC now materialises directly into the `raw`
namespace as two tables (merged mirror + cdc_<...> event log). See
`app/modules/cdc_oracle/naming.py` for the naming contract.

Catalog name `iceberg_catalog` MUST khớp với tên StarRocks External Catalog
— SR FQN `iceberg_catalog.<namespace>.<table>` không đổi khi swap backend.
Warehouse `lakehouse` đăng ký ở Lakekeeper trỏ về MinIO bucket `s3://lakehouse`.
"""
from functools import lru_cache

import structlog
from pyiceberg.exceptions import NamespaceAlreadyExistsError

from app.core.config import settings

logger = structlog.get_logger(__name__)


@lru_cache(maxsize=1)
def get_iceberg_catalog():
    """Trả Iceberg REST catalog (cached singleton)."""
    from pyiceberg.catalog.rest import RestCatalog

    props: dict[str, str] = {
        "uri": settings.ICEBERG_REST_URI,
        "warehouse": settings.ICEBERG_REST_WAREHOUSE,
        "s3.endpoint": settings.S3_ENDPOINT,
        "s3.access-key-id": settings.S3_ACCESS_KEY,
        "s3.secret-access-key": settings.S3_SECRET_KEY,
        "s3.path-style-access": "true",
    }
    if settings.ICEBERG_REST_TOKEN:
        props["token"] = settings.ICEBERG_REST_TOKEN
    return RestCatalog("iceberg_catalog", **props)


def ensure_namespace(namespace: str) -> None:
    """Tạo Iceberg namespace nếu chưa có. Idempotent.

    Args:
        namespace: zone name (e.g. "raw").
    """
    try:
        get_iceberg_catalog().create_namespace(namespace)
    except NamespaceAlreadyExistsError:
        # Idempotent only for the expected "already exists" response. Auth,
        # connectivity and catalog errors must propagate so callers do not
        # continue into a partially provisioned pipeline.
        return


def clear_full_load_fanout_targets(
    targets: list[tuple[str, str]], *, run_id: str
) -> list[str]:
    """Delete every row once before parallel APPEND writers start.

    SeaTunnel's Iceberg ``DROP_DATA`` mode belongs to an individual sink
    vertex.  It cannot be used when several partition readers write the same
    table because a late vertex could delete data committed by an earlier
    one.  The orchestration worker calls this helper after source preflight
    and stale-job fencing, then all vertices use ``APPEND_DATA``.

    Missing first-run tables are left for SeaTunnel to create.  Existing
    tables are verified empty from the snapshot summary before submission;
    any catalog or commit error propagates and blocks the job.
    """
    from pyiceberg.exceptions import NoSuchTableError

    cleared: list[str] = []
    catalog = get_iceberg_catalog()
    for namespace, table_name in sorted(set(targets)):
        if not namespace or not table_name:
            raise ValueError("Iceberg fan-out target requires namespace and table")
        try:
            table = catalog.load_table((namespace, table_name))
        except NoSuchTableError:
            continue
        table.delete(
            snapshot_properties={
                "dp.run-id": run_id,
                "dp.operation": "full-load-fanout-reset",
            }
        )
        snapshot = table.current_snapshot()
        if snapshot is not None:
            remaining = _opt_int((snapshot.summary or {}).get("total-records"))
            if remaining not in (None, 0):
                raise RuntimeError(
                    f"Iceberg target {namespace}.{table_name} still has "
                    f"{remaining} rows after full-load reset"
                )
        cleared.append(f"{namespace}.{table_name}")
    return cleared


def _opt_int(v) -> int | None:
    """Coerce a stringly-typed Iceberg summary value → int, or None if
    missing/malformed (so the caller surfaces "—" instead of a fake 0)."""
    if v is None:
        return None
    try:
        return int(v)
    except (ValueError, TypeError):
        return None


def get_table_identifier_field_names(
    namespace: str, table: str
) -> list[str] | None:
    """Trả tên cột PK theo `schema.identifier_field_ids` của Iceberg table
    (lowercase — StarRocks Iceberg external catalog luôn lowercase cột).

    Dùng cho query path cần ép StarRocks đi qua aggregator (apply
    equality-delete) thay vì metadata fast-path COUNT(*) — xem
    `reconciliation_service._probe_dest`.

    Trả None khi bảng chưa tồn tại / lỗi catalog (caller fallback). Trả []
    khi bảng không khai báo identifier fields (V1, hoặc V2 nhưng không upsert).
    Sync — caller wrap trong `asyncio.to_thread()`.
    """
    from pyiceberg.exceptions import NoSuchTableError

    try:
        tbl = get_iceberg_catalog().load_table((namespace, table))
    except NoSuchTableError:
        return None
    except Exception as exc:  # noqa: BLE001
        logger.warning(
            "iceberg_identifier_load_failed",
            namespace=namespace, table=table, error=str(exc)[:200],
        )
        return None
    try:
        schema = tbl.schema()
        ids = set(schema.identifier_field_ids or [])
        return [f.name.lower() for f in schema.fields if f.field_id in ids]
    except Exception as exc:  # noqa: BLE001
        logger.warning(
            "iceberg_identifier_parse_failed",
            namespace=namespace, table=table, error=str(exc)[:200],
        )
        return None


def get_table_row_and_size(
    namespace: str, table: str
) -> tuple[int | None, int | None]:
    """Read (row_count, size_bytes) from the current Iceberg snapshot summary.

    `total-records` / `total-files-size` are O(1) metadata on the snapshot —
    no table scan. Values are strings in PyIceberg 0.11; coerced via _opt_int.
    Best-effort: returns (None, None) on missing table / no snapshot / any
    catalog error so a metrics read never breaks the caller. Sync — caller
    wraps in `asyncio.to_thread()`.
    """
    from pyiceberg.exceptions import NoSuchTableError

    try:
        tbl = get_iceberg_catalog().load_table((namespace, table))
    except NoSuchTableError:
        return (None, None)
    except Exception as exc:  # noqa: BLE001
        logger.warning(
            "iceberg_metrics_load_failed",
            namespace=namespace,
            table=table,
            error=str(exc)[:200],
        )
        return (None, None)

    snapshot = tbl.current_snapshot()
    if snapshot is None:
        return (None, None)
    summary = snapshot.summary or {}
    return (
        _opt_int(summary.get("total-records")),
        _opt_int(summary.get("total-files-size")),
    )


def dispose_iceberg_catalog() -> None:
    """Best-effort: close the cached RestCatalog's HTTP session at shutdown.

    PyIceberg 0.11 RestCatalog stores an httpx/requests session under
    `_session`. No public `close()`, so probe + best-effort. Idempotent.
    """
    try:
        cached = get_iceberg_catalog.cache_info()
        if cached.currsize == 0:
            return
        catalog = get_iceberg_catalog()
        sess = getattr(catalog, "_session", None)
        if sess is not None and hasattr(sess, "close"):
            try:
                sess.close()
            except Exception:
                pass
    finally:
        get_iceberg_catalog.cache_clear()
