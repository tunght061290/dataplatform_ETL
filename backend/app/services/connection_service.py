"""Connection service — CRUD + test connection logic (M1 Admin/DE).

Test connection thực sự mở kết nối tới DB ngoài (timeout 10s):
- PostgreSQL: asyncpg
- MySQL: aiomysql (cần có trong requirements.txt)
- Các loại khác (mongodb/s3/...): trả "driver chưa hỗ trợ"
  trong Phase 2.1; sẽ thêm dần ở sub-phase sau.
"""
import asyncio
import csv
import ipaddress
import socket
import time
import uuid
from datetime import datetime, timezone
from uuid import UUID

import structlog

from app.core.config import settings
from app.core.error_messages import humanize_infra_error
from app.core.exceptions import (
    ConflictException,
    NotFoundException,
)
from app.core.security import decrypt_password, encrypt_password
from app.models.connection import Connection
from app.repositories.connection_repository import ConnectionRepository
from app.schemas.connection import (
    ConnectionCreate,
    ConnectionTestInline,
    ConnectionTestResponse,
    ConnectionUpdate,
)
from app.services.snapshot_remote import SnapshotRemote, remote_join

logger = structlog.get_logger()

# Loại DB implement test thật. Các loại còn lại tạm thời trả lỗi rõ ràng.
# starrocks dùng MySQL wire protocol (port 9030) → test qua aiomysql.
# [2026-06-02] oracle: oracledb thin mode (dsn EZConnect host:port/service).
# [2026-06-10] sqlserver: pymssql (FreeTDS, manylinux wheel) — sync trong thread.
# [2026-06-10] singlestore: MySQL wire-compatible (port 3306 mặc định) → aiomysql.
_SUPPORTED_TEST = {
    "postgresql", "mysql", "starrocks", "singlestore",
    "oracle", "sqlserver",
    # [081 / 2026-06-10] non-DB types: file (local/s3), rest_api.
    "file", "rest_api",
    # Snapshot SSH source (a snapshot source server): authenticate SSH and prove the
    # metadata file can be read. A bare TCP probe is not an operable test.
    "snapshot_folder",
}


def _host_from_url(url: str) -> str | None:
    """Extract hostname từ URL (cho SSRF guard rest_api). None nếu không parse được."""
    from urllib.parse import urlparse
    try:
        parsed = urlparse(url if "://" in url else f"http://{url}")
        return parsed.hostname
    except Exception:  # noqa: BLE001
        return None


def _allowed_internal_networks() -> list[ipaddress._BaseNetwork]:
    raw = (getattr(settings, "INTERNAL_DB_ALLOWED_CIDRS", "") or "").strip()
    if not raw:
        return []
    nets: list[ipaddress._BaseNetwork] = []
    for item in raw.split(","):
        cidr = item.strip()
        if not cidr:
            continue
        try:
            nets.append(ipaddress.ip_network(cidr, strict=False))
        except ValueError:
            logger.warning("invalid_internal_db_allowed_cidr", cidr=cidr)
    return nets


def _validate_host_not_internal(host: str) -> str | None:
    """SSRF guard for connection tests.

    Resolve hostname → IP. Loopback, link-local (169.254/16, cloud metadata),
    multicast, reserved and unspecified addresses are always refused. A
    private address is allowed only inside INTERNAL_DB_ALLOWED_CIDRS — the
    source networks of the deployment — so the platform cannot be used to
    probe its own Docker networks or the rest of the LAN.
    Returns an error message if blocked, None if OK. Skipped entirely when
    settings.ALLOW_INTERNAL_DB_TEST is True (development only).
    """
    if settings.ALLOW_INTERNAL_DB_TEST:
        return None
    try:
        ip_str = socket.gethostbyname(host)
    except socket.gaierror:
        return f"Không resolve được hostname '{host}'"
    try:
        addr = ipaddress.ip_address(ip_str)
    except ValueError:
        return f"IP không hợp lệ: {ip_str}"
    if (addr.is_loopback or addr.is_link_local or addr.is_multicast
            or addr.is_reserved or addr.is_unspecified):
        logger.warning("connection_test_ssrf_blocked", host=host, resolved_ip=ip_str)
        return (
            f"Host '{host}' ({ip_str}) thuộc dải nội bộ bị cấm — "
            "không cho phép test connection đến địa chỉ này."
        )
    if addr.is_private:
        if any(addr in net for net in _allowed_internal_networks()):
            return None
        logger.warning("connection_test_ssrf_blocked", host=host, resolved_ip=ip_str)
        return (
            f"Host '{host}' ({ip_str}) không nằm trong các dải mạng nguồn được phép "
            "(INTERNAL_DB_ALLOWED_CIDRS). Liên hệ admin để thêm dải mạng của nguồn."
        )
    return None


class ConnectionService:
    def __init__(self, conn_repo: ConnectionRepository):
        self.conn_repo = conn_repo

    # ─── CRUD ────────────────────────────────────────────────────────────
    async def create(self, payload: ConnectionCreate, user_id: UUID) -> Connection:
        if await self.conn_repo.get_by_name(payload.name):
            raise ConflictException(f"Tên connection '{payload.name}' đã tồn tại")
        # [C1 2026-05-18] Slug uniqueness — DB UNIQUE là backstop, check ở
        # service để trả VI message thân thiện thay vì IntegrityError 500.
        if await self.conn_repo.get_by_slug(payload.slug):
            raise ConflictException(f"Slug '{payload.slug}' đã tồn tại")

        # [081 / 2026-06-10] Secret encrypt CHỈ khi có password. file/local
        # không có secret → encrypted_password/iv = NULL (cột đã nullable).
        if payload.password:
            ct, iv = encrypt_password(payload.password)
        else:
            ct, iv = None, None

        # Serialize extra — Pydantic model_dump nếu là FileExtra/RestApiExtra;
        # dict trống nếu RDBMS.
        extra_dict: dict = {}
        if payload.extra is not None:
            if hasattr(payload.extra, "model_dump"):
                extra_dict = payload.extra.model_dump()
            elif isinstance(payload.extra, dict):
                extra_dict = payload.extra

        conn = Connection(
            name=payload.name,
            slug=payload.slug,
            # The prefix the operator typed must survive create; leaving it
            # out let the ORM default overwrite it with the slug.
            sink_table_prefix=payload.sink_table_prefix or payload.slug,
            db_type=payload.db_type,
            host=payload.host,
            port=payload.port,
            database_name=payload.database_name,
            username=payload.username,
            encrypted_password=ct,
            password_iv=iv,
            ssl_enabled=payload.ssl_enabled,
            ca_certificate=payload.ca_certificate,
            conn_timeout=payload.conn_timeout,
            max_pool_size=payload.max_pool_size,
            roles=payload.roles,
            description=payload.description,
            crawl_filter=payload.crawl_filter.model_dump(),
            extra=extra_dict,
            created_by=user_id,
            last_test_status="untested",
        )
        created = await self.conn_repo.create(conn)
        self._attach_secret_status(created)
        logger.info(
            "connection_created",
            connection_id=str(created.id),
            name=created.name,
            db_type=created.db_type,
        )
        return created

    async def get(self, connection_id: UUID) -> Connection:
        conn = await self.conn_repo.get_by_id(connection_id)
        if not conn:
            raise NotFoundException(f"Connection {connection_id} không tồn tại")
        await self._attach_pipeline_count(conn)
        return conn

    async def _attach_pipeline_count(self, conn: Connection) -> None:
        """Set conn.pipelines_count from a single SELECT count. Pydantic
        from_attributes picks the dynamic attr up at serialization."""
        counts = await self.conn_repo.pipeline_counts([conn.id])
        conn.pipelines_count = counts.get(conn.id, 0)
        self._attach_secret_status(conn)

    @staticmethod
    def _attach_secret_status(conn: Connection) -> None:
        """Expose only whether a secret is stored, never the secret itself."""
        conn.secret_configured = bool(
            conn.encrypted_password is not None and conn.password_iv is not None
        )

    async def _attach_pipeline_counts_many(self, conns: list[Connection]) -> None:
        if not conns:
            return
        counts = await self.conn_repo.pipeline_counts([c.id for c in conns])
        for c in conns:
            c.pipelines_count = counts.get(c.id, 0)
            self._attach_secret_status(c)

    async def update(self, connection_id: UUID, payload: ConnectionUpdate) -> Connection:
        conn = await self.get(connection_id)
        connectivity_before = (
            conn.host, conn.port, conn.database_name, conn.username, conn.ssl_enabled,
            conn.ca_certificate, conn.conn_timeout, conn.extra,
        )

        if payload.name is not None and payload.name != conn.name:
            existing = await self.conn_repo.get_by_name(payload.name)
            if existing and existing.id != conn.id:
                raise ConflictException(f"Tên connection '{payload.name}' đã tồn tại")
            conn.name = payload.name

        if (
            payload.sink_table_prefix is not None
            and payload.sink_table_prefix != conn.sink_table_prefix
        ):
            # Existing pipelines already wrote tables under the old prefix.
            if getattr(conn, "pipelines_count", 0) > 0:
                raise ConflictException(
                    "Prefix tên bảng không thể đổi khi connection đã có pipeline"
                )
            conn.sink_table_prefix = payload.sink_table_prefix

        # [Module3 P0-3 2026-05-19] `db_type` is immutable (removed from
        # `ConnectionUpdate` schema). SeaTunnel codegen, pipeline collision
        # check, partition mapping all depend on db_type — changing it after
        # pipelines exist silently corrupts run output.
        if payload.host is not None:
            conn.host = payload.host
        if payload.port is not None:
            conn.port = payload.port
        if payload.database_name is not None:
            conn.database_name = payload.database_name
        if payload.username is not None:
            conn.username = payload.username
        if payload.password is not None:
            ct, iv = encrypt_password(payload.password)
            conn.encrypted_password = ct
            conn.password_iv = iv
        if payload.ssl_enabled is not None:
            conn.ssl_enabled = payload.ssl_enabled
        if payload.ca_certificate is not None:
            conn.ca_certificate = payload.ca_certificate
        if payload.conn_timeout is not None:
            conn.conn_timeout = payload.conn_timeout
        if payload.max_pool_size is not None:
            conn.max_pool_size = payload.max_pool_size
        if payload.roles is not None:
            conn.roles = payload.roles
        if payload.description is not None:
            conn.description = payload.description
        if payload.crawl_filter is not None:
            conn.crawl_filter = payload.crawl_filter.model_dump()
        if payload.extra is not None:
            if hasattr(payload.extra, "model_dump"):
                conn.extra = payload.extra.model_dump()
            elif isinstance(payload.extra, dict):
                conn.extra = payload.extra

        connectivity_after = (
            conn.host, conn.port, conn.database_name, conn.username, conn.ssl_enabled,
            conn.ca_certificate, conn.conn_timeout, conn.extra,
        )
        if connectivity_after != connectivity_before or payload.password is not None:
            # A test result is only valid for the endpoint and credential that
            # were tested; never keep a stale green after the config changed.
            conn.last_test_status = "untested"
            conn.last_test_at = None
            conn.last_test_message = None
            conn.last_test_latency_ms = None
            from app.services.codegen.source_sessions import EXTRA_KEY
            extra = dict(conn.extra or {})
            extra.pop(EXTRA_KEY, None)
            conn.extra = extra

        if conn.db_type == "snapshot_folder":
            snapshot_extra = conn.extra if isinstance(conn.extra, dict) else {}
            if not snapshot_extra.get("remote_base_path"):
                raise ConflictException("Nguồn snapshot yêu cầu thư mục nguồn")
            if not snapshot_extra.get("ssh_fingerprint"):
                raise ConflictException("Nguồn snapshot yêu cầu SSH fingerprint")

        updated = await self.conn_repo.update(conn)
        await self._attach_pipeline_count(updated)
        logger.info("connection_updated", connection_id=str(updated.id))
        return updated

    async def delete(self, connection_id: UUID) -> None:
        """Hard delete. Raises ConflictException if any pipeline still references
        this connection (FK is also ON DELETE RESTRICT at DB layer — service check
        gives a VI-friendly message instead of a raw IntegrityError 500).
        """
        conn = await self.get(connection_id)
        counts = await self.conn_repo.pipeline_counts([conn.id])
        n = counts.get(conn.id, 0)
        if n > 0:
            raise ConflictException(
                f"Không thể xóa — còn {n} pipeline đang dùng connection này. "
                "Vui lòng xóa/đổi pipeline trước."
            )
        await self.conn_repo.delete(conn)
        logger.info("connection_deleted", connection_id=str(connection_id))

    async def list(
        self,
        skip: int = 0,
        limit: int = 20,
        db_type: str | None = None,
        role: str | None = None,
        search: str | None = None,
    ) -> tuple[list[Connection], int]:
        items, total = await self.conn_repo.list(
            skip=skip, limit=limit, db_type=db_type, role=role, search=search
        )
        await self._attach_pipeline_counts_many(items)
        return items, total

    # ─── Test connection ─────────────────────────────────────────────────
    async def test_by_id(self, connection_id: UUID) -> ConnectionTestResponse:
        # [Module3 pre-tag round 4] Read snapshot WITHOUT lock to run the
        # network probe (10s timeout) — we don't want to hold a row lock
        # across that I/O. Then re-acquire FOR UPDATE before writing status
        # so concurrent edit/test calls serialize their writes and don't
        # leave a stale last_test_status surfacing in the UI.
        conn = await self.get(connection_id)
        # [081 / 2026-06-10] Cho phép password NULL với file (no secret) +
        # rest_api auth_kind=none. RDBMS vẫn yêu cầu password → check ở dưới.
        secret_required = conn.db_type not in {"file"} and not (
            conn.db_type == "rest_api"
            and (conn.extra or {}).get("auth_kind", "none") == "none"
        )
        if secret_required and (
            conn.encrypted_password is None or conn.password_iv is None
        ):
            return ConnectionTestResponse(
                success=False,
                message="Mật khẩu kết nối chưa được thiết lập — hãy mở Sửa kết nối và nhập lại mật khẩu.",
                latency_ms=None,
            )
        if conn.encrypted_password and conn.password_iv:
            password = decrypt_password(conn.encrypted_password, conn.password_iv)
        else:
            password = ""
        result = await self._run_test(
            db_type=conn.db_type,
            host=conn.host or "",
            port=conn.port or 0,
            database_name=conn.database_name,
            username=conn.username or "",
            password=password,
            ssl_enabled=conn.ssl_enabled,
            ca_certificate=conn.ca_certificate,
            timeout=conn.conn_timeout,
            extra=conn.extra or {},
        )
        # Persist test status + latency. latency_ms is None on driver-error
        # or timeout — store as-is so the UI can distinguish "never measured"
        # (null) from "measured 0ms" (would be a real value, won't happen).
        locked = await self.conn_repo.get_by_id_for_update(connection_id)
        if locked is None:
            # Row deleted between read + lock — surface result but don't
            # raise (operator saw the test outcome already).
            return result
        locked.last_test_status = "success" if result.success else "failed"
        locked.last_test_at = datetime.now(timezone.utc)
        locked.last_test_message = result.message
        locked.last_test_latency_ms = result.latency_ms

        # Nobody can see the profile behind a source account, so `max_pool_size`
        # was a guess — and guessing high surfaces only mid-run, as ORA-02391,
        # after the targets are already truncated. Ask the source while the
        # operator is here waiting, and say the answer in the same message.
        if result.success:
            from app.services.codegen.source_sessions import (
                EXTRA_KEY,
                probe_session_limit_detailed,
            )

            limit, answered = await probe_session_limit_detailed(
                conn.db_type,
                {
                    "host": conn.host or "",
                    "port": conn.port or 0,
                    "service": conn.database_name,
                    "database": conn.database_name,
                    "user": conn.username or "",
                    "password": password,
                },
            )
            if answered:
                # Record only an actual answer; an unavailable probe must
                # not preserve stale account-limit metadata.
                extra = dict(locked.extra or {})
                extra[EXTRA_KEY] = limit if limit is not None else "unlimited"
                locked.extra = extra
            else:
                extra = dict(locked.extra or {})
                extra.pop(EXTRA_KEY, None)
                locked.extra = extra
            if limit is not None:
                note = (
                    f"Nguồn cho tối đa {limit} kết nối đồng thời cho tài khoản "
                    f"{conn.username!r} — dùng để giới hạn ngân sách đọc của pipeline."
                )
                if limit < int(locked.max_pool_size or 1):
                    note += (
                        f" Số kết nối tối đa đang đặt ({locked.max_pool_size}) "
                        "cao hơn mức nguồn cho phép; hệ thống dùng mức của nguồn."
                    )
                result.message = f"{result.message} · {note}"
                locked.last_test_message = result.message
        await self.conn_repo.update(locked)

        # [2026-05-28 Layer 2] Auto-crawl catalog sau khi Test Connection
        # thành công — connection mới khỏi rỗng list khi user mở wizard
        # ngay sau đó (mirror Fivetran/Airbyte UX). Chỉ áp dụng cho source
        # connection (sink không cần catalog). Fire-and-forget: KHÔNG await
        # crawl, KHÔNG cản trả Test response. Skip nếu cache còn tươi.
        from app.services.catalog_crawler import CRAWLABLE_DB_TYPES

        if (
            result.success
            and "source" in (locked.roles or [])
            and locked.db_type in CRAWLABLE_DB_TYPES
        ):
            try:
                from app.repositories.catalog_repository import (
                    CatalogCrawlRunRepository,
                    SourceTableCacheRepository,
                )
                from app.services.catalog_service import CatalogService

                catalog_svc = CatalogService(
                    conn_repo=self.conn_repo,
                    cache_repo=SourceTableCacheRepository(self.conn_repo.session),
                    run_repo=CatalogCrawlRunRepository(self.conn_repo.session),
                )
                await catalog_svc.trigger_refresh_if_stale(
                    connection_id, trigger_source="test_success"
                )
            except Exception as e:  # noqa: BLE001
                logger.warning(
                    "connection_test_autocrawl_failed",
                    connection_id=str(connection_id),
                    error=str(e),
                )
        return result

    async def test_inline(self, payload: ConnectionTestInline) -> ConnectionTestResponse:
        # [081 / 2026-06-10] Serialize extra (Pydantic model → dict) cho dispatch.
        extra_dict: dict = {}
        if payload.extra is not None:
            extra_dict = (
                payload.extra.model_dump()
                if hasattr(payload.extra, "model_dump")
                else dict(payload.extra)
            )
        return await self._run_test(
            db_type=payload.db_type,
            host=payload.host or "",
            port=payload.port or 0,
            database_name=payload.database_name,
            username=payload.username or "",
            password=payload.password or "",
            ssl_enabled=payload.ssl_enabled,
            ca_certificate=payload.ca_certificate,
            timeout=payload.conn_timeout,
            extra=extra_dict,
        )

    async def infer_schema(self, connection_id: UUID) -> "InferSchemaResponse":
        """[081 audit 2026-06-10] Dò schema từ sample (file CSV/JSON hoặc REST
        API JSON) — prefill cột cho wizard, giống Fivetran/Airbyte 'detect schema'.
        Chỉ áp dụng db_type file/rest_api; loại khác có metadata từ catalog crawl.
        """
        from app.schemas.connection import InferSchemaResponse, InferredColumn

        conn = await self.conn_repo.get_by_id(connection_id)
        if not conn:
            raise NotFoundException(f"Connection {connection_id} không tồn tại")
        if conn.db_type not in ("file", "rest_api"):
            return InferSchemaResponse(
                success=False,
                message=f"Dò schema chỉ hỗ trợ file/rest_api, không phải '{conn.db_type}'.",
            )
        extra = conn.extra or {}
        try:
            if conn.db_type == "file":
                cols, n, table_name = await asyncio.wait_for(
                    _infer_file_schema(extra), timeout=30,
                )
            else:  # rest_api — SSRF guard
                api_host = _host_from_url(extra.get("base_url", ""))
                if not api_host:
                    return InferSchemaResponse(
                        success=False, message="base_url không hợp lệ.",
                    )
                ssrf_err = _validate_host_not_internal(api_host)
                if ssrf_err:
                    return InferSchemaResponse(success=False, message=ssrf_err)
                pwd = ""
                if conn.encrypted_password and conn.password_iv:
                    pwd = decrypt_password(conn.encrypted_password, conn.password_iv)
                cols, n, table_name = await asyncio.wait_for(
                    _infer_rest_api_schema(extra, pwd, conn.conn_timeout), timeout=30,
                )
        except asyncio.TimeoutError:
            return InferSchemaResponse(success=False, message="Timeout khi dò schema (>30s).")
        except ValueError as ve:
            return InferSchemaResponse(success=False, message=str(ve))
        except Exception as e:  # noqa: BLE001
            error_id = uuid.uuid4().hex[:8]
            logger.warning(
                "infer_schema_failed",
                connection_id=str(connection_id), error=str(e), exc_info=True,
            )
            cause = humanize_infra_error(str(e), include_detail=False)
            return InferSchemaResponse(
                success=False, message=f"{cause} (mã lỗi: {error_id})",
            )

        if not cols:
            return InferSchemaResponse(
                success=False,
                message="Không suy ra được cột nào từ sample. Kiểm tra định dạng/đường dẫn.",
                table_name=table_name,
            )
        return InferSchemaResponse(
            success=True,
            message=f"Dò được {len(cols)} cột từ {n} dòng mẫu.",
            table_name=table_name,
            columns=[InferredColumn(name=c["name"], col_type=c["col_type"]) for c in cols],
            sample_row_count=n,
        )

    async def preview_data(self, connection_id: UUID, limit: int = 20) -> "PreviewDataResponse":
        """[081 P2 2026-06-10] Xem tối đa `limit` dòng đầu của file/API — user
        kiểm dữ liệu trước khi tạo pipeline (giống Airbyte/Fivetran preview)."""
        from app.schemas.connection import PreviewDataResponse

        conn = await self.conn_repo.get_by_id(connection_id)
        if not conn:
            raise NotFoundException(f"Connection {connection_id} không tồn tại")
        if conn.db_type not in ("file", "rest_api"):
            return PreviewDataResponse(
                success=False,
                message=f"Preview chỉ hỗ trợ file/rest_api, không phải '{conn.db_type}'.",
            )
        extra = conn.extra or {}
        limit = max(1, min(limit, 100))
        try:
            if conn.db_type == "file":
                cols, rows = await asyncio.wait_for(
                    _preview_file_data(extra, limit), timeout=30,
                )
            else:
                api_host = _host_from_url(extra.get("base_url", ""))
                if not api_host:
                    return PreviewDataResponse(success=False, message="base_url không hợp lệ.")
                ssrf_err = _validate_host_not_internal(api_host)
                if ssrf_err:
                    return PreviewDataResponse(success=False, message=ssrf_err)
                pwd = ""
                if conn.encrypted_password and conn.password_iv:
                    pwd = decrypt_password(conn.encrypted_password, conn.password_iv)
                cols, rows = await asyncio.wait_for(
                    _preview_rest_api_data(extra, pwd, conn.conn_timeout, limit), timeout=30,
                )
        except asyncio.TimeoutError:
            return PreviewDataResponse(success=False, message="Timeout khi preview (>30s).")
        except ValueError as ve:
            return PreviewDataResponse(success=False, message=str(ve))
        except Exception as e:  # noqa: BLE001
            error_id = uuid.uuid4().hex[:8]
            logger.warning("preview_data_failed", connection_id=str(connection_id), error=str(e), exc_info=True)
            cause = humanize_infra_error(str(e), include_detail=False)
            return PreviewDataResponse(success=False, message=f"{cause} (mã lỗi: {error_id})")
        return PreviewDataResponse(
            success=True,
            message=f"{len(rows)} dòng mẫu.",
            columns=cols,
            rows=rows,
            truncated=len(rows) >= limit,
        )

    async def _run_test(
        self,
        *,
        db_type: str,
        host: str,
        port: int,
        database_name: str,
        username: str,
        password: str,
        ssl_enabled: bool,
        ca_certificate: str | None,
        timeout: int,
        extra: dict | None = None,
    ) -> ConnectionTestResponse:
        if db_type not in _SUPPORTED_TEST:
            return ConnectionTestResponse(
                success=False,
                message=(
                    f"Driver test '{db_type}' chưa hỗ trợ "
                    "(chỉ postgresql/mysql/starrocks/singlestore/oracle/sqlserver/file/rest_api/snapshot_folder)"
                ),
            )

        if db_type == "snapshot_folder":
            # This dedicated source is intentionally an internal SSH endpoint
            # configured by admin/DE. The generic REST/RDBMS SSRF policy does
            # not apply; host-key pinning below is the trust boundary.
            start_s = time.monotonic()
            try:
                remote_base = (extra or {}).get("remote_base_path") or ""
                fingerprint = (extra or {}).get("ssh_fingerprint", "")
                if not remote_base:
                    return ConnectionTestResponse(
                        success=False, message="Chưa nhập thư mục nguồn.",
                    )
                if not fingerprint:
                    return ConnectionTestResponse(
                        success=False,
                        message="Chưa nhập SSH fingerprint của server nguồn.",
                    )
                from app.services.snapshot_contract import file_contract
                from app.services.snapshot_inspect import read_metadata
                from app.services.snapshot_metadata import REQUIRED_METADATA

                contract = file_contract(extra)

                def probe() -> tuple[int, str]:
                    with SnapshotRemote(
                        host=host,
                        port=port,
                        username=username,
                        password=password,
                        timeout=min(timeout, 15),
                        expected_fingerprint=fingerprint,
                    ) as remote:
                        folders = remote.list_snapshot_folders(remote_base, contract.folder_format)
                        if not folders:
                            raise RuntimeError(
                                f"Không có thư mục nào trong {remote_base} đặt tên theo "
                                f"định dạng {contract.folder_format}"
                            )
                        last_error: Exception | None = None
                        for key in reversed(list(folders)[-5:]):
                            try:
                                text, _files = read_metadata(
                                    remote, remote_join(remote_base, folders[key]), contract, "public",
                                )
                                header = next(csv.reader(
                                    [text.splitlines()[0] if text else ""], delimiter=contract.delimiter,
                                ), [])
                                missing = REQUIRED_METADATA - {h.lstrip("\ufeff") for h in header}
                                if missing:
                                    raise RuntimeError(
                                        "file metadata thiếu cột: " + ", ".join(sorted(missing))
                                    )
                                return len(folders), folders[key]
                            except (RuntimeError, OSError) as exc:
                                last_error = exc
                        raise RuntimeError(
                            "Không đọc được metadata trong 5 thư mục gần nhất: "
                            f"{last_error or 'unknown error'}"
                        )

                count, latest = await asyncio.wait_for(
                    asyncio.to_thread(probe), timeout=min(timeout, 15) + 2
                )
                latency_ms = int((time.monotonic() - start_s) * 1000)
                return ConnectionTestResponse(
                    success=True,
                    message=(
                        "SFTP thành công; đã đọc thư mục snapshot mới nhất "
                        f"{latest} ({count} thư mục hợp lệ)."
                    ),
                    server_version="OpenSSH / SFTP",
                    latency_ms=latency_ms,
                )
            except asyncio.TimeoutError:
                return ConnectionTestResponse(
                    success=False,
                    message=f"Timeout TCP sau {min(timeout, 10)}s — kiểm tra firewall.",
                )
            except OSError as exc:
                error_id = uuid.uuid4().hex[:8]
                logger.warning(
                    "snapshot_folder_ssh_probe_failed",
                    error_id=error_id,
                    host=host,
                    port=port,
                    error=str(exc),
                )
                cause = humanize_infra_error(str(exc), include_detail=False)
                return ConnectionTestResponse(
                    success=False,
                    message=f"{cause} (SSH {host}:{port}, mã lỗi: {error_id})",
                )
            except Exception as exc:  # noqa: BLE001
                error_id = uuid.uuid4().hex[:8]
                logger.warning(
                    "snapshot_folder_ssh_probe_failed",
                    error_id=error_id,
                    host=host,
                    port=port,
                    error=str(exc),
                )
                return ConnectionTestResponse(
                    success=False,
                    message=f"Không đăng nhập/đọc được SSH {host}:{port}: {exc} (mã lỗi: {error_id})",
                )

        # [081 / 2026-06-10] file + rest_api KHÔNG dùng host/port truyền thống.
        # Skip SSRF check ở đây — helper riêng xử lý URL/path safety.
        if db_type == "file":
            start_f = time.monotonic()
            return await _safe_run(
                _test_file(extra or {}, timeout),
                start_f, db_type=db_type, host=(extra or {}).get("path", ""),
                timeout=timeout,
            )
        if db_type == "rest_api":
            # [081 audit 2026-06-10] SSRF guard cho REST API — base_url có thể trỏ
            # cloud metadata (169.254.169.254) / nội bộ. PHẢI validate giống RDBMS
            # path (defense-in-depth, dù admin/de đã privileged). Resolve host từ
            # URL rồi reject dải private/loopback/link-local/metadata.
            base_url = (extra or {}).get("base_url", "")
            api_host = _host_from_url(base_url)
            if not api_host:
                return ConnectionTestResponse(
                    success=False,
                    message="base_url không hợp lệ — thiếu hostname.",
                )
            ssrf_err = _validate_host_not_internal(api_host)
            if ssrf_err:
                return ConnectionTestResponse(success=False, message=ssrf_err)
            start_a = time.monotonic()
            return await _safe_run(
                _test_rest_api(extra or {}, password, timeout),
                start_a, db_type=db_type, host=api_host,
                timeout=timeout,
            )

        # [M3-C2 pre-tag round 3] SSRF guard — resolve hostname, reject
        # private/loopback/link-local/metadata IPs. Skipped when
        # ALLOW_INTERNAL_DB_TEST=True (dev override; default False since
        # pre-tag round 4 so banks deploy safe-by-default).
        ssrf_err = _validate_host_not_internal(host)
        if ssrf_err:
            return ConnectionTestResponse(success=False, message=ssrf_err)

        # [2026-05-22] database_name có thể rỗng (StarRocks catalog-level
        # connection). Convert "" → None để driver dùng default DB của user.
        db_for_driver: str | None = database_name if database_name else None

        start = time.monotonic()
        try:
            if db_type == "postgresql":
                version = await asyncio.wait_for(
                    _test_postgresql(host, port, db_for_driver, username, password, ssl_enabled, ca_certificate),
                    timeout=min(timeout, 10),
                )
            elif db_type == "oracle":
                version = await asyncio.wait_for(
                    _test_oracle(host, port, db_for_driver, username, password, ssl_enabled, ca_certificate),
                    timeout=min(timeout, 10),
                )
            elif db_type == "sqlserver":
                version = await asyncio.wait_for(
                    _test_sqlserver(host, port, db_for_driver, username, password, ssl_enabled, ca_certificate),
                    timeout=min(timeout, 10),
                )
            else:  # mysql | starrocks | singlestore — đều dùng MySQL wire protocol qua aiomysql
                version = await asyncio.wait_for(
                    _test_mysql(host, port, db_for_driver, username, password, ssl_enabled, ca_certificate),
                    timeout=min(timeout, 10),
                )

            latency_ms = int((time.monotonic() - start) * 1000)
            logger.info(
                "connection_test_success",
                db_type=db_type,
                host=host,
                latency_ms=latency_ms,
            )
            return ConnectionTestResponse(
                success=True,
                message=f"Kết nối thành công — {db_type} {version}, {latency_ms}ms",
                server_version=version,
                latency_ms=latency_ms,
            )

        except asyncio.TimeoutError:
            logger.warning("connection_test_timeout", db_type=db_type, host=host)
            return ConnectionTestResponse(
                success=False,
                message=f"Timeout sau {min(timeout, 10)}s",
            )
        except ValueError as ve:
            # [2026-06-02] ValueError = thông báo validation do CHÍNH ta raise
            # (vd "Oracle cần SERVICE_NAME — điền vào ô database"), KHÔNG phải
            # driver error → an toàn hiện nguyên văn. Trước đây bị handler
            # generic bên dưới chạy qua humanizer (include_detail=False) →
            # nuốt mất hướng dẫn, user chỉ thấy "thất bại do lỗi hệ thống".
            return ConnectionTestResponse(success=False, message=str(ve))
        except Exception as e:  # noqa: BLE001 — bao quát tất cả driver error
            # [P1-2 re-audit 2026-05-19] Driver exceptions (asyncpg/aiomysql)
            # leak host/port/db/user from the underlying conn string — the raw
            # blob stays in structlog only.
            # [2026-05-29 error-clarity] But an opaque "mã lỗi: xxx" left the
            # operator with no idea WHY their own connection test failed. Use
            # the CATEGORY-level humanizer (auth/refused/timeout/DNS) which
            # never echoes raw text (include_detail=False suppresses even the
            # fallback snippet), so it's actionable yet leak-safe. error_id
            # kept for log correlation.
            error_id = uuid.uuid4().hex[:8]
            logger.warning(
                "connection_test_failed",
                error_id=error_id,
                db_type=db_type,
                host=host,
                error=str(e),
                exc_info=True,
            )
            cause = humanize_infra_error(str(e), include_detail=False)
            return ConnectionTestResponse(
                success=False,
                message=f"{cause} (mã lỗi: {error_id})",
            )


# ─── SSL context builder ───────────────────────────────────────────────
import ssl as _ssl_lib
import tempfile as _tempfile


def _build_ssl_context(ca_certificate: str | None) -> _ssl_lib.SSLContext:
    """Build an SSLContext that verifies the server certificate.

    [M3-C1 pre-tag round 3] Previously asyncpg used ssl="require" (encrypt
    only, no verify) and aiomysql used create_default_context() (system CA
    only, ignoring user-uploaded CA). Both paths now verify the server cert
    using the CA that the user uploaded.

    If ca_certificate is None, fall back to system trust store (still
    verifies, just uses OS CAs).
    """
    ctx = _ssl_lib.create_default_context()
    if ca_certificate:
        # asyncpg / aiomysql need a file path or cadata string.
        # cadata= only works for PEM, which is what we accept.
        ctx.load_verify_locations(cadata=ca_certificate)
    return ctx


# ─── Driver-specific test helpers ────────────────────────────────────────
async def _test_postgresql(
    host: str, port: int, database: str | None, user: str, password: str,
    ssl: bool, ca_certificate: str | None,
) -> str:
    """Mở kết nối asyncpg, fetch server_version, đóng. Trả về version string."""
    import asyncpg

    ssl_arg: object = False
    if ssl:
        ssl_arg = _build_ssl_context(ca_certificate)

    conn = await asyncpg.connect(
        host=host,
        port=port,
        user=user,
        password=password,
        database=database,
        ssl=ssl_arg,
    )
    try:
        row = await conn.fetchrow("SELECT version()")
        version = str(row[0]) if row else "unknown"
        # Rút gọn: "PostgreSQL 16.2 on x86_64..." → "16.2"
        parts = version.split()
        if len(parts) >= 2 and parts[0].lower() == "postgresql":
            return parts[1].rstrip(",")
        return version[:80]
    finally:
        await conn.close()


async def _test_mysql(
    host: str, port: int, database: str | None, user: str, password: str,
    ssl: bool, ca_certificate: str | None,
) -> str:
    """Mở kết nối aiomysql, fetch @@version, đóng."""
    import aiomysql

    ssl_ctx = None
    if ssl:
        ssl_ctx = _build_ssl_context(ca_certificate)

    conn = await aiomysql.connect(
        host=host,
        port=port,
        user=user,
        password=password,
        db=database,
        ssl=ssl_ctx,
        autocommit=True,
    )
    try:
        async with conn.cursor() as cur:
            await cur.execute("SELECT VERSION()")
            row = await cur.fetchone()
            return str(row[0]) if row else "unknown"
    finally:
        conn.close()


async def _test_oracle(
    host: str, port: int, database: str | None, user: str, password: str,
    ssl: bool, ca_certificate: str | None,
) -> str:
    """Mở kết nối Oracle qua oracledb THIN mode (không cần Oracle Client).

    `database` = Oracle SERVICE_NAME → dsn EZConnect `host:port/service`.
    oracledb.connect là sync/blocking nên chạy trong thread (asyncio.to_thread)
    để không chặn event loop. `tcp_connect_timeout` cap thời gian bắt tay TCP.
    TCPS/SSL chưa hỗ trợ ở phase này (4 nguồn hiện dùng TCP 1521 qua relay .60).
    """
    import oracledb

    from app.core.oracle_client import ensure_thick_mode

    ensure_thick_mode()  # Oracle cũ ≤11g cần thick mode (Instant Client)

    if not database:
        raise ValueError("Oracle cần SERVICE_NAME — điền vào ô 'database'")

    def _connect() -> str:
        dsn = f"{host}:{port}/{database}"
        conn = oracledb.connect(
            user=user, password=password, dsn=dsn, tcp_connect_timeout=10,
        )
        try:
            return conn.version or "unknown"
        finally:
            conn.close()

    try:
        return await asyncio.to_thread(_connect)
    except Exception as e:  # noqa: BLE001
        # Nguồn Oracle QUÁ CŨ: python-oracledb thin chặn (DPY-3010 <12.1) và
        # Instant Client 19 báo ORA-28547 (sàn 11.2.0.4). Fallback sang JDBC THIN
        # (pure Java, giống DBeaver/SQL Developer) — KHÔNG dùng OCI nên né ORA-28547,
        # ojdbc8 nối 11.x→23ai (vendor ojdbc6/7/14 cho 10g/9i). Chỉ fallback khi lỗi
        # đúng là do BẤT TƯƠNG THÍCH VERSION — sai pass/service vẫn raise nguyên văn.
        from app.core.oracle_jdbc import is_version_incompatible, jdbc_oracle_op

        if not is_version_incompatible(str(e)):
            raise
        logger.info("oracle_test_jdbc_fallback", host=host, error=str(e)[:140])
        res = await jdbc_oracle_op(
            "test",
            {
                "host": host,
                "port": port,
                "service": database,
                "user": user,
                "password": password,
                "timeout": 10,
            },
        )
        return f"{res['version']} (JDBC thin · {res.get('driver', 'ojdbc')})"


async def _test_sqlserver(
    host: str, port: int, database: str | None, user: str, password: str,
    ssl: bool, ca_certificate: str | None,
) -> str:
    """Mở kết nối SQL Server qua pymssql (FreeTDS). database optional — default
    'master'. ssl: TDS Encrypt=true (tuỳ FreeTDS build, KHÔNG validate CA).

    pymssql sync → chạy trong thread (giống oracledb).
    """
    import pymssql

    db = database or "master"

    def _connect() -> str:
        cnx = pymssql.connect(
            server=host,
            port=port,
            user=user,
            password=password,
            database=db,
            login_timeout=10,
            timeout=10,
        )
        try:
            cur = cnx.cursor()
            cur.execute("SELECT @@VERSION")
            row = cur.fetchone()
            cur.close()
            # Server version string thường rất dài — cắt còn dòng đầu, max 120 ký tự
            if not row:
                return "unknown"
            ver = str(row[0]).splitlines()[0]
            return ver[:120]
        finally:
            cnx.close()

    return await asyncio.to_thread(_connect)


# ─── File + REST API helpers [081 / 2026-06-10] ──────────────────────────
async def _safe_run(
    coro,
    start: float,
    *,
    db_type: str,
    host: str,
    timeout: int,
) -> ConnectionTestResponse:
    """Wrap coroutine with timeout + humanize errors, mirror RDBMS path."""
    try:
        version = await asyncio.wait_for(coro, timeout=min(timeout, 30))
        latency_ms = int((time.monotonic() - start) * 1000)
        logger.info(
            "connection_test_success",
            db_type=db_type, host=host, latency_ms=latency_ms,
        )
        return ConnectionTestResponse(
            success=True,
            message=f"Kết nối thành công — {db_type} {version}, {latency_ms}ms",
            server_version=version,
            latency_ms=latency_ms,
        )
    except asyncio.TimeoutError:
        logger.warning("connection_test_timeout", db_type=db_type, host=host)
        return ConnectionTestResponse(
            success=False,
            message=f"Timeout sau {min(timeout, 30)}s",
        )
    except ValueError as ve:
        return ConnectionTestResponse(success=False, message=str(ve))
    except Exception as e:  # noqa: BLE001
        error_id = uuid.uuid4().hex[:8]
        logger.warning(
            "connection_test_failed",
            error_id=error_id, db_type=db_type, host=host,
            error=str(e), exc_info=True,
        )
        cause = humanize_infra_error(str(e), include_detail=False)
        return ConnectionTestResponse(
            success=False,
            message=f"{cause} (mã lỗi: {error_id})",
        )


async def _test_file(extra: dict, timeout: int) -> str:
    """Verify file source — local path stat hoặc S3 HEAD.

    `local`: kiểm `os.path.exists` + đọc thử header (chỉ stat metadata, không
    load nội dung). `s3`: dùng settings.S3_ENDPOINT + access keys (MinIO).
    """
    storage = extra.get("storage", "local")
    path = extra.get("path", "")
    fmt = extra.get("format", "csv")
    if not path:
        raise ValueError("file connection cần `extra.path`")

    if storage == "local":
        # [081 / 2026-06-10] CẢNH BÁO kiến trúc: test này chạy trên dp_api
        # (.97) nhưng SeaTunnel ingest chạy trên worker .96. File local PHẢI
        # tồn tại trên worker .96 mới đọc được lúc run. Test ở đây chỉ xác
        # nhận path hợp lệ trên .97 — KHÔNG đảm bảo .96 thấy file. Khuyến nghị
        # dùng storage='s3' (MinIO shared) cho ingest tin cậy.
        import os
        if not os.path.exists(path):
            raise ValueError(
                f"Đường dẫn không tồn tại trên API host: {path}. "
                "Lưu ý: file local phải có MẶT trên worker SeaTunnel (.96) lúc "
                "ingest — khuyến nghị dùng S3/MinIO để chia sẻ giữa các host."
            )
        if not os.access(path, os.R_OK):
            raise ValueError(f"File tồn tại nhưng không đọc được: {path}")
        size = os.path.getsize(path) if os.path.isfile(path) else None
        size_str = f"{size:,} bytes" if size is not None else "directory"
        return f"local {fmt} ({size_str})"

    if storage == "s3":
        # Dùng S3 credentials từ settings (MinIO platform-managed). boto3 sync
        # → asyncio.to_thread để không chặn event loop.
        s3_path = path[5:] if path.startswith("s3://") else path
        if "/" not in s3_path:
            raise ValueError(
                "S3 path phải có dạng s3://bucket/key (vd s3://landing/foo.csv)"
            )
        bucket, key = s3_path.split("/", 1)

        def _head() -> str:
            import boto3
            s3 = boto3.client(
                "s3",
                endpoint_url=settings.S3_ENDPOINT,
                aws_access_key_id=settings.S3_ACCESS_KEY,
                aws_secret_access_key=settings.S3_SECRET_KEY,
                region_name="us-east-1",
            )
            # [081 P3] Folder (key rỗng/kết thúc /) → list prefix, đếm file.
            if not key or key.endswith("/"):
                resp = s3.list_objects_v2(Bucket=bucket, Prefix=key, MaxKeys=1000)
                objs = [o for o in resp.get("Contents", []) if not o["Key"].endswith("/") and o["Size"] > 0]
                if not objs:
                    raise ValueError(f"Không có file nào trong s3://{bucket}/{key}")
                total = sum(o["Size"] for o in objs)
                return f"s3 {fmt} folder ({len(objs)} file, {total:,} bytes)"
            head = s3.head_object(Bucket=bucket, Key=key)
            size = head.get("ContentLength", 0)
            return f"s3 {fmt} ({size:,} bytes)"

        return await asyncio.to_thread(_head)

    raise ValueError(f"Unknown storage='{storage}' (chỉ 'local'/'s3')")


async def _test_rest_api(extra: dict, password: str, timeout: int) -> str:
    """GET base_url với auth header — accept HTTP 2xx/3xx như "kết nối OK".

    Không tải full payload (stream head). Phase này KHÔNG verify response
    schema — chỉ check reachable + auth không 401/403.
    """
    import httpx

    base_url = extra.get("base_url", "")
    if not base_url:
        raise ValueError("rest_api cần `extra.base_url`")
    auth_kind = extra.get("auth_kind", "none")
    headers = dict(extra.get("extra_headers", {}))
    verify = extra.get("verify_ssl", True)

    auth = None
    if auth_kind == "bearer":
        if not password:
            raise ValueError("auth_kind='bearer' cần token (trường password).")
        headers["Authorization"] = f"Bearer {password}"
    elif auth_kind == "basic":
        # username từ field username của ConnectionCreate đã không có ở extra
        # → expect caller cũng phải gửi qua trường ngoài. Phase này dùng
        # password = "user:pass" để giữ 1 secret/connection. Document rõ.
        if ":" not in password:
            raise ValueError(
                "auth_kind='basic' cần password dạng 'user:pass'."
            )
        u, p = password.split(":", 1)
        auth = httpx.BasicAuth(u, p)
    elif auth_kind == "api_key":
        api_key_header = extra.get("api_key_header", "X-API-Key")
        if not password:
            raise ValueError("auth_kind='api_key' cần key (trường password).")
        headers[api_key_header] = password
    # 'none' → no headers added

    async with httpx.AsyncClient(
        timeout=min(timeout, 30),
        verify=verify,
        follow_redirects=True,
    ) as client:
        resp = await client.get(base_url, headers=headers, auth=auth)
        if resp.status_code in (401, 403):
            raise ValueError(
                f"HTTP {resp.status_code} — auth thất bại (kiểm tra token/key)."
            )
        if resp.status_code >= 400:
            raise ValueError(
                f"HTTP {resp.status_code} — không đọc được endpoint."
            )
        # Try to peek response shape
        ctype = resp.headers.get("content-type", "")
        body_len = len(resp.content) if resp.content is not None else 0
        return f"HTTP {resp.status_code} {ctype} ({body_len:,} bytes)"


# ─── [081 audit 2026-06-10] Schema inference — Fivetran/Airbyte-style ──────
def _infer_col_type_from_values(values: list) -> str:
    """Đoán SeaTunnel type từ list giá trị mẫu (đã bỏ None/empty).

    Ưu tiên hẹp→rộng: boolean < bigint < double < string. Bất kỳ giá trị nào
    không khớp type hẹp → nới sang rộng hơn. Rỗng → string (an toàn nhất).
    """
    if not values:
        return "string"
    all_bool = True
    all_int = True
    all_float = True
    for v in values:
        s = str(v).strip()
        if s == "":
            continue
        low = s.lower()
        if low not in ("true", "false", "0", "1"):
            all_bool = False
        try:
            int(s)
        except ValueError:
            all_int = False
        try:
            float(s)
        except ValueError:
            all_float = False
    # bool chỉ khi giá trị thực sự true/false (không phải 0/1 — dễ nhầm số)
    if all_bool and any(str(v).strip().lower() in ("true", "false") for v in values):
        return "boolean"
    if all_int:
        return "bigint"
    if all_float:
        return "double"
    return "string"


def _infer_from_csv(text: str, has_header: bool, delimiter: str) -> tuple[list[dict], int]:
    """CSV → (columns, sample_row_count). Header → tên cột; nếu không header →
    col_1..col_N. Đoán type từ tối đa 100 dòng mẫu."""
    import csv
    import io

    reader = csv.reader(io.StringIO(text), delimiter=delimiter or ",")
    rows = list(reader)
    if not rows:
        return [], 0
    if has_header:
        header = rows[0]
        data_rows = rows[1:101]
    else:
        header = [f"col_{i+1}" for i in range(len(rows[0]))]
        data_rows = rows[:100]
    cols: list[dict] = []
    for i, name in enumerate(header):
        col_values = [r[i] for r in data_rows if i < len(r)]
        col_type = _infer_col_type_from_values(col_values)
        clean_name = (name or f"col_{i+1}").strip()
        cols.append({"name": clean_name, "col_type": col_type})
    return cols, len(data_rows)


def _infer_from_json_records(records: list) -> tuple[list[dict], int]:
    """JSON array of objects → columns. Union keys của tối đa 100 record đầu.
    Type đoán từ giá trị JSON gốc (giữ bool/int/float/str)."""
    sample = records[:100]
    # Union keys giữ thứ tự xuất hiện
    key_order: list[str] = []
    seen: set = set()
    for rec in sample:
        if isinstance(rec, dict):
            for k in rec.keys():
                if k not in seen:
                    seen.add(k)
                    key_order.append(k)
    cols: list[dict] = []
    for k in key_order:
        vals = [rec.get(k) for rec in sample if isinstance(rec, dict) and rec.get(k) is not None]
        col_type = _infer_json_type(vals)
        cols.append({"name": k, "col_type": col_type})
    return cols, len(sample)


def _infer_json_type(values: list) -> str:
    """Type từ giá trị JSON native (bool/int/float/str/dict/list)."""
    if not values:
        return "string"
    if all(isinstance(v, bool) for v in values):
        return "boolean"
    if all(isinstance(v, int) and not isinstance(v, bool) for v in values):
        return "bigint"
    if all(isinstance(v, (int, float)) and not isinstance(v, bool) for v in values):
        return "double"
    # dict/list/mixed → string (SeaTunnel sẽ lưu JSON-as-string ở raw layer)
    return "string"


def _navigate_json_path(data, path: str):
    """Rút mảng record từ JSON theo path dạng `$.data.items` (đơn giản, dot-only)."""
    if not path or path in ("$", "$."):
        return data
    p = path.lstrip("$").lstrip(".")
    cur = data
    for part in p.split("."):
        if not part:
            continue
        if isinstance(cur, dict):
            cur = cur.get(part)
        else:
            return None
    return cur


def _read_file_sample_bytes(extra: dict, max_bytes: int) -> bytes:
    """[081 P3 2026-06-10] Đọc ~max_bytes đầu của file (local/s3). Nếu path là
    THƯ MỤC (kết thúc `/` hoặc không có extension + có file con) → đọc FILE ĐẦU
    để dò schema/preview. Run ingest đọc TẤT CẢ file trong folder (SeaTunnel)."""
    storage = extra.get("storage", "local")
    path = extra.get("path", "")
    if storage == "local":
        import os
        target = path
        if os.path.isdir(path):
            files = sorted(
                os.path.join(path, f) for f in os.listdir(path)
                if os.path.isfile(os.path.join(path, f))
            )
            if not files:
                raise ValueError(f"Thư mục rỗng: {path}")
            target = files[0]
        with open(target, "rb") as f:
            return f.read(max_bytes)
    # s3
    s3_path = path[5:] if path.startswith("s3://") else path
    if "/" not in s3_path:
        raise ValueError("S3 path phải dạng s3://bucket/key")
    bucket, key = s3_path.split("/", 1)
    import boto3
    s3 = boto3.client(
        "s3", endpoint_url=settings.S3_ENDPOINT,
        aws_access_key_id=settings.S3_ACCESS_KEY,
        aws_secret_access_key=settings.S3_SECRET_KEY,
        region_name="us-east-1",
    )
    # Folder (key rỗng hoặc kết thúc /) → list prefix, lấy object đầu (bỏ "folder marker").
    if not key or key.endswith("/"):
        resp = s3.list_objects_v2(Bucket=bucket, Prefix=key, MaxKeys=50)
        objs = [o for o in resp.get("Contents", []) if not o["Key"].endswith("/") and o["Size"] > 0]
        if not objs:
            raise ValueError(f"Không có file nào trong s3://{bucket}/{key}")
        key = sorted(objs, key=lambda o: o["Key"])[0]["Key"]
    obj = s3.get_object(Bucket=bucket, Key=key, Range=f"bytes=0-{max_bytes-1}")
    return obj["Body"].read()


async def _infer_file_schema(extra: dict) -> tuple[list[dict], int, str]:
    """Đọc sample file (local/s3) → (columns, sample_count, table_name)."""
    storage = extra.get("storage", "local")
    path = extra.get("path", "")
    fmt = extra.get("format", "csv")
    has_header = extra.get("has_header", True)
    delimiter = extra.get("delimiter", ",")
    encoding = extra.get("encoding", "utf-8")
    if not path:
        raise ValueError("file connection cần extra.path để dò schema")

    # Tên bảng gợi ý từ filename (bỏ extension, sanitize)
    import os
    import re as _re
    base = os.path.basename(path.rstrip("/")) or "ingested"
    table_name = _re.sub(r"[^a-z0-9_]+", "_", base.rsplit(".", 1)[0].lower()).strip("_") or "ingested"

    # Đọc ~256KB đầu đủ để lấy header + sample (folder → file đầu).
    MAX_BYTES = 256 * 1024
    raw = await asyncio.to_thread(_read_file_sample_bytes, extra, MAX_BYTES)
    text = raw.decode(encoding, errors="replace")
    if fmt == "csv":
        cols, n = _infer_from_csv(text, has_header, delimiter)
        return cols, n, table_name
    if fmt == "json":
        import json as _json
        # JSON file có thể là array hoặc {root: [...]}. Thử parse; nếu truncated
        # (đọc 256KB cắt giữa chừng) → fallback NDJSON (mỗi dòng 1 object).
        records: list = []
        root_path = extra.get("json_root_path", "")
        try:
            data = _json.loads(text)
            arr = _navigate_json_path(data, root_path) if root_path else data
            if isinstance(arr, list):
                records = arr
            elif isinstance(arr, dict):
                records = [arr]
        except _json.JSONDecodeError:
            # NDJSON / truncated — parse từng dòng hợp lệ
            for line in text.splitlines():
                line = line.strip().rstrip(",")
                if not line or line in ("[", "]"):
                    continue
                try:
                    records.append(_json.loads(line))
                except _json.JSONDecodeError:
                    continue
        if not records:
            raise ValueError("Không parse được record JSON nào từ sample.")
        cols, n = _infer_from_json_records(records)
        return cols, n, table_name
    raise ValueError(f"Format '{fmt}' chưa hỗ trợ infer (chỉ csv/json).")


async def _infer_rest_api_schema(extra: dict, password: str, timeout: int) -> tuple[list[dict], int, str]:
    """GET endpoint → parse JSON theo response_path → infer columns."""
    import httpx

    base_url = extra.get("base_url", "")
    if not base_url:
        raise ValueError("rest_api cần extra.base_url để dò schema")
    auth_kind = extra.get("auth_kind", "none")
    api_key_header = extra.get("api_key_header", "X-API-Key")
    headers = dict(extra.get("extra_headers", {}))
    verify = extra.get("verify_ssl", True)
    response_path = extra.get("response_path", "")

    auth = None
    if auth_kind == "bearer":
        headers["Authorization"] = f"Bearer {password}"
    elif auth_kind == "basic":
        if ":" in password:
            u, p = password.split(":", 1)
            auth = httpx.BasicAuth(u, p)
    elif auth_kind == "api_key":
        headers[api_key_header] = password

    async with httpx.AsyncClient(timeout=min(timeout, 30), verify=verify, follow_redirects=True) as client:
        resp = await client.get(base_url, headers=headers, auth=auth)
        resp.raise_for_status()
        data = resp.json()

    arr = _navigate_json_path(data, response_path) if response_path else data
    if isinstance(arr, dict):
        arr = [arr]
    if not isinstance(arr, list) or not arr:
        raise ValueError(
            "Response không phải JSON array hoặc rỗng. Kiểm tra response_path "
            "(vd $.data.items) trỏ đúng mảng record."
        )
    cols, n = _infer_from_json_records(arr)
    # table name từ path cuối URL
    import re as _re
    from urllib.parse import urlparse
    last = (urlparse(base_url).path.rstrip("/").rsplit("/", 1)[-1]) or "api_data"
    table_name = _re.sub(r"[^a-z0-9_]+", "_", last.lower()).strip("_") or "api_data"
    return cols, n, table_name


# ─── [081 P2 2026-06-10] Preview sample data ──────────────────────────────
def _csv_rows(text: str, has_header: bool, delimiter: str, limit: int) -> tuple[list[str], list[list[str]]]:
    import csv
    import io
    reader = csv.reader(io.StringIO(text), delimiter=delimiter or ",")
    rows = list(reader)
    if not rows:
        return [], []
    if has_header:
        header = [str(h).strip() for h in rows[0]]
        data = rows[1:limit + 1]
    else:
        header = [f"col_{i+1}" for i in range(len(rows[0]))]
        data = rows[:limit]
    out_rows = [[str(c) for c in r] for r in data]
    return header, out_rows


def _json_rows(records: list, limit: int) -> tuple[list[str], list[list[str]]]:
    sample = records[:limit]
    key_order: list[str] = []
    seen: set = set()
    for rec in sample:
        if isinstance(rec, dict):
            for k in rec.keys():
                if k not in seen:
                    seen.add(k)
                    key_order.append(k)
    out_rows: list[list[str]] = []
    for rec in sample:
        if not isinstance(rec, dict):
            continue
        out_rows.append([_stringify(rec.get(k)) for k in key_order])
    return key_order, out_rows


def _stringify(v) -> str:
    if v is None:
        return ""
    if isinstance(v, (dict, list)):
        import json as _json
        return _json.dumps(v, ensure_ascii=False)[:200]
    return str(v)


async def _preview_file_data(extra: dict, limit: int) -> tuple[list[str], list[list[str]]]:
    storage = extra.get("storage", "local")
    path = extra.get("path", "")
    fmt = extra.get("format", "csv")
    has_header = extra.get("has_header", True)
    delimiter = extra.get("delimiter", ",")
    encoding = extra.get("encoding", "utf-8")
    if not path:
        raise ValueError("file connection cần extra.path để preview")
    MAX_BYTES = 256 * 1024
    raw = await asyncio.to_thread(_read_file_sample_bytes, extra, MAX_BYTES)
    text = raw.decode(encoding, errors="replace")
    if fmt == "csv":
        return _csv_rows(text, has_header, delimiter, limit)
    if fmt == "json":
        import json as _json
        records: list = []
        root_path = extra.get("json_root_path", "")
        try:
            data = _json.loads(text)
            arr = _navigate_json_path(data, root_path) if root_path else data
            records = arr if isinstance(arr, list) else ([arr] if isinstance(arr, dict) else [])
        except _json.JSONDecodeError:
            for line in text.splitlines():
                line = line.strip().rstrip(",")
                if not line or line in ("[", "]"):
                    continue
                try:
                    records.append(_json.loads(line))
                except _json.JSONDecodeError:
                    continue
        if not records:
            raise ValueError("Không parse được record JSON nào.")
        return _json_rows(records, limit)
    raise ValueError(f"Format '{fmt}' chưa hỗ trợ preview.")


async def _preview_rest_api_data(extra: dict, password: str, timeout: int, limit: int) -> tuple[list[str], list[list[str]]]:
    cols, _, _ = await _infer_rest_api_schema(extra, password, timeout)
    # Lấy lại records để build rows (gọi lần nữa — preview ít dùng, chấp nhận).
    import httpx
    base_url = extra.get("base_url", "")
    auth_kind = extra.get("auth_kind", "none")
    api_key_header = extra.get("api_key_header", "X-API-Key")
    headers = dict(extra.get("extra_headers", {}))
    verify = extra.get("verify_ssl", True)
    response_path = extra.get("response_path", "")
    auth = None
    if auth_kind == "bearer":
        headers["Authorization"] = f"Bearer {password}"
    elif auth_kind == "basic" and ":" in password:
        u, p = password.split(":", 1)
        auth = httpx.BasicAuth(u, p)
    elif auth_kind == "api_key":
        headers[api_key_header] = password
    async with httpx.AsyncClient(timeout=min(timeout, 30), verify=verify, follow_redirects=True) as client:
        resp = await client.get(base_url, headers=headers, auth=auth)
        resp.raise_for_status()
        data = resp.json()
    arr = _navigate_json_path(data, response_path) if response_path else data
    if isinstance(arr, dict):
        arr = [arr]
    if not isinstance(arr, list):
        raise ValueError("Response không phải JSON array.")
    return _json_rows(arr, limit)
