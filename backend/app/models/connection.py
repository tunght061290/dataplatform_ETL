"""Connection ORM model — theo docs/02_DATABASE_SCHEMA.md + fixes/02 mapping.

Password lưu mã hóa AES-256-GCM: cặp (encrypted_password, password_iv) — BYTEA.
KHÔNG BAO GIỜ trả về plain password qua API.
"""
import uuid
from datetime import datetime
from typing import Optional

from sqlalchemy import (
    Boolean,
    DateTime,
    ForeignKey,
    Integer,
    LargeBinary,
    String,
    Text,
    func,
)
from sqlalchemy.dialects.postgresql import ARRAY, JSONB, UUID
from sqlalchemy.orm import Mapped, mapped_column

from app.core.database import Base


class Connection(Base):
    __tablename__ = "connections"

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        primary_key=True,
        default=uuid.uuid4,
    )
    name: Mapped[str] = mapped_column(String(100), unique=True, nullable=False)
    # [C1 2026-05-18] Technical key — stable, ASCII, lowercase. Display
    # name (`name`) có thể đổi tự do; slug bất biến khi đã có pipeline
    # phụ thuộc (enforced by DB trigger trg_connections_slug_immutable).
    slug: Mapped[str] = mapped_column(
        String(30), unique=True, nullable=False, index=True
    )
    # Business prefix used only for target table naming. Unlike ``slug`` this
    # is intentionally NOT unique: multiple physical connections belonging to
    # the same source system (for example TTS old/new) may share one prefix.
    sink_table_prefix: Mapped[str] = mapped_column(
        String(30),
        nullable=False,
        # Keep direct ORM callers/tests backward-compatible. The API service
        # still sets this explicitly so responses have the value immediately.
        default=lambda context: context.get_current_parameters().get("slug"),
    )
    db_type: Mapped[str] = mapped_column(String(30), nullable=False, index=True)
    # [081_connection_extra 2026-06-10] host/port/username/encrypted_password/
    # password_iv nullable để hỗ trợ file/local + file/s3 + rest_api (config
    # đầy đủ lưu trong `extra` JSONB). Pydantic enforce theo db_type.
    host: Mapped[Optional[str]] = mapped_column(String(255))
    port: Mapped[Optional[int]] = mapped_column(Integer)
    database_name: Mapped[str] = mapped_column(String(255), nullable=False)
    username: Mapped[Optional[str]] = mapped_column(String(64))

    # AES-256-GCM encrypted password (BYTEA in PostgreSQL). NULL với file/local
    # (không có secret). REST API: token được encrypt vào đây.
    encrypted_password: Mapped[Optional[bytes]] = mapped_column(LargeBinary)
    password_iv: Mapped[Optional[bytes]] = mapped_column(LargeBinary)

    ssl_enabled: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    ca_certificate: Mapped[Optional[str]] = mapped_column(Text)
    conn_timeout: Mapped[int] = mapped_column(Integer, nullable=False, default=30)
    max_pool_size: Mapped[int] = mapped_column(Integer, nullable=False, default=10)

    roles: Mapped[list[str]] = mapped_column(
        ARRAY(String(10)),
        nullable=False,
        default=lambda: ["source"],
        server_default="{source}",
    )

    description: Mapped[Optional[str]] = mapped_column(Text)

    # D-037: declarative metadata crawl filter (Phase 3.6)
    # {schema_includes: [...], schema_excludes: [...],
    #  table_includes: [...], table_excludes: [...]}
    crawl_filter: Mapped[dict] = mapped_column(
        JSONB, nullable=False, default=dict, server_default="{}"
    )

    # [081 / 2026-06-10] Config riêng theo db_type: file/local + file/s3 + rest_api.
    # RDBMS: {} (default). Xem app/schemas/connection.py FileExtra/RestApiExtra.
    extra: Mapped[dict] = mapped_column(
        JSONB, nullable=False, default=dict, server_default="{}"
    )

    last_test_status: Mapped[str] = mapped_column(
        String(20), nullable=False, default="untested", server_default="untested"
    )
    last_test_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    last_test_message: Mapped[Optional[str]] = mapped_column(Text)
    # Latency of the most recent successful test (ms). Null for untested or
    # failed-without-timing runs (e.g. driver error before the round-trip).
    last_test_latency_ms: Mapped[Optional[int]] = mapped_column(Integer)

    created_by: Mapped[Optional[uuid.UUID]] = mapped_column(
        UUID(as_uuid=True), ForeignKey("users.id")
    )

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
        onupdate=func.now(),
    )
