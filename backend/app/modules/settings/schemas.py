"""Pydantic schemas — Sprint G3."""
from __future__ import annotations

from datetime import datetime
from typing import Any, Literal, Optional
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field


SectionKey = Literal[
    "branding",
    "smtp",
    "telegram",
    "ldap",
    "llm",
    "security",
    "data",
    "i18n",
]


class SettingItem(BaseModel):
    model_config = ConfigDict(from_attributes=True)
    id: UUID
    section: str
    key: str
    value: Any
    is_secret: bool
    description: Optional[str]
    updated_at: datetime


class SectionOut(BaseModel):
    section: str
    items: dict[str, Any]
    masked_keys: list[str] = Field(default_factory=list)


class SectionUpdate(BaseModel):
    items: dict[str, Any]


# ── Branding (public) ──────────────────────────────────────────────────────
class PublicBranding(BaseModel):
    app_name: str = "Data Platform"
    logo_url: Optional[str] = None
    favicon_url: Optional[str] = None
    primary_color: str = "#0ea5e9"
    # [P1-3 audit 2026-05-19] FE chỉ render tab "LDAP / AD" khi flag này true.
    # Tránh user nhập credential vào tab LDAP khi ngân hàng chưa cấu hình.
    ldap_enabled: bool = False


class PublicAppConfig(BaseModel):
    """Non-secret runtime values used by the pipeline wizards."""

    lakehouse_database: str
    lakehouse_target_fingerprint: str
    lakehouse_service: str
    sink_kind: str
    sink_label: str
    cdc_max_tables_per_pipeline: int = 30
    cdc_slot_size: int = 5
    batch_source_default_reader_budget: int = 8
    batch_source_max_reader_budget: int = 10
    batch_source_small_table_concurrency: int = 4


# ── Tester request/response ───────────────────────────────────────────────
class TestSmtpRequest(BaseModel):
    host: str
    port: int
    user: Optional[str] = None
    password: Optional[str] = None
    use_tls: bool = True
    from_addr: str
    to_addr: str


class TestTelegramRequest(BaseModel):
    bot_token: str
    chat_id: str


class TestLlmRequest(BaseModel):
    # 2026-05-20: + groq + ollama. Ollama cho phép api_key trống (self-host
    # thường không yêu cầu auth khi chạy trong cùng network khép kín).
    provider: Literal["gemini", "groq", "ollama", "openai", "anthropic"] = "gemini"
    api_key: str = ""
    model: Optional[str] = None
    base_url: Optional[str] = None
    prompt: str = "ping"


class TestLdapRequest(BaseModel):
    uri: str
    bind_dn: str
    bind_password: str
    user_base_dn: str
    user_filter: str = "(uid={username})"
    use_tls: bool = True
    cert_policy: Literal["demand", "allow", "never"] = "demand"
    test_username: Optional[str] = None
    test_password: Optional[str] = None


class TestResult(BaseModel):
    ok: bool
    message: str
    detail: Optional[dict[str, Any]] = None


# ── LDAP login ─────────────────────────────────────────────────────────────
class LdapLoginRequest(BaseModel):
    username: str
    password: str
