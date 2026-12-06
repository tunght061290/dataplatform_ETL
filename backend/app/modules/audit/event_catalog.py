"""Audit event catalog — Sprint G1.

Tập trung danh sách event_type + metadata (category, severity mặc định, label VN)
để các module khác chỉ cần gọi `log_event(AUDIT_EVENTS.AUTH_LOGIN, ...)`.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Literal


EventCategory = Literal["auth", "data", "query", "admin", "system", "security"]
DefaultSeverity = Literal["info", "warning", "error", "critical"]


@dataclass(frozen=True)
class AuditEventDef:
    event_type: str
    category: EventCategory
    default_severity: DefaultSeverity = "info"
    label_vi: str = ""


# AUTH (8)
AUTH_LOGIN = AuditEventDef("AUTH_LOGIN", "auth", "info", "Đăng nhập")
AUTH_LOGIN_FAILED = AuditEventDef("AUTH_LOGIN_FAILED", "auth", "warning", "Đăng nhập thất bại")
AUTH_LOGOUT = AuditEventDef("AUTH_LOGOUT", "auth", "info", "Đăng xuất")
AUTH_TOKEN_REFRESH = AuditEventDef("AUTH_TOKEN_REFRESH", "auth", "info", "Làm mới token")
AUTH_PASSWORD_CHANGE = AuditEventDef("AUTH_PASSWORD_CHANGE", "auth", "info", "Đổi mật khẩu")
AUTH_PASSWORD_RESET = AuditEventDef("AUTH_PASSWORD_RESET", "auth", "warning", "Đặt lại mật khẩu")
AUTH_LDAP_LOGIN = AuditEventDef("AUTH_LDAP_LOGIN", "auth", "info", "Đăng nhập LDAP")
AUTH_LDAP_LOGIN_FAILED = AuditEventDef("AUTH_LDAP_LOGIN_FAILED", "auth", "warning", "Đăng nhập LDAP thất bại")

# DATA / CRUD (8)
DATA_CREATE = AuditEventDef("DATA_CREATE", "data", "info", "Tạo bản ghi")
DATA_UPDATE = AuditEventDef("DATA_UPDATE", "data", "info", "Cập nhật bản ghi")
DATA_DELETE = AuditEventDef("DATA_DELETE", "data", "warning", "Xoá bản ghi")
DATA_EXPORT = AuditEventDef("DATA_EXPORT", "data", "warning", "Xuất dữ liệu")
DATA_IMPORT = AuditEventDef("DATA_IMPORT", "data", "info", "Nhập dữ liệu")
PIPELINE_RUN_START = AuditEventDef("PIPELINE_RUN_START", "data", "info", "Bắt đầu pipeline")
PIPELINE_RUN_END = AuditEventDef("PIPELINE_RUN_END", "data", "info", "Kết thúc pipeline")

# [2026-05-28] Batch schema drift — detect tại trigger time (so snapshot
# với source columns hiện tại) + áp dụng policy mapping_rules.schema.
BATCH_DRIFT_DETECTED = AuditEventDef("BATCH_DRIFT_DETECTED", "data", "warning", "Phát hiện thay đổi schema nguồn (batch)")
BATCH_DRIFT_AUTO_APPLIED = AuditEventDef("BATCH_DRIFT_AUTO_APPLIED", "data", "info", "Tự áp dụng schema mới vào sink")
BATCH_DRIFT_BLOCKED = AuditEventDef("BATCH_DRIFT_BLOCKED", "data", "warning", "Chặn pipeline vì breaking schema change")
BATCH_DRIFT_VERSION_BUMPED = AuditEventDef("BATCH_DRIFT_VERSION_BUMPED", "data", "warning", "Bump version sink table do breaking change")

# QUERY (4) — Module 11 P0-3 2026-05-19: QUERY_EXECUTE_UNSAFE_NO_LIMIT cho admin
# override `?unsafe_no_limit=true` (bypass QUERY_MAX_ROWS_RETURNED cap).
QUERY_EXECUTE = AuditEventDef("QUERY_EXECUTE", "query", "info", "Thực thi SQL")
QUERY_EXECUTE_FAILED = AuditEventDef("QUERY_EXECUTE_FAILED", "query", "warning", "Thực thi SQL thất bại")
QUERY_EXECUTE_UNSAFE_NO_LIMIT = AuditEventDef("QUERY_EXECUTE_UNSAFE_NO_LIMIT", "query", "warning", "Admin bỏ row cap khi thực thi SQL")
QUERY_EXPORT_RESULT = AuditEventDef("QUERY_EXPORT_RESULT", "query", "warning", "Xuất kết quả truy vấn")

# ADMIN (8)
ADMIN_USER_CREATE = AuditEventDef("ADMIN_USER_CREATE", "admin", "info", "Tạo user")
ADMIN_USER_UPDATE = AuditEventDef("ADMIN_USER_UPDATE", "admin", "info", "Cập nhật user")
ADMIN_USER_DELETE = AuditEventDef("ADMIN_USER_DELETE", "admin", "warning", "Xoá user")
ADMIN_USER_ROLE_CHANGE = AuditEventDef("ADMIN_USER_ROLE_CHANGE", "admin", "warning", "Đổi role")
# [P0-2 audit 2026-05-19] Admin reset password for other users — NHNN TT09 §6.2.
ADMIN_USER_RESET_PASSWORD = AuditEventDef("ADMIN_USER_RESET_PASSWORD", "admin", "warning", "Admin reset mật khẩu user")
ADMIN_PERMISSION_GRANT = AuditEventDef("ADMIN_PERMISSION_GRANT", "admin", "warning", "Cấp quyền")
ADMIN_PERMISSION_REVOKE = AuditEventDef("ADMIN_PERMISSION_REVOKE", "admin", "warning", "Thu hồi quyền")
ADMIN_SETTINGS_UPDATE = AuditEventDef("ADMIN_SETTINGS_UPDATE", "admin", "info", "Cập nhật cấu hình")
ADMIN_MATRIX_UPDATE = AuditEventDef("ADMIN_MATRIX_UPDATE", "admin", "info", "Cập nhật matrix")

# SYSTEM (4)
SYSTEM_STARTUP = AuditEventDef("SYSTEM_STARTUP", "system", "info", "Khởi động hệ thống")
SYSTEM_SHUTDOWN = AuditEventDef("SYSTEM_SHUTDOWN", "system", "info", "Tắt hệ thống")
SYSTEM_ERROR = AuditEventDef("SYSTEM_ERROR", "system", "error", "Lỗi hệ thống")
# [2026-05-28 Layer 4 catalog auto-refresh] Crawl phát hiện bảng mới ở nguồn
# chưa từng có trong source_table_cache. KHÔNG tự thêm vào pipeline — chỉ
# thông báo Operator + để họ click chủ động (yêu cầu an toàn bank).
CATALOG_NEW_TABLES_DETECTED = AuditEventDef(
    "CATALOG_NEW_TABLES_DETECTED", "data", "info",
    "Phát hiện bảng mới ở nguồn sau khi crawl catalog",
)
# [2026-06-04 Mức 1] Crawl phát hiện cấu trúc cột thay đổi (add/drop/type) ở
# bảng đã có. Tách khỏi CATALOG_NEW_TABLES_DETECTED vì action khác hẳn:
# bảng mới → "thêm vào pipeline?"; cột thay đổi → "kiểm tra pipeline nào ăn
# bảng này, sửa mapping nếu cần". Severity warning (cao hơn info bảng-mới)
# vì rủi ro pipeline runtime: VARCHAR2(50)→(20) sẽ làm SeaTunnel fail.
CATALOG_SCHEMA_CHANGED = AuditEventDef(
    "CATALOG_SCHEMA_CHANGED", "data", "warning",
    "Phát hiện thay đổi cấu trúc cột ở bảng đã có sau khi crawl catalog",
)

# PIPELINE lifecycle
PIPELINE_CREATE = AuditEventDef("PIPELINE_CREATE", "data", "info", "Tạo pipeline")
PIPELINE_UPDATE = AuditEventDef("PIPELINE_UPDATE", "data", "info", "Cập nhật pipeline")
PIPELINE_CONFIG_RESTORE = AuditEventDef("PIPELINE_CONFIG_RESTORE", "data", "warning", "Khôi phục cấu hình pipeline")
PIPELINE_FRESHNESS_POLICY = AuditEventDef("PIPELINE_FRESHNESS_POLICY", "data", "info", "Cập nhật ngưỡng độ mới dữ liệu")
PIPELINE_BACKFILL_CREATE = AuditEventDef("PIPELINE_BACKFILL_CREATE", "data", "info", "Tạo đợt backfill")
PIPELINE_BACKFILL_PAUSE = AuditEventDef("PIPELINE_BACKFILL_PAUSE", "data", "info", "Tạm dừng đợt backfill")
PIPELINE_BACKFILL_RESUME = AuditEventDef("PIPELINE_BACKFILL_RESUME", "data", "info", "Tiếp tục đợt backfill")
PIPELINE_BACKFILL_CANCEL = AuditEventDef("PIPELINE_BACKFILL_CANCEL", "data", "warning", "Kết thúc đợt backfill")
PIPELINE_DELETE = AuditEventDef("PIPELINE_DELETE", "data", "warning", "Xoá pipeline")
# Module 4 P0-2 2026-05-19: NHNN TT09 requires "who triggered/cancelled which run".
PIPELINE_TRIGGER = AuditEventDef("PIPELINE_TRIGGER", "data", "info", "Trigger pipeline")
PIPELINE_RUN_CANCEL = AuditEventDef("PIPELINE_RUN_CANCEL", "data", "warning", "Hủy pipeline run")
# [Proposal 002 / 2026-05-28] Partial-success + selective retry trail.
# PARTIAL_SUCCESS_DETECTED is fired by orchestration post-mortem when a
# run resolves to mixed outcomes — gives ops a queryable audit signal
# without having to grep structlog. RETRY_FAILED_TABLES records each
# selective retry submission with the source run + ordinals retried,
# satisfying NHNN TT09's "every privileged data re-run must be traceable
# to a named operator" rule (the same reason PIPELINE_TRIGGER exists).
PIPELINE_RUN_PARTIAL_SUCCESS = AuditEventDef(
    "PIPELINE_RUN_PARTIAL_SUCCESS", "data", "warning",
    "Pipeline run kết thúc trạng thái partial_success"
)
PIPELINE_RUN_RETRY_FAILED_TABLES = AuditEventDef(
    "PIPELINE_RUN_RETRY_FAILED_TABLES", "data", "info",
    "Chạy lại các bảng lỗi từ pipeline run"
)

# CONNECTION (5) — Module 3 audit P0-2 2026-05-19: NHNN TT09 compliance.
# Credential CRUD + test must persist to audit_logs.
CONNECTION_CREATE = AuditEventDef("CONNECTION_CREATE", "data", "info", "Tạo kết nối DB")
CONNECTION_UPDATE = AuditEventDef("CONNECTION_UPDATE", "data", "info", "Cập nhật kết nối DB")
CONNECTION_DELETE = AuditEventDef("CONNECTION_DELETE", "data", "warning", "Xoá kết nối DB")
CONNECTION_TEST = AuditEventDef("CONNECTION_TEST", "data", "info", "Test kết nối DB (đã lưu)")
CONNECTION_TEST_INLINE = AuditEventDef("CONNECTION_TEST_INLINE", "data", "info", "Test kết nối DB (chưa lưu)")

# MONITORING / ALERTS (8) — Module 8 P0-3 + P1-4 2026-05-19: NHNN TT09
# requires audit trail of alert configuration changes + incident
# acknowledgement + auto-fired/resolved transitions.
ALERT_RULE_CREATE = AuditEventDef("ALERT_RULE_CREATE", "admin", "info", "Tạo alert rule")
ALERT_RULE_UPDATE = AuditEventDef("ALERT_RULE_UPDATE", "admin", "info", "Cập nhật alert rule")
ALERT_RULE_DELETE = AuditEventDef("ALERT_RULE_DELETE", "admin", "warning", "Xoá alert rule")
ALERT_RULE_ENABLE = AuditEventDef("ALERT_RULE_ENABLE", "admin", "info", "Bật alert rule")
ALERT_RULE_DISABLE = AuditEventDef("ALERT_RULE_DISABLE", "admin", "warning", "Tắt alert rule")
ALERT_INCIDENT_ACKNOWLEDGE = AuditEventDef("ALERT_INCIDENT_ACKNOWLEDGE", "admin", "info", "Xác nhận incident")
ALERT_FIRED = AuditEventDef("ALERT_FIRED", "system", "warning", "Alert kích hoạt")
ALERT_RESOLVED = AuditEventDef("ALERT_RESOLVED", "system", "info", "Alert đã giải quyết")

# NOTIFICATIONS (5) — Module 9 P0-4 2026-05-19 (NHNN TT09 D-009).
# Preference change + telegram binding + pause + dispatch failure cần audit
# trail để admin trace ai thay đổi telegram_chat_id hay che giấu alert.
NOTIFICATION_PREFERENCE_UPDATE = AuditEventDef("NOTIFICATION_PREFERENCE_UPDATE", "data", "info", "Cập nhật cấu hình thông báo")
NOTIFICATION_TELEGRAM_VERIFY_REQUEST = AuditEventDef("NOTIFICATION_TELEGRAM_VERIFY_REQUEST", "data", "info", "Yêu cầu mã xác minh Telegram")
NOTIFICATION_TELEGRAM_VERIFY = AuditEventDef("NOTIFICATION_TELEGRAM_VERIFY", "data", "warning", "Xác minh tài khoản Telegram")
NOTIFICATION_PAUSE = AuditEventDef("NOTIFICATION_PAUSE", "data", "warning", "Tạm dừng nhận thông báo")
NOTIFICATION_DISPATCH_FAILED = AuditEventDef("NOTIFICATION_DISPATCH_FAILED", "system", "warning", "Gửi thông báo thất bại")

# RECONCILIATION (2) — I5 Ingest Reconciliation v1.1 (2026-05-19).
# UNMATCH/ERROR transitions must persist to audit_logs for NHNN TT09 trail
# (auditors review "did we ever fail reconciliation; if so, who was paged").
RECONCILIATION_UNMATCH = AuditEventDef("RECONCILIATION_UNMATCH", "data", "warning", "Đối soát phát hiện chênh lệch")
RECONCILIATION_ERROR = AuditEventDef("RECONCILIATION_ERROR", "system", "error", "Đối soát thất bại")

# READINESS (4) — M1a Source Readiness Check (mig 057).
# RC-3: timeout không retry → operator phải biết check nào fail.
READINESS_CHECK_CREATE = AuditEventDef("READINESS_CHECK_CREATE", "data", "info", "Tạo điều kiện bắt đầu")
READINESS_CHECK_UPDATE = AuditEventDef("READINESS_CHECK_UPDATE", "data", "info", "Cập nhật điều kiện bắt đầu")
READINESS_CHECK_DELETE = AuditEventDef("READINESS_CHECK_DELETE", "data", "warning", "Xoá điều kiện bắt đầu")
READINESS_TIMEOUT = AuditEventDef("READINESS_TIMEOUT", "data", "warning", "Hết hạn chờ nguồn sẵn sàng")

# SECURITY (4)
SECURITY_ACCESS_DENIED = AuditEventDef("SECURITY_ACCESS_DENIED", "security", "warning", "Từ chối truy cập")
SECURITY_RATE_LIMIT = AuditEventDef("SECURITY_RATE_LIMIT", "security", "warning", "Vượt rate limit")
SECURITY_MASK_BYPASS_ATTEMPT = AuditEventDef("SECURITY_MASK_BYPASS_ATTEMPT", "security", "critical", "Cố tình bypass masking")
SECURITY_SUSPICIOUS_QUERY = AuditEventDef("SECURITY_SUSPICIOUS_QUERY", "security", "warning", "Truy vấn đáng ngờ")


ALL_EVENTS: list[AuditEventDef] = [
    AUTH_LOGIN, AUTH_LOGIN_FAILED, AUTH_LOGOUT, AUTH_TOKEN_REFRESH,
    AUTH_PASSWORD_CHANGE, AUTH_PASSWORD_RESET,
    AUTH_LDAP_LOGIN, AUTH_LDAP_LOGIN_FAILED,
    DATA_CREATE, DATA_UPDATE, DATA_DELETE, DATA_EXPORT, DATA_IMPORT,
    PIPELINE_RUN_START, PIPELINE_RUN_END,
    BATCH_DRIFT_DETECTED, BATCH_DRIFT_AUTO_APPLIED, BATCH_DRIFT_BLOCKED,
    BATCH_DRIFT_VERSION_BUMPED,
    QUERY_EXECUTE, QUERY_EXECUTE_FAILED, QUERY_EXECUTE_UNSAFE_NO_LIMIT, QUERY_EXPORT_RESULT,
    ADMIN_USER_CREATE, ADMIN_USER_UPDATE, ADMIN_USER_DELETE,
    ADMIN_USER_ROLE_CHANGE, ADMIN_USER_RESET_PASSWORD,
    ADMIN_PERMISSION_GRANT, ADMIN_PERMISSION_REVOKE,
    ADMIN_SETTINGS_UPDATE, ADMIN_MATRIX_UPDATE,
    PIPELINE_CREATE, PIPELINE_UPDATE, PIPELINE_DELETE,
    PIPELINE_CONFIG_RESTORE, PIPELINE_FRESHNESS_POLICY,
    PIPELINE_BACKFILL_CREATE, PIPELINE_BACKFILL_PAUSE,
    PIPELINE_BACKFILL_RESUME, PIPELINE_BACKFILL_CANCEL,
    PIPELINE_TRIGGER, PIPELINE_RUN_CANCEL,
    PIPELINE_RUN_PARTIAL_SUCCESS, PIPELINE_RUN_RETRY_FAILED_TABLES,
    CONNECTION_CREATE, CONNECTION_UPDATE, CONNECTION_DELETE,
    CONNECTION_TEST, CONNECTION_TEST_INLINE,
    ALERT_RULE_CREATE, ALERT_RULE_UPDATE, ALERT_RULE_DELETE,
    ALERT_RULE_ENABLE, ALERT_RULE_DISABLE,
    ALERT_INCIDENT_ACKNOWLEDGE, ALERT_FIRED, ALERT_RESOLVED,
    NOTIFICATION_PREFERENCE_UPDATE, NOTIFICATION_TELEGRAM_VERIFY_REQUEST,
    NOTIFICATION_TELEGRAM_VERIFY, NOTIFICATION_PAUSE,
    NOTIFICATION_DISPATCH_FAILED,
    RECONCILIATION_UNMATCH, RECONCILIATION_ERROR,
    READINESS_CHECK_CREATE, READINESS_CHECK_UPDATE, READINESS_CHECK_DELETE,
    READINESS_TIMEOUT,
    SYSTEM_STARTUP, SYSTEM_SHUTDOWN, SYSTEM_ERROR,
    CATALOG_NEW_TABLES_DETECTED, CATALOG_SCHEMA_CHANGED,
    SECURITY_ACCESS_DENIED, SECURITY_RATE_LIMIT,
    SECURITY_MASK_BYPASS_ATTEMPT, SECURITY_SUSPICIOUS_QUERY,
]

EVENT_LOOKUP: dict[str, AuditEventDef] = {e.event_type: e for e in ALL_EVENTS}
