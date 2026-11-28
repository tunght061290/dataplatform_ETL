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
TRANSFORM_RUN = AuditEventDef("TRANSFORM_RUN", "data", "info", "Chạy transform")
# [Module5 P0-4 / 2026-05-19] NHNN TT09 compliance — DDL-like ops (model
# create/update/delete + schedule) must persist to audit_logs.
TRANSFORM_CREATE = AuditEventDef("TRANSFORM_CREATE", "data", "info", "Tạo transform model")
TRANSFORM_UPDATE = AuditEventDef("TRANSFORM_UPDATE", "data", "info", "Cập nhật transform model")
TRANSFORM_DELETE = AuditEventDef("TRANSFORM_DELETE", "data", "warning", "Xoá transform model")
TRANSFORM_SCHEDULE = AuditEventDef("TRANSFORM_SCHEDULE", "data", "info", "Đổi lịch chạy transform")
# 3-tier scheduling M0 (mig 056) — constants reserved for M1 user-driven
# actions. Auto-classification runs on every model save but does NOT emit
# audit events (too noisy). Only fire when user clicks Switch / Keep cron
# from the inline hint banner — wired up in M1.
TRANSFORM_TIER_CLASSIFIED = AuditEventDef("TRANSFORM_TIER_CLASSIFIED", "data", "info", "Phân loại tier transform")
TRANSFORM_TIER_MIGRATE = AuditEventDef("TRANSFORM_TIER_MIGRATE", "data", "info", "Chuyển transform sang tự động (cascade)")
TRANSFORM_TIER_KEEP_CRON_INTENT = AuditEventDef("TRANSFORM_TIER_KEEP_CRON_INTENT", "data", "info", "Giữ cron transform có chủ đích")
TRANSFORM_PUBLICATION_RECONCILED = AuditEventDef("TRANSFORM_PUBLICATION_RECONCILED", "data", "warning", "Đối soát xuất bản transform chưa rõ kết quả")

# CDC pipeline (12) — M2.1 D-121 + M2.6 destroy/redeploy + M2.7 drift + M4 reset/auto-restart
CDC_PIPELINE_CREATE = AuditEventDef("CDC_PIPELINE_CREATE", "data", "info", "Tạo CDC pipeline")
CDC_PIPELINE_PAUSE = AuditEventDef("CDC_PIPELINE_PAUSE", "data", "warning", "Tạm dừng CDC pipeline")
CDC_PIPELINE_RESUME = AuditEventDef("CDC_PIPELINE_RESUME", "data", "info", "Tiếp tục CDC pipeline")
CDC_PIPELINE_DELETE = AuditEventDef("CDC_PIPELINE_DELETE", "data", "warning", "Xoá CDC pipeline")
CDC_PIPELINE_REDEPLOY = AuditEventDef("CDC_PIPELINE_REDEPLOY", "data", "info", "Triển khai lại CDC pipeline")
CDC_PIPELINE_RESET_RESYNC = AuditEventDef("CDC_PIPELINE_RESET_RESYNC", "data", "warning", "Reset & resync CDC pipeline")
CDC_PIPELINE_AUTO_RESTART = AuditEventDef("CDC_PIPELINE_AUTO_RESTART", "data", "warning", "Tự khởi động lại CDC pipeline")
CDC_METRICS_POLL = AuditEventDef("CDC_METRICS_POLL", "system", "info", "Poll CDC metrics")
# Accepting that a table is deliberately changes-only is a decision about
# data completeness, so it has to be traceable to a person and a reason.
CDC_BACKFILL_WAIVED = AuditEventDef(
    "CDC_BACKFILL_WAIVED", "data", "warning",
    "Chấp nhận bảng CDC chỉ nhận thay đổi mới"
)
# Long-running CDC operations (Alembic 124/126). Requested by a person,
# executed by the worker; each outcome is recorded against the requester.
CDC_OPERATION_REQUESTED = AuditEventDef(
    "CDC_OPERATION_REQUESTED", "data", "warning",
    "Yêu cầu thao tác CDC (thêm bảng / chia lại slot)"
)
CDC_OPERATION_COMPLETED = AuditEventDef(
    "CDC_OPERATION_COMPLETED", "data", "info", "Thao tác CDC hoàn tất"
)
CDC_OPERATION_FAILED = AuditEventDef(
    "CDC_OPERATION_FAILED", "data", "error", "Thao tác CDC dừng vì lỗi"
)
CDC_OPERATION_ROLLED_BACK = AuditEventDef(
    "CDC_OPERATION_ROLLED_BACK", "data", "warning", "Hoàn tác thao tác CDC"
)
CDC_DRIFT_DETECTED = AuditEventDef("CDC_DRIFT_DETECTED", "data", "warning", "Phát hiện thay đổi schema nguồn")
CDC_DRIFT_APPROVED = AuditEventDef("CDC_DRIFT_APPROVED", "data", "info", "Duyệt schema drift")
CDC_DRIFT_REJECTED = AuditEventDef("CDC_DRIFT_REJECTED", "data", "warning", "Từ chối schema drift")
CDC_DRIFT_IGNORED = AuditEventDef("CDC_DRIFT_IGNORED", "data", "info", "Bỏ qua schema drift")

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
# 2026-05-26: om_table_sweeper reverse-direction reconcile — emitted when
# the sweeper soft-deletes an OM table because the underlying SR/Iceberg
# table no longer exists. Banking audit trail requirement: every catalog
# entity removal must have a who/why row even if "who" is the sweeper.
OM_TABLE_AUTO_SOFT_DELETED = AuditEventDef(
    "OM_TABLE_AUTO_SOFT_DELETED", "system", "warning",
    "Tự động soft-delete bảng OM do bảng SR/Iceberg đã bị xoá",
)
# 2026-07-29: chiều ngược lại — bảng SR/Iceberg xuất hiện trở lại sau khi đã
# bị reverse-delete. Sweeper restore entity cũ (giữ nguyên id → lineage/tag/
# owner còn nguyên) thay vì tạo mới. Cần audit row đối xứng với soft-delete.
OM_TABLE_AUTO_RESTORED = AuditEventDef(
    "OM_TABLE_AUTO_RESTORED", "system", "info",
    "Tự động khôi phục bảng OM do bảng SR/Iceberg xuất hiện trở lại",
)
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

# GOVERNANCE (17) — Gap fix 2026-05-17: cover Catalog/Glossary/DQ/Pipeline ops
ASSET_DESCRIPTION_CHANGE = AuditEventDef("ASSET_DESCRIPTION_CHANGE", "data", "info", "Cập nhật mô tả asset")
ASSET_TIER_CHANGE = AuditEventDef("ASSET_TIER_CHANGE", "data", "warning", "Đổi tier asset")
ASSET_OWNER_CHANGE = AuditEventDef("ASSET_OWNER_CHANGE", "data", "warning", "Đổi owner asset")
COLUMN_TAG_ADD = AuditEventDef("COLUMN_TAG_ADD", "data", "info", "Gắn tag cho cột")
COLUMN_TAG_REMOVE = AuditEventDef("COLUMN_TAG_REMOVE", "data", "warning", "Gỡ tag khỏi cột")
GLOSSARY_CREATE = AuditEventDef("GLOSSARY_CREATE", "data", "info", "Tạo glossary term")
GLOSSARY_UPDATE = AuditEventDef("GLOSSARY_UPDATE", "data", "info", "Cập nhật glossary term")
GLOSSARY_DELETE = AuditEventDef("GLOSSARY_DELETE", "data", "warning", "Xoá glossary term")
GLOSSARY_STATUS_CHANGE = AuditEventDef("GLOSSARY_STATUS_CHANGE", "data", "info", "Đổi trạng thái glossary term")
GLOSSARY_MOVE = AuditEventDef("GLOSSARY_MOVE", "data", "info", "Di chuyển glossary term sang parent khác")
DOMAIN_CREATE = AuditEventDef("DOMAIN_CREATE", "data", "info", "Tạo business domain")
DOMAIN_UPDATE = AuditEventDef("DOMAIN_UPDATE", "data", "info", "Cập nhật business domain")
DOMAIN_DELETE = AuditEventDef("DOMAIN_DELETE", "data", "warning", "Xoá business domain")
# Metadata governance workflow (Data Gov — vòng đời chuẩn hoá metadata)
METADATA_WORKFLOW_CREATED = AuditEventDef("METADATA_WORKFLOW_CREATED", "data", "info", "Khởi tạo workflow chuẩn hoá metadata")
METADATA_WORKFLOW_TRANSITION = AuditEventDef("METADATA_WORKFLOW_TRANSITION", "data", "info", "Chuyển trạng thái workflow metadata")
METADATA_ACCESS_REQUESTED = AuditEventDef("METADATA_ACCESS_REQUESTED", "security", "info", "Yêu cầu cấp quyền truy cập metadata")
METADATA_ACCESS_GRANTED = AuditEventDef("METADATA_ACCESS_GRANTED", "security", "warning", "Cấp quyền truy cập metadata (ABAC)")
METADATA_ACCESS_REJECTED = AuditEventDef("METADATA_ACCESS_REJECTED", "security", "info", "Từ chối yêu cầu cấp quyền metadata")
METADATA_ACCESS_REVOKED = AuditEventDef("METADATA_ACCESS_REVOKED", "security", "warning", "Thu hồi quyền truy cập metadata")
DQ_RULE_CREATE = AuditEventDef("DQ_RULE_CREATE", "data", "info", "Tạo DQ rule")
DQ_RULE_UPDATE = AuditEventDef("DQ_RULE_UPDATE", "data", "info", "Cập nhật DQ rule")
DQ_RULE_DELETE = AuditEventDef("DQ_RULE_DELETE", "data", "warning", "Xoá DQ rule")
DQ_RULE_TOGGLE = AuditEventDef("DQ_RULE_TOGGLE", "data", "info", "Bật/tắt DQ rule")
DQ_RULE_RUN = AuditEventDef("DQ_RULE_RUN", "data", "info", "Chạy DQ rule")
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

# APPROVAL / MAKER-CHECKER (4) — Wave A 2026-05-25 (NHNN TT09 Điều 17).
# 4-eyes principle: every privileged metadata change must record proposer +
# approver as separate identities. Self-override is allowed in Enhanced Soft
# mode (env STRICT_4EYES_ENFORCEMENT=False) but tagged with severity=warning
# + event_metadata.self_approved=True + event_metadata.override_reason so
# compliance reports can grep `WHERE event_metadata->>'self_approved'='true'`
# for the auditor. resource_type/resource_id = the entity under approval
# (glossary_term / table_description / asset_owner / classification_tag);
# event_metadata.diff = {before, after}; event_metadata.workflow_task_id =
# OM Flowable task UUID for cross-reference.
APPROVAL_REQUEST_CREATED = AuditEventDef("APPROVAL_REQUEST_CREATED", "data", "info", "Tạo đề xuất chờ duyệt")
APPROVAL_APPROVED = AuditEventDef("APPROVAL_APPROVED", "data", "info", "Duyệt đề xuất")
APPROVAL_REJECTED = AuditEventDef("APPROVAL_REJECTED", "data", "warning", "Từ chối đề xuất")
APPROVAL_SELF_OVERRIDE = AuditEventDef("APPROVAL_SELF_OVERRIDE", "data", "warning", "Tự duyệt đề xuất (Admin Override)")
# Maker-checker mở rộng 2026-06-12 — maker rút yêu cầu + đổi cấu hình gate.
APPROVAL_CANCELLED = AuditEventDef("APPROVAL_CANCELLED", "data", "info", "Người đề xuất rút yêu cầu")
APPROVAL_GATE_CHANGED = AuditEventDef("APPROVAL_GATE_CHANGED", "admin", "warning", "Đổi chính sách kiểm soát thay đổi")

# NAMED JOBS (6) — M2 3-tier scheduling Tier 3 (mig 058).
# Admin-curated reusable model bundles. CRUD + trigger + run lifecycle.
NAMED_JOB_CREATE = AuditEventDef("NAMED_JOB_CREATE", "admin", "info", "Tạo tác vụ định danh")
NAMED_JOB_UPDATE = AuditEventDef("NAMED_JOB_UPDATE", "admin", "info", "Cập nhật tác vụ định danh")
NAMED_JOB_DELETE = AuditEventDef("NAMED_JOB_DELETE", "admin", "warning", "Xoá tác vụ định danh")
NAMED_JOB_TRIGGER = AuditEventDef("NAMED_JOB_TRIGGER", "admin", "info", "Trigger tác vụ định danh")
NAMED_JOB_RUN_START = AuditEventDef("NAMED_JOB_RUN_START", "data", "info", "Bắt đầu chạy tác vụ định danh")
NAMED_JOB_RUN_END = AuditEventDef("NAMED_JOB_RUN_END", "data", "info", "Kết thúc tác vụ định danh")

# TRANSFORM SUBJECTS (5) — mig 059 (Chuyên đề). Admin CRUD + per-model
# assign + bulk re-tag. Push sang OpenMetadata Domain là best-effort, KHÔNG
# audit (system event, log structlog là đủ).
TRANSFORM_SUBJECT_CREATE = AuditEventDef("TRANSFORM_SUBJECT_CREATE", "admin", "info", "Tạo chuyên đề")
TRANSFORM_SUBJECT_UPDATE = AuditEventDef("TRANSFORM_SUBJECT_UPDATE", "admin", "info", "Cập nhật chuyên đề")
TRANSFORM_SUBJECT_DELETE = AuditEventDef("TRANSFORM_SUBJECT_DELETE", "admin", "warning", "Xoá chuyên đề")
TRANSFORM_MODEL_SUBJECT_ASSIGN = AuditEventDef("TRANSFORM_MODEL_SUBJECT_ASSIGN", "data", "info", "Gán chuyên đề cho model")
TRANSFORM_MODEL_SUBJECT_BULK_ASSIGN = AuditEventDef("TRANSFORM_MODEL_SUBJECT_BULK_ASSIGN", "data", "info", "Gán chuyên đề hàng loạt")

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

# ABAC Wave 1 (Proposal 001 v2)
ORG_CREATED = AuditEventDef("ORG_CREATED", "admin", "info", "Tạo tổ chức")
ORG_UPDATED = AuditEventDef("ORG_UPDATED", "admin", "info", "Cập nhật tổ chức")
ORG_MOVED = AuditEventDef("ORG_MOVED", "admin", "warning", "Di chuyển tổ chức")
ORG_DELETED = AuditEventDef("ORG_DELETED", "admin", "warning", "Xoá tổ chức")
USER_ORG_ASSIGNED = AuditEventDef("USER_ORG_ASSIGNED", "admin", "info", "Gán user vào tổ chức")
USER_MANAGER_ASSIGNED = AuditEventDef("USER_MANAGER_ASSIGNED", "admin", "info", "Gán quản lý cho user")

# ABAC Wave 2 (Proposal 001 v2)
PERSONA_APPLIED = AuditEventDef("PERSONA_APPLIED", "admin", "warning", "Gán persona cho user")
PERSONA_REVOKED = AuditEventDef("PERSONA_REVOKED", "admin", "warning", "Thu hồi persona của user")
POLICY_TEMPLATE_SYNCED = AuditEventDef("POLICY_TEMPLATE_SYNCED", "admin", "info", "Đồng bộ persona template bundle")

# Governance Metadata Propagation Wave 1 (Proposal 003) — W4 auto-apply
# mask when admin tags a column with PII_VN.{CCCD,Phone,Email,BankAccount}.
POLICY_MASK_AUTO_APPLIED = AuditEventDef("POLICY_MASK_AUTO_APPLIED", "admin", "info", "Tự áp mask theo tag PII")


ALL_EVENTS: list[AuditEventDef] = [
    AUTH_LOGIN, AUTH_LOGIN_FAILED, AUTH_LOGOUT, AUTH_TOKEN_REFRESH,
    AUTH_PASSWORD_CHANGE, AUTH_PASSWORD_RESET,
    AUTH_LDAP_LOGIN, AUTH_LDAP_LOGIN_FAILED,
    DATA_CREATE, DATA_UPDATE, DATA_DELETE, DATA_EXPORT, DATA_IMPORT,
    PIPELINE_RUN_START, PIPELINE_RUN_END,
    TRANSFORM_RUN, TRANSFORM_CREATE, TRANSFORM_UPDATE, TRANSFORM_DELETE, TRANSFORM_SCHEDULE,
    TRANSFORM_TIER_CLASSIFIED, TRANSFORM_TIER_MIGRATE, TRANSFORM_TIER_KEEP_CRON_INTENT,
    TRANSFORM_PUBLICATION_RECONCILED,
    CDC_PIPELINE_CREATE, CDC_PIPELINE_PAUSE, CDC_PIPELINE_RESUME,
    CDC_PIPELINE_DELETE, CDC_PIPELINE_REDEPLOY,
    CDC_PIPELINE_RESET_RESYNC, CDC_PIPELINE_AUTO_RESTART,
    CDC_METRICS_POLL,
    CDC_OPERATION_REQUESTED, CDC_OPERATION_COMPLETED, CDC_OPERATION_FAILED,
    CDC_OPERATION_ROLLED_BACK,
    CDC_DRIFT_DETECTED, CDC_DRIFT_APPROVED, CDC_DRIFT_REJECTED, CDC_DRIFT_IGNORED,
    BATCH_DRIFT_DETECTED, BATCH_DRIFT_AUTO_APPLIED, BATCH_DRIFT_BLOCKED,
    BATCH_DRIFT_VERSION_BUMPED,
    QUERY_EXECUTE, QUERY_EXECUTE_FAILED, QUERY_EXECUTE_UNSAFE_NO_LIMIT, QUERY_EXPORT_RESULT,
    ADMIN_USER_CREATE, ADMIN_USER_UPDATE, ADMIN_USER_DELETE,
    ADMIN_USER_ROLE_CHANGE, ADMIN_USER_RESET_PASSWORD,
    ADMIN_PERMISSION_GRANT, ADMIN_PERMISSION_REVOKE,
    ADMIN_SETTINGS_UPDATE, ADMIN_MATRIX_UPDATE,
    ASSET_DESCRIPTION_CHANGE, ASSET_TIER_CHANGE, ASSET_OWNER_CHANGE,
    COLUMN_TAG_ADD, COLUMN_TAG_REMOVE,
    GLOSSARY_CREATE, GLOSSARY_UPDATE, GLOSSARY_DELETE, GLOSSARY_STATUS_CHANGE, GLOSSARY_MOVE,
    DOMAIN_CREATE, DOMAIN_UPDATE, DOMAIN_DELETE,
    METADATA_WORKFLOW_CREATED, METADATA_WORKFLOW_TRANSITION,
    METADATA_ACCESS_REQUESTED, METADATA_ACCESS_GRANTED,
    METADATA_ACCESS_REJECTED, METADATA_ACCESS_REVOKED,
    DQ_RULE_CREATE, DQ_RULE_UPDATE, DQ_RULE_DELETE, DQ_RULE_TOGGLE, DQ_RULE_RUN,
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
    APPROVAL_REQUEST_CREATED, APPROVAL_APPROVED, APPROVAL_REJECTED, APPROVAL_SELF_OVERRIDE,
    APPROVAL_CANCELLED, APPROVAL_GATE_CHANGED,
    READINESS_CHECK_CREATE, READINESS_CHECK_UPDATE, READINESS_CHECK_DELETE,
    READINESS_TIMEOUT,
    NAMED_JOB_CREATE, NAMED_JOB_UPDATE, NAMED_JOB_DELETE,
    NAMED_JOB_TRIGGER, NAMED_JOB_RUN_START, NAMED_JOB_RUN_END,
    TRANSFORM_SUBJECT_CREATE, TRANSFORM_SUBJECT_UPDATE, TRANSFORM_SUBJECT_DELETE,
    TRANSFORM_MODEL_SUBJECT_ASSIGN, TRANSFORM_MODEL_SUBJECT_BULK_ASSIGN,
    SYSTEM_STARTUP, SYSTEM_SHUTDOWN, SYSTEM_ERROR,
    OM_TABLE_AUTO_SOFT_DELETED, OM_TABLE_AUTO_RESTORED,
    CATALOG_NEW_TABLES_DETECTED, CATALOG_SCHEMA_CHANGED,
    SECURITY_ACCESS_DENIED, SECURITY_RATE_LIMIT,
    SECURITY_MASK_BYPASS_ATTEMPT, SECURITY_SUSPICIOUS_QUERY,
    ORG_CREATED, ORG_UPDATED, ORG_MOVED, ORG_DELETED,
    USER_ORG_ASSIGNED, USER_MANAGER_ASSIGNED,
    PERSONA_APPLIED, PERSONA_REVOKED, POLICY_TEMPLATE_SYNCED,
    POLICY_MASK_AUTO_APPLIED,
]

EVENT_LOOKUP: dict[str, AuditEventDef] = {e.event_type: e for e in ALL_EVENTS}
