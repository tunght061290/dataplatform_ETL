"""Audit module exceptions."""
from app.core.exceptions import AppException, NotFoundException


class AuditError(AppException):
    status_code = 500
    error_code = "audit_error"


class AuditLogNotFound(NotFoundException):
    error_code = "audit_log_not_found"


class UnknownEventType(AppException):
    status_code = 422
    error_code = "audit_unknown_event_type"
