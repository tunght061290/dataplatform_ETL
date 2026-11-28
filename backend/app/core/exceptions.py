"""Application-level exceptions — global handler chuyển thành HTTP response.

QUY TẮC: Service/Repository chỉ raise các exception ở đây.
KHÔNG raise HTTPException trực tiếp.
"""
from typing import Any


class AppException(Exception):
    """Base exception cho mọi lỗi business logic."""

    status_code: int = 500
    error_code: str = "internal_error"

    def __init__(self, message: str, detail: dict[str, Any] | None = None):
        self.message = message
        self.detail = detail or {}
        super().__init__(message)


class NotFoundException(AppException):
    status_code = 404
    error_code = "not_found"


class ForbiddenException(AppException):
    status_code = 403
    error_code = "forbidden"


class UnauthorizedException(AppException):
    status_code = 401
    error_code = "unauthorized"


class ValidationException(AppException):
    status_code = 422
    error_code = "validation_error"


class ConflictException(AppException):
    status_code = 409
    error_code = "conflict"


class ServiceUnavailableException(AppException):
    status_code = 503
    error_code = "service_unavailable"


class RateLimitException(AppException):
    status_code = 429
    error_code = "rate_limit_exceeded"
