"""Pipeline module exceptions — M1a Source Readiness.

Tuân thủ rule #9 CLAUDE.md: service/repository chỉ raise custom exception,
KHÔNG raise HTTPException. Subclass `ValidationException` để global handler
gắn status_code=422 + error_code chuẩn.
"""
from __future__ import annotations

from app.core.exceptions import ValidationException


class InvalidReadinessSqlError(ValidationException):
    """`check_sql` không hợp lệ: DDL/DML/multi-statement hoặc parse fail.

    Raised bởi `readiness_sql_validator.validate_readiness_sql` ở cả 2
    điểm: save (POST/PATCH endpoint) và validate-only probe endpoint.
    """

    error_code = "invalid_readiness_sql"
