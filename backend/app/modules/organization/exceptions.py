"""Organization module exceptions."""
from app.core.exceptions import AppException, NotFoundException


class OrgNotFoundException(NotFoundException):
    error_code = "org_not_found"


class OrgCodeConflict(AppException):
    status_code = 409
    error_code = "org_code_conflict"


class CircularOrgException(AppException):
    status_code = 422
    error_code = "org_circular_reference"


class OrgHasChildrenException(AppException):
    status_code = 409
    error_code = "org_has_children"


class OrgHasUsersException(AppException):
    status_code = 409
    error_code = "org_has_users"


class InvalidOrgTypeException(AppException):
    status_code = 422
    error_code = "org_invalid_type"
