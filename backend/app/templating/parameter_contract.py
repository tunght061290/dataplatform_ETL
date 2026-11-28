"""Shared runtime parameter contract for API, saved defaults and SQL literals."""
from copy import deepcopy
import math
import re

_KEY = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,127}$")
_UNSAFE_KEYS = {"__proto__", "prototype", "constructor"}


def validate_params(params):
    if params is None:
        return None
    if not isinstance(params, dict):
        raise ValueError("Tham số phải là một JSON object.")
    for key, value in params.items():
        if not isinstance(key, str) or not _KEY.fullmatch(key) or key in _UNSAFE_KEYS:
            raise ValueError(f"Tên tham số không hợp lệ: {key!r}.")
        items = value if isinstance(value, list) else [value]
        for item in items:
            if item is None or isinstance(item, (str, bool)):
                continue
            if isinstance(item, int) and abs(item) <= 9007199254740991:
                continue
            if isinstance(item, float) and math.isfinite(item) and (
                not item.is_integer() or abs(item) <= 9007199254740991
            ):
                continue
            raise ValueError(
                f"Tham số '{key}' chỉ nhận chuỗi, số hữu hạn, boolean, null hoặc danh sách phẳng. "
                "Số nguyên lớn cần dùng biến kiểu number lưu bằng chuỗi để giữ độ chính xác."
            )
    return deepcopy(params)
