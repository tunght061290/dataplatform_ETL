"""Bật python-oracledb THICK mode (Oracle Instant Client) khi cần.

Oracle cũ (≤11g, vd PIMA 11.2.0.4) KHÔNG connect được bằng THIN mode
(`DPY-3010: connections to this database server version are not supported`).
THICK mode + Instant Client 19 (cài trong Dockerfile, register qua ldconfig)
hỗ trợ Oracle 11.2 → 23c — phủ cả nguồn cũ lẫn mới.

Idempotent (1 lần/process) + fail-safe: nếu Instant Client thiếu → log warning
và GIỮ thin mode (nguồn ≥12.1 vẫn chạy bình thường). Gọi `ensure_thick_mode()`
TRƯỚC `oracledb.connect()` đầu tiên ở mỗi process dùng oracledb (api/worker/
dagster đều là process riêng).
"""
from __future__ import annotations

import threading

import structlog

logger = structlog.get_logger(__name__)

_lock = threading.Lock()
_initialized = False
_thick = False


def ensure_thick_mode() -> bool:
    """Init oracledb thick mode 1 lần/process. Trả True nếu đang thick."""
    global _initialized, _thick
    if _initialized:
        return _thick
    with _lock:
        if _initialized:
            return _thick
        try:
            import oracledb

            oracledb.init_oracle_client()  # libs tìm qua ldconfig (/etc/ld.so.conf.d)
            _thick = True
            logger.info("oracle_thick_mode_enabled")
        except Exception as e:  # noqa: BLE001
            _thick = False
            logger.warning("oracle_thick_mode_unavailable", error=str(e)[:200])
        _initialized = True
        return _thick
