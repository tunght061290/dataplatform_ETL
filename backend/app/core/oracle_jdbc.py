"""Fallback Oracle JDBC THIN (kiểu DBeaver) — dùng khi Instant Client 19 / python-
oracledb thin KHÔNG nối được nguồn Oracle quá cũ.

Cơ chế: với mỗi thao tác (test / list_schemas / list_tables / list_columns), spawn
subprocess `app.scripts.oracle_jdbc_op` (1 JVM tạm) lần lượt cho từng jar ojdbc
tìm thấy trong `ORACLE_JDBC_DIR` (mặc định /opt/oracle/jdbc) — modern jar trước.
Trả kết quả của jar ĐẦU TIÊN nối được. Nếu lỗi KHÔNG phải do version (sai
password/service) → dừng ngay, không thử jar khác.

Tại sao JDBC thin: pure-Java, KHÔNG dùng OCI → KHÔNG bao giờ ORA-28547; ojdbc8
nối 11.x→23ai. Muốn phủ 10g/9i: thả thêm ojdbc6/ojdbc7/ojdbc14 vào ORACLE_JDBC_DIR
(giống thêm driver trong DBeaver Driver Manager) — code tự nhận.

Vì sao subprocess (không nhúng JVM vào uvicorn): JPype start JVM 1 lần/process và
giữ JVM sống → 6 worker uvicorn sẽ ôm 6 JVM. Subprocess tạm thì JVM thoát ngay
sau mỗi thao tác (test/introspect không phải hot-path).
"""
from __future__ import annotations

import asyncio
import glob
import json
import os
import re
import sys

import structlog

logger = structlog.get_logger(__name__)


# Redact tham số chứa password trong stderr / output trước khi log. JDBC props
# dict được truyền qua stdin JSON, KHÔNG xuất hiện trong argv, nhưng một số
# driver/JVM exception echo lại properties hoặc traceback có thể chứa password
# (vd jaydebeapi.connect args, JSON payload echo) → ta vẫn sanitize defense-in-depth.
_PASSWORD_PATTERNS = (
    re.compile(r'("password"\s*:\s*)"[^"]*"', re.IGNORECASE),  # JSON "password":"…"
    re.compile(r"(\bpassword\s*=\s*)\S+", re.IGNORECASE),      # password=… (URL/prop)
    re.compile(r"('password'\s*:\s*)'[^']*'", re.IGNORECASE),  # Python dict repr
)


def _sanitize(text: str) -> str:
    for pat in _PASSWORD_PATTERNS:
        text = pat.sub(r"\1***", text)
    return text

# Thư mục chứa jar ojdbc (Dockerfile tải sẵn ojdbc8; vendor thêm jar cũ nếu cần).
JDBC_DIR = os.getenv("ORACLE_JDBC_DIR", "/opt/oracle/jdbc")

# Các mã lỗi cho thấy client/driver KHÔNG TƯƠNG THÍCH PHIÊN BẢN server (đáng để
# fallback sang JDBC, hoặc thử jar ojdbc khác). KHÔNG gồm lỗi auth/service.
_VERSION_MARKERS = (
    "DPY-3010",   # python-oracledb thin: server version unsupported (<12.1)
    "ORA-28547",  # OCI/IC: Oracle Net admin error (client quá mới so với server)
    "ORA-03134",  # connections to this server version no longer supported
    "ORA-24960",  # attribute too large / old proto edge
    "ORA-12537",  # TNS connection closed (redirect/version edge)
    "ORA-28040",  # no matching authentication protocol (server quá cũ)
)


def is_version_incompatible(err: str | None) -> bool:
    """True nếu lỗi do client KHÔNG hỗ trợ phiên bản server (nên fallback JDBC)."""
    e = err or ""
    return any(m in e for m in _VERSION_MARKERS)


def _candidate_jars() -> list[str]:
    """ojdbc jar trong JDBC_DIR, modern trước (phủ rộng nhất), jar cũ sau."""
    jars = glob.glob(os.path.join(JDBC_DIR, "*.jar"))

    def rank(path: str) -> int:
        n = os.path.basename(path).lower()
        for i, key in enumerate(
            ["ojdbc11", "ojdbc10", "ojdbc8", "ojdbc7", "ojdbc6", "ojdbc14"]
        ):
            if key in n:
                return i
        return 99

    return sorted(jars, key=rank)


async def jdbc_oracle_op(op: str, cfg: dict, timeout: int = 25) -> dict:
    """Chạy `op` qua JDBC thin, thử lần lượt các jar ojdbc. Trả dict kết quả
    (đã +'driver'). Raise RuntimeError nếu mọi jar thất bại.

    cfg: {host, port, service, user, password, schema?, table?, timeout?}
    """
    jars = _candidate_jars()
    if not jars:
        raise RuntimeError(
            f"Không tìm thấy ojdbc jar trong {JDBC_DIR} — cần build image có ojdbc8 "
            f"(Dockerfile.dev) hoặc vendor jar vào thư mục này."
        )

    last_err: str | None = None
    for jar in jars:
        payload = json.dumps({"op": op, "cfg": cfg, "jar": jar})
        try:
            proc = await asyncio.create_subprocess_exec(
                sys.executable,
                "-m",
                "app.scripts.oracle_jdbc_op",
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
        except Exception as e:  # noqa: BLE001
            raise RuntimeError(f"Không spawn được JDBC subprocess: {e}") from e

        try:
            out, err = await asyncio.wait_for(
                proc.communicate(payload.encode()), timeout=timeout
            )
        except asyncio.TimeoutError:
            proc.kill()
            await proc.wait()
            last_err = f"timeout ({timeout}s) với {os.path.basename(jar)}"
            logger.warning("oracle_jdbc_timeout", jar=os.path.basename(jar))
            continue

        stdout = out.decode(errors="replace").strip()
        try:
            res = json.loads(stdout.splitlines()[-1]) if stdout else {}
        except Exception:  # noqa: BLE001
            last_err = _sanitize((err.decode(errors="replace") or stdout)[:400])
            logger.warning(
                "oracle_jdbc_bad_output", jar=os.path.basename(jar), err=last_err[:200]
            )
            continue

        if res.get("ok"):
            res["driver"] = os.path.basename(jar)
            logger.info("oracle_jdbc_ok", op=op, driver=res["driver"])
            return res

        last_err = _sanitize(res.get("error") or "JDBC op thất bại")
        # Lỗi KHÔNG phải do version (sai pass/service/quyền) → vô ích khi đổi jar.
        if not is_version_incompatible(last_err):
            logger.info("oracle_jdbc_non_version_error", err=last_err[:200])
            break
        logger.info(
            "oracle_jdbc_version_retry",
            jar=os.path.basename(jar),
            err=last_err[:160],
        )

    raise RuntimeError(last_err or "JDBC fallback thất bại với mọi ojdbc jar")
