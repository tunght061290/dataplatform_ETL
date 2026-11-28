"""Kết nối Oracle qua JDBC THIN driver (pure Java — giống DBeaver / SQL Developer)
trong một subprocess JVM TẠM.

Dùng làm FALLBACK khi nguồn Oracle quá cũ mà:
  - python-oracledb THIN chặn cứng  → DPY-3010 (server < 12.1)
  - python-oracledb THICK + Instant Client 19 → ORA-28547 (IC19 sàn 11.2.0.4)

JDBC thin KHÔNG dùng Oracle Instant Client (OCI) nên KHÔNG bao giờ phát sinh
ORA-28547, và ojdbc8 nối được Oracle 11.x → 23ai. Mỗi lần gọi = 1 JVM mới với
ĐÚNG 1 jar ojdbc (tránh xung đột class `oracle.jdbc.OracleDriver` khi nhiều
ojdbc cùng classpath) → orchestrator (app/core/oracle_jdbc.py) thử lần lượt các
jar trong /opt/oracle/jdbc, modern trước.

Giao thức: đọc 1 JSON từ stdin {op, cfg, jar}; in 1 JSON ra stdout:
  {"ok": true,  "version"/"schemas"/"tables"/"columns": ...}
  {"ok": false, "error": "<thông điệp>"}

op hỗ trợ: test | list_schemas | list_tables | list_columns
cfg: {host, port, service, user, password, schema?, table?, timeout?}

LƯU Ý: file này KHÔNG import app config / DB — chạy độc lập để JVM nhẹ và nhanh
thoát. Không raise ra ngoài (luôn in JSON + exit 0) để parent parse ổn định.
"""
from __future__ import annotations

import json
import sys


def _run(op: str, cfg: dict, jar: str) -> dict:
    import jaydebeapi  # noqa: PLC0415  (chỉ cần trong subprocess)

    host = cfg["host"]
    port = int(cfg["port"])
    service = cfg["service"]
    url = f"jdbc:oracle:thin:@//{host}:{port}/{service}"

    # oracle.net.CONNECT_TIMEOUT (ms) chặn bắt tay TCP treo lâu.
    timeout_ms = str(int(cfg.get("timeout", 10)) * 1000)
    props = {
        "user": cfg["user"],
        "password": cfg["password"],
        "oracle.net.CONNECT_TIMEOUT": timeout_ms,
        "oracle.jdbc.ReadTimeout": str(int(cfg.get("timeout", 10)) * 1000),
        # DB Oracle CŨ không biết timezone region hiện đại (Asia/Ho_Chi_Minh...)
        # → ORA-01882 khi driver gửi region name lúc tạo session. false = gửi
        # GMT offset thay vì region → DB mọi đời đều chấp nhận. (Fix kinh điển
        # ojdbc↔DB cũ; DBeaver cũng set tương đương khi gặp lỗi này.)
        "oracle.jdbc.timezoneAsRegion": "false",
    }

    conn = jaydebeapi.connect("oracle.jdbc.OracleDriver", url, props, jar)
    try:
        cur = conn.cursor()
        if op == "test":
            cur.execute("SELECT banner FROM v$version WHERE ROWNUM = 1")
            row = cur.fetchone()
            return {"ok": True, "version": (row[0] if row else "unknown")}

        if op == "list_schemas":
            cur.execute("SELECT username FROM all_users ORDER BY username")
            return {"ok": True, "schemas": [r[0] for r in cur.fetchall()]}

        if op == "list_tables":
            cur.execute(
                "SELECT table_name FROM all_tables WHERE owner = ? ORDER BY table_name",
                [cfg["schema"]],
            )
            return {"ok": True, "tables": [r[0] for r in cur.fetchall()]}

        if op == "query_multi":
            # Chạy N query ĐỘC LẬP trong 1 JVM/connection (mỗi query try riêng →
            # 1 query thiếu quyền không kéo sập cả preflight). cfg["queries"] =
            # [{"key": "...", "sql": "..."}]. Trả {key: {"rows": [...]} | {"error": ...}}.
            results: dict = {}
            for q in cfg.get("queries", []):
                key, sql = q["key"], q["sql"]
                try:
                    c2 = conn.cursor()
                    c2.execute(sql)
                    rows = [
                        [
                            None
                            if v is None
                            else (v if isinstance(v, (str, int, float, bool)) else str(v))
                            for v in r
                        ]
                        for r in c2.fetchall()
                    ]
                    c2.close()
                    results[key] = {"rows": rows}
                except Exception as ex:  # noqa: BLE001
                    results[key] = {"error": str(ex)[:300]}
            return {"ok": True, "results": results}

        if op == "list_columns":
            cur.execute(
                "SELECT column_name, data_type, data_length, data_precision, "
                "data_scale, nullable FROM all_tab_columns "
                "WHERE owner = ? AND table_name = ? ORDER BY column_id",
                [cfg["schema"], cfg["table"]],
            )
            cols = [
                {
                    "name": r[0],
                    "type": r[1],
                    "length": r[2],
                    "precision": r[3],
                    "scale": r[4],
                    "nullable": (r[5] == "Y"),
                }
                for r in cur.fetchall()
            ]
            return {"ok": True, "columns": cols}

        return {"ok": False, "error": f"unknown op: {op}"}
    finally:
        try:
            conn.close()
        except Exception:  # noqa: BLE001
            pass


def main() -> None:
    try:
        req = json.loads(sys.stdin.read())
        result = _run(req["op"], req["cfg"], req["jar"])
    except Exception as e:  # noqa: BLE001
        # Lấy thông điệp Java gốc nếu có (chứa ORA-xxxxx) để parent phân loại.
        msg = str(e)
        result = {"ok": False, "error": msg[:600]}
    sys.stdout.write(json.dumps(result, ensure_ascii=False))
    sys.stdout.flush()


if __name__ == "__main__":
    main()
