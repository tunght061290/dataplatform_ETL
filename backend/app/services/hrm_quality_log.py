"""Idempotent Oracle quality audit for Snapshot SSH reconciliations.

The legacy Windows 204 job writes one row per source table and snapshot into
GOVDB.  This module preserves that contract while making retries safe: the
same (snapshot, source table, destination table) updates its audit row instead
of inserting a duplicate.
"""
from __future__ import annotations

from dataclasses import dataclass
import re
from typing import Any, Iterable


_IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_$]*$")


@dataclass(frozen=True)
class OracleQualityConfig:
    host: str
    port: int
    service_name: str
    username: str
    password: str

    @property
    def dsn(self) -> str:
        return f"{self.host}:{self.port}/{self.service_name}"


def _target_table(source_code: str, source_table: str) -> str:
    if not _IDENT.fullmatch(source_table):
        raise RuntimeError(f"Tên bảng nguồn không hợp lệ: {source_table!r}")
    return f"{source_code}_PUBLIC_{source_table.upper()}"


def _condition(
    *,
    snapshot_key: str,
    window: str,
    source_table: str,
    source_count: int,
    target_count: int,
    target_database: str,
) -> str:
    status = "PASS" if source_count == target_count else "FAIL"
    value = "; ".join(
        [
            f"SNAPSHOT={snapshot_key}",
            f"DAY_KEY={snapshot_key[:8]}",
            f"WINDOW={window}",
            f"STATUS={status}",
            f"DIFF={target_count - source_count}",
            f"SOURCE_TABLE={source_table}",
            "SOURCE=CSV_LOGICAL_RECORDS",
            f"DEST={target_database}_non_hist",
        ]
    )
    return value if len(value) <= 2000 else value[:1997] + "..."


def _normalize_rows(rows: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
    normalized: list[dict[str, Any]] = []
    seen: set[str] = set()
    for item in rows:
        table = str(item.get("table") or "").strip()
        folded = table.casefold()
        if not table or folded in seen:
            raise RuntimeError("Kết quả đối soát thiếu hoặc trùng tên bảng")
        source_count = int(item.get("source_rows"))
        target_count = int(item.get("current_rows"))
        if source_count < 0 or target_count < 0:
            raise RuntimeError(f"Số bản ghi âm ở bảng {table}")
        normalized.append(
            {
                "table": table,
                "source_rows": source_count,
                "current_rows": target_count,
                "matched": bool(item.get("matched", source_count == target_count)),
            }
        )
        seen.add(folded)
    if not normalized:
        raise RuntimeError("Không có chi tiết bảng để ghi nhật ký quality")
    return normalized


def write_oracle_quality_logs(
    config: OracleQualityConfig,
    *,
    snapshot_key: str,
    window: str,
    source_code: str,
    target_database: str,
    reconciliations: Iterable[dict[str, Any]],
) -> dict[str, Any]:
    """Upsert one quality log per reconciled table in one Oracle transaction."""
    import oracledb

    rows = _normalize_rows(reconciliations)
    connection = oracledb.connect(
        user=config.username,
        password=config.password,
        dsn=config.dsn,
    )
    inserted = 0
    updated = 0
    failed = 0
    try:
        with connection.cursor() as cur:
            for item in rows:
                source_table = item["table"]
                source_count = item["source_rows"]
                target_count = item["current_rows"]
                target_table = _target_table(source_code, source_table)
                condition = _condition(
                    snapshot_key=snapshot_key,
                    window=window,
                    source_table=source_table,
                    source_count=source_count,
                    target_count=target_count,
                    target_database=target_database,
                )
                if source_count != target_count or not item["matched"]:
                    failed += 1

                cur.execute(
                    """
                    SELECT ID FROM TBL_QUALITY_CHECK
                    WHERE MYDESTTABLE = :dest_table
                    ORDER BY ID FETCH FIRST 1 ROW ONLY
                    """,
                    dest_table=target_table,
                )
                config_row = cur.fetchone()
                if config_row:
                    table_id = int(config_row[0])
                else:
                    cur.execute("SELECT NVL(MAX(ID), 0) + 1 FROM TBL_QUALITY_CHECK")
                    table_id = int(cur.fetchone()[0])
                    cur.execute(
                        """
                        INSERT INTO TBL_QUALITY_CHECK (
                            ID, MYSYSTEM, MYSCHEMA, MYTABLE, MYDESTTABLE,
                            FLAG_SCHEDULE, ACTIVE, ADD_PARAM_TBL
                        ) VALUES (
                            :id, :system_name, :schema_name, :source_table,
                            :dest_table, 'D', 1, :description
                        )
                        """,
                        id=table_id,
                        system_name=source_code,
                        schema_name=target_database,
                        source_table=source_table,
                        dest_table=target_table,
                        description=(
                            f"{source_code} CSV source count vs "
                            f"{target_database} non-HIST table count"
                        )[:500],
                    )

                # Exact business key is embedded in MYCONDITION because the
                # legacy table has no dedicated snapshot/source-table columns.
                cur.execute(
                    """
                    SELECT LOG_ID FROM TBL_QUALITY_CHECK_LOG
                    WHERE MYDESTTABLE = :dest_table
                      AND MYCONDITION LIKE :snapshot_marker
                      AND MYCONDITION LIKE :source_marker
                    ORDER BY LOG_ID DESC FETCH FIRST 1 ROW ONLY
                    """,
                    dest_table=target_table,
                    snapshot_marker=f"%SNAPSHOT={snapshot_key};%",
                    source_marker=f"%SOURCE_TABLE={source_table};%",
                )
                existing = cur.fetchone()
                if existing:
                    cur.execute(
                        """
                        UPDATE TBL_QUALITY_CHECK_LOG SET
                            TABLE_ID=:table_id, COUNT_SOURCE=:count_source,
                            COUNT_DES=:count_des, CREATE_AT=SYSTIMESTAMP,
                            MYCONDITION=:condition
                        WHERE LOG_ID=:log_id
                        """,
                        table_id=table_id,
                        count_source=source_count,
                        count_des=target_count,
                        condition=condition,
                        log_id=existing[0],
                    )
                    updated += 1
                else:
                    cur.execute(
                        """
                        INSERT INTO TBL_QUALITY_CHECK_LOG (
                            TABLE_ID, MYDESTTABLE, COUNT_SOURCE, COUNT_DES,
                            CREATE_AT, MYCONDITION
                        ) VALUES (
                            :table_id, :dest_table, :count_source, :count_des,
                            SYSTIMESTAMP, :condition
                        )
                        """,
                        table_id=table_id,
                        dest_table=target_table,
                        count_source=source_count,
                        count_des=target_count,
                        condition=condition,
                    )
                    inserted += 1
        connection.commit()
    except Exception:
        connection.rollback()
        raise
    finally:
        connection.close()

    return {
        "status": "PASS" if failed == 0 else "FAIL",
        "rows": len(rows),
        "inserted": inserted,
        "updated": updated,
        "failed_tables": failed,
    }
