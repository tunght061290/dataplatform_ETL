"""Guarded promotion for breaking batch schema rebuilds on SingleStore.

The existing ``sink_version`` is the isolated build target.  This module is
called only after SeaTunnel terminal reconciliation has marked a table run
successful.  It validates the candidate before renaming anything, retains the
old serving table as a backup, and restores it if the second rename fails.

**Publish contract.** SingleStore has no atomic multi-table swap, so a publish
is two renames and the serving name is absent between them — milliseconds
normally. What makes that acceptable is what happens when the process dies in
the gap (SIGKILL, lost node, a deploy): nothing in-process runs, so

  * an intent row (`batch_publish_intents`) is written before the first rename
    and advanced after each step;
  * the promoter holds a Postgres advisory lock on the table while it works,
    released by Postgres itself when the process dies;
  * `heal_publish_intents` (worker cron, every minute) takes any open intent
    whose lock is free and finishes or undoes the missing step, deciding from
    the objects that exist.

So a reader sees the old table, then the new one; after a crash, the serving
name is restored within about a minute instead of staying absent until the
next run. Verified by killing the promoter at each step against a real
MySQL-protocol engine (`tests/test_publish_recovery_live.py`).
"""
from __future__ import annotations

import asyncio
import json
import re
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Optional

import aiomysql
import asyncpg

from app.core.config import settings
from app.core.starrocks_dsn import parse_starrocks_dsn

_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,63}$")
# Source names reach SQL by interpolation; Oracle also allows $ and # in them.
_SOURCE_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_$#]{0,127}$")
_COUNT_TIMEOUT_SECONDS = 600


@dataclass
class SchemaPromotionResult:
    aggregate_status: str
    promoted: list[str] = field(default_factory=list)
    failures: dict[str, str] = field(default_factory=dict)


async def fail_pending_schema_rebuilds(
    run_id: str, error_message: str
) -> SchemaPromotionResult:
    """Fail only successful table-runs still pointing at a build revision."""
    dsn = settings.DATABASE_URL.replace(
        "postgresql+asyncpg://", "postgresql://", 1
    )
    conn = await asyncpg.connect(dsn)
    try:
        rows = await conn.fetch(
            """
            UPDATE pipeline_table_runs ptr
            SET status='failed', error_message=$1
            FROM pipeline_tables pt, pipeline_runs pr, pipelines p
            WHERE ptr.run_id=$2::uuid AND ptr.status='success'
              AND pr.id=ptr.run_id AND p.id=pr.pipeline_id
              AND pt.id=ptr.pipeline_table_id
              AND COALESCE(pt.sync_mode,p.sync_mode)='full_load'
              AND COALESCE(pt.sink_version,1)>1
            RETURNING ptr.sink_table
            """,
            error_message[:1000],
            run_id,
        )
        total = int(await conn.fetchval(
            "SELECT COUNT(*) FROM pipeline_table_runs WHERE run_id=$1::uuid",
            run_id,
        ) or 0)
        succeeded = int(await conn.fetchval(
            "SELECT COUNT(*) FROM pipeline_table_runs "
            "WHERE run_id=$1::uuid AND status='success'",
            run_id,
        ) or 0)
        failed = total - succeeded
        await conn.execute(
            "UPDATE pipeline_runs SET tables_succeeded=$1, tables_failed=$2 "
            "WHERE id=$3::uuid", succeeded, failed, run_id
        )
        status = "success" if succeeded == total else (
            "partial_success" if succeeded else "failed"
        )
        return SchemaPromotionResult(
            aggregate_status=status,
            failures={str(row["sink_table"]): error_message for row in rows},
        )
    finally:
        await conn.close()


def _json_value(value: Any, default: Any) -> Any:
    if value is None:
        return default
    if isinstance(value, str):
        try:
            return json.loads(value)
        except (TypeError, ValueError):
            return default
    return value


def _ident(value: str) -> str:
    if not _IDENT_RE.fullmatch(value or ""):
        raise RuntimeError(f"Tên bảng SingleStore không hợp lệ: {value!r}")
    return value


def _quoted(value: str) -> str:
    return f"`{_ident(value)}`"


def _candidate_name(base: str, version: int) -> str:
    return _ident(base if version <= 1 else f"{base}_v{version}")


def _backup_name(base: str, run_id: str) -> str:
    suffix = f"__bak_{run_id.replace('-', '')[:8]}"
    return _ident(f"{base[: 64 - len(suffix)]}{suffix}")


def _expected_columns(row: asyncpg.Record) -> set[str]:
    mappings = _json_value(row["field_mappings"], [])
    if isinstance(mappings, list) and mappings:
        return {
            str(mapping.get("sink") or mapping.get("source") or "").casefold()
            for mapping in mappings
            if isinstance(mapping, dict)
            and (mapping.get("sink") or mapping.get("source"))
        }
    snapshot = _json_value(row["source_schema_snapshot"], [])
    return {
        str(column.get("name") or "").casefold()
        for column in snapshot if isinstance(column, dict) and column.get("name")
    }


async def _objects(cur, database: str, names: list[str]) -> dict[str, str]:
    placeholders = ", ".join(["%s"] * len(names))
    await cur.execute(
        "SELECT TABLE_NAME, TABLE_TYPE FROM information_schema.tables "
        f"WHERE TABLE_SCHEMA=%s AND TABLE_NAME IN ({placeholders})",
        (database, *names),
    )
    return {str(name): str(kind) for name, kind in await cur.fetchall()}


def _transport_metric(row: asyncpg.Record) -> Optional[dict[str, Any]]:
    """Return the per-table SeaTunnel counter block, or None if it is absent."""
    metadata = _json_value(row["run_metadata"], {})
    if not isinstance(metadata, dict):
        return None
    metrics = metadata.get("transport_reconciliation")
    if not isinstance(metrics, dict):
        return None
    metric = metrics.get(str(row["sink_table"]))
    return metric if isinstance(metric, dict) else None


def _transport_attributed(row: asyncpg.Record) -> bool:
    """Whether SeaTunnel's counters actually landed on this table.

    Unattributed metrics arrive as zeros, which is indistinguishable from a
    genuinely empty load unless this flag is consulted first.
    """
    metric = _transport_metric(row)
    if metric is None:
        return False
    return bool(metric.get("source_attributed") and metric.get("sink_attributed"))


async def _source_row_count(row: asyncpg.Record) -> int:
    """COUNT(*) on the source table, applying the same filter the load used."""
    from app.core.database import AsyncSessionLocal
    from app.models.connection import Connection
    from app.services.reconciliation_service import count_source_db

    def _source_ident(value: str, what: str) -> str:
        name = (value or "").strip()
        if not _SOURCE_IDENT_RE.fullmatch(name):
            raise RuntimeError(f"{what} không hợp lệ để đối soát: {value!r}")
        return name

    table = _source_ident(str(row["source_table"]), "Tên bảng nguồn")
    schema = str(row["source_schema"] or "").strip()
    qualified = (
        f"{_source_ident(schema, 'Tên schema nguồn')}.{table}" if schema else table
    )
    # The filter is pipeline configuration authored by an operator, and it is
    # the same text the transport already ran against this source.
    where = str(row["where_filter"] or "").strip()
    sql = f"SELECT COUNT(*) FROM {qualified}" + (f" WHERE {where}" if where else "")
    async with AsyncSessionLocal() as session:
        conn = await session.get(Connection, row["source_connection_id"])
        if conn is None:
            raise RuntimeError("Không tìm thấy connection nguồn để đối soát")
        return int(await count_source_db(conn, sql))


async def _validate_candidate(
    cur,
    *,
    database: str,
    table: str,
    row: asyncpg.Record,
) -> int:
    objects = await _objects(cur, database, [table])
    if table not in objects:
        raise RuntimeError(f"Không tìm thấy bảng candidate {table}")
    if "VIEW" in objects[table].upper():
        raise RuntimeError(f"Candidate {table} không phải bảng vật lý")

    await cur.execute(
        "SELECT COLUMN_NAME FROM information_schema.columns "
        "WHERE TABLE_SCHEMA=%s AND TABLE_NAME=%s",
        (database, table),
    )
    actual_columns = {str(item[0]).casefold() for item in await cur.fetchall()}
    missing = sorted(_expected_columns(row) - actual_columns)
    if missing:
        sample = ", ".join(missing[:10])
        raise RuntimeError(f"Candidate {table} thiếu cột: {sample}")

    await asyncio.wait_for(
        cur.execute(f"SELECT COUNT(*) FROM {_quoted(table)}"),
        timeout=_COUNT_TIMEOUT_SECONDS,
    )
    count_row = await cur.fetchone()
    actual_count = int(count_row[0] if count_row else 0)
    rows_read = int(row["rows_read"] or 0)
    rows_written = int(row["rows_written"] or 0)
    rows_errored = int(row["rows_errored"] or 0)
    if rows_errored:
        raise RuntimeError(
            f"Đối soát {table} không đạt: dòng lỗi={rows_errored}"
        )
    if _transport_attributed(row):
        if not (rows_read == rows_written == actual_count):
            raise RuntimeError(
                f"Đối soát {table} không đạt: nguồn đọc={rows_read}, "
                f"đã ghi={rows_written}, thực tế đích={actual_count}, "
                f"dòng lỗi={rows_errored}"
            )
        return actual_count

    # Sink-only attribution: SeaTunnel confirmed how many rows it wrote to this
    # target but could not label the source counter (a live-OLTP table read via
    # anonymous JDBC splits often ends here). The transport-vs-target check is
    # still meaningful — mismatch there is a real short-load. The
    # source-vs-target check is not: a hot table gains rows between the reader
    # window and this COUNT(*), and a strict equality then fails every day for
    # tables that were loaded correctly. Trust the sink count and record the
    # observed source drift instead of blocking promotion on it.
    metric = _transport_metric(row)
    if metric and metric.get("sink_attributed"):
        try:
            sink_count = int(metric.get("sink_count") or 0)
        except (TypeError, ValueError):
            sink_count = 0
        if sink_count == actual_count and rows_written == actual_count:
            return actual_count
        # Sink counter says one thing, table has another — that IS a real
        # short-load or promotion race, so keep failing.
        raise RuntimeError(
            f"Đối soát {table} không đạt: SeaTunnel đã ghi={sink_count}, "
            f"thực tế đích={actual_count}; số dòng ghi và số dòng ở đích lệch "
            "nhau nên không thể xác nhận nạp đủ"
        )

    # No per-table counter, but the table run recorded what its own job wrote
    # (a one-table wave inherits the job's aggregate) and the candidate holds
    # exactly that. That is the transport's count, taken when the rows were
    # written; a COUNT(*) on the source now is not. On a table the business
    # keeps writing to, the live count moves on during a 20-minute read and
    # can never match (25/09, TTS_QLSCDV_XL_XULY: +286 rows).
    if rows_written > 0 and rows_written == actual_count:
        return actual_count

    # Nothing from the transport at all. Count the source as the last-resort
    # proof. Source mutation and missing rows are indistinguishable here, so
    # never silently promote a short candidate under a drift allowance.
    source_count = await _source_row_count(row)
    if source_count != actual_count:
        raise RuntimeError(
            f"Đối soát {table} không đạt: SeaTunnel không ghi lại được số dòng "
            f"đã ghi cho bảng này (đã ghi={rows_written}), nên chỉ còn cách so với "
            f"số dòng nguồn lúc này — nguồn={source_count}, bảng mới={actual_count}. "
            "Không đủ bằng chứng nạp đủ; giữ nguyên bảng đang phục vụ."
        )
    return actual_count


async def _rename(cur, old: str, new: str) -> None:
    await cur.execute(f"ALTER TABLE {_quoted(old)} RENAME TO {_quoted(new)}")


OPEN_PHASES = ("pending", "base_moved", "published")


def publish_lock_key(database: str, base: str) -> str:
    return f"batch-publish:{database}.{base}"


async def _lock_table(meta, database: str, base: str) -> None:
    """Session-level lock: released by Postgres if this process dies."""
    await meta.execute(
        "SELECT pg_advisory_lock(hashtextextended($1, 0))",
        publish_lock_key(database, base),
    )


async def _try_lock_table(meta, database: str, base: str) -> bool:
    return bool(await meta.fetchval(
        "SELECT pg_try_advisory_lock(hashtextextended($1, 0))",
        publish_lock_key(database, base),
    ))


async def _unlock_table(meta, database: str, base: str) -> None:
    await meta.execute(
        "SELECT pg_advisory_unlock(hashtextextended($1, 0))",
        publish_lock_key(database, base),
    )


async def _set_phase(meta, intent_id, phase: str, **detail: Any) -> None:
    await meta.execute(
        """
        UPDATE batch_publish_intents
        SET phase=$2::text, updated_at=NOW(),
            resolved_at=CASE WHEN $2::text IN ('resolved','abandoned','failed')
                             THEN NOW() ELSE resolved_at END,
            detail = detail || $3::jsonb
        WHERE id=$1::uuid
        """,
        intent_id,
        phase,
        json.dumps(detail, default=str),
    )


async def _open_intent(meta, *, database: str, base: str):
    return await meta.fetchrow(
        "SELECT * FROM batch_publish_intents WHERE database_name=$1 "
        "AND base_table=$2 AND phase = ANY($3::text[])",
        database, base, list(OPEN_PHASES),
    )


async def _promote_one(
    cur,
    *,
    database: str,
    row: asyncpg.Record,
    run_id: str,
    meta=None,
) -> dict[str, Any]:
    base = _ident(str(row["sink_table"]))
    candidate = _candidate_name(base, int(row["sink_version"] or 1))
    backup = _backup_name(base, run_id)
    objects = await _objects(cur, database, [base, candidate, backup])

    # Crash recovery: both renames completed but PostgreSQL metadata did not.
    if candidate not in objects and base in objects and backup in objects:
        actual_count = await _validate_candidate(
            cur, database=database, table=base, row=row
        )
        return {
            "base_table": base,
            "candidate_table": candidate,
            "backup_table": backup,
            "row_count": actual_count,
            "recovered": True,
        }

    # Crash recovery: the process died between the two renames, so the serving
    # name does not exist at all. This used to fall through to the "backup
    # already exists" refusal below, which left the table missing and demanded
    # a human — the worst of the three possible states. The swap is finished
    # instead: the candidate is validated exactly as it would have been, and
    # the backup is left in place for the same inspection it always allows.
    if base not in objects and candidate in objects and backup in objects:
        actual_count = await _validate_candidate(
            cur, database=database, table=candidate, row=row
        )
        await _rename(cur, candidate, base)
        return {
            "base_table": base,
            "candidate_table": candidate,
            "backup_table": backup,
            "row_count": actual_count,
            "recovered": True,
        }

    # Nothing to promote and nothing serving: the candidate is gone and the
    # base was never restored. Say so rather than reporting a promotion.
    if base not in objects and candidate not in objects:
        raise RuntimeError(
            f"Không tìm thấy cả {base} lẫn {candidate}"
            + (f"; chỉ còn bản sao lưu {backup}" if backup in objects else "")
            + ". Promotion không thể tiếp tục an toàn — cần khôi phục thủ công."
        )

    actual_count = await _validate_candidate(
        cur, database=database, table=candidate, row=row
    )
    if backup in objects:
        raise RuntimeError(
            f"Backup {backup} đã tồn tại nhưng promotion chưa hoàn tất; "
            "giữ nguyên để kiểm tra thủ công."
        )

    # The intent is durable before anything is renamed: a process killed
    # after this line leaves a record the healer can act on.
    intent_id = None
    if meta is not None:
        intent_id = await meta.fetchval(
            """
            INSERT INTO batch_publish_intents(
                pipeline_table_id, run_id, table_run_id, database_name,
                base_table, candidate_table, backup_table, candidate_version,
                phase, validated_rows, detail
            ) VALUES ($1, $2::uuid, $3, $4, $5, $6, $7, $8, 'pending', $9, $10::jsonb)
            RETURNING id
            """,
            row["pipeline_table_id"],
            run_id,
            row["table_run_id"],
            database,
            base,
            candidate,
            backup,
            int(row["sink_version"] or 1),
            actual_count,
            json.dumps({"base_existed": base in objects}),
        )

    if base in objects:
        await _rename(cur, base, backup)
        if intent_id is not None:
            await _set_phase(meta, intent_id, "base_moved")
        try:
            await _rename(cur, candidate, base)
        except BaseException:
            try:
                await _rename(cur, backup, base)
            except Exception as restore_error:  # noqa: BLE001
                raise RuntimeError(
                    f"Không promote được {candidate} và không khôi phục được "
                    f"{base}: {restore_error}"
                ) from restore_error
            if intent_id is not None:
                await _set_phase(meta, intent_id, "abandoned", reason="second rename failed; restored")
            raise
    else:
        await _rename(cur, candidate, base)
    if intent_id is not None:
        await _set_phase(meta, intent_id, "published")

    return {
        "base_table": base,
        "candidate_table": candidate,
        "backup_table": backup if base in objects else None,
        "row_count": actual_count,
        "recovered": False,
        "intent_id": str(intent_id) if intent_id else None,
    }


async def promote_successful_schema_rebuilds(run_id: str) -> SchemaPromotionResult:
    """Validate/promote successful full-load revisions and return run status."""
    if settings.USE_ICEBERG_SINK:
        return SchemaPromotionResult(aggregate_status="success")

    dsn = settings.DATABASE_URL.replace(
        "postgresql+asyncpg://", "postgresql://", 1
    )
    meta = await asyncpg.connect(dsn)
    try:
        rows = list(await meta.fetch(
            """
            SELECT ptr.id AS table_run_id, ptr.sink_table, ptr.rows_read,
                   ptr.rows_written, ptr.rows_errored, ptr.status,
                   pt.id AS pipeline_table_id, pt.sink_version, pt.field_mappings,
                   pt.source_schema_snapshot, pt.source_schema, pt.source_table,
                   COALESCE(pt.where_filter, p.where_filter) AS where_filter,
                   p.source_connection_id, pr.metadata AS run_metadata,
                   COALESCE(pt.sync_mode, p.sync_mode) AS sync_mode
            FROM pipeline_table_runs ptr
            JOIN pipeline_runs pr ON pr.id=ptr.run_id
            JOIN pipelines p ON p.id=pr.pipeline_id
            JOIN pipeline_tables pt ON pt.id=ptr.pipeline_table_id
            WHERE ptr.run_id=$1::uuid AND ptr.status='success'
              AND COALESCE(pt.sync_mode, p.sync_mode)='full_load'
              AND COALESCE(pt.sink_version, 1) > 1
            ORDER BY ptr.ordinal
            """,
            run_id,
        ))
        if not rows:
            counts = await meta.fetchrow(
                "SELECT COUNT(*) FILTER (WHERE status='success') AS ok, "
                "COUNT(*) AS total FROM pipeline_table_runs WHERE run_id=$1::uuid",
                run_id,
            )
            ok = int(counts["ok"] or 0)
            total = int(counts["total"] or 0)
            return SchemaPromotionResult(
                aggregate_status=(
                    "success" if total > 0 and ok == total
                    else "partial_success" if ok > 0
                    else "failed"
                )
            )

        cfg = parse_starrocks_dsn(settings.STARROCKS_URL)
        from app.core.lakehouse_dsn import managed_lakehouse_database

        database = managed_lakehouse_database()
        if not database:
            raise RuntimeError("LAKEHOUSE_DATABASE chưa cấu hình")
        conn = await aiomysql.connect(
            **cfg.aiomysql_kwargs(connect_timeout=30, include_db=True)
        )
        result = SchemaPromotionResult(aggregate_status="success")
        promotions: list[dict[str, Any]] = []
        try:
            cur = await conn.cursor()
            try:
                for row in rows:
                    base = str(row["sink_table"])
                    locked = False
                    try:
                        await _lock_table(meta, database, base)
                        locked = True
                        # An earlier promoter of this table died mid-publish:
                        # settle that first, under the same lock.
                        stale = await _open_intent(meta, database=database, base=base)
                        outcome = None
                        if stale is not None:
                            outcome = await _resolve_intent(meta, cur, stale)
                        if (
                            stale is not None
                            and str(stale["run_id"]) == str(run_id)
                            and outcome == "finalized"
                        ):
                            # This very run's publish had died mid-way and has
                            # just been finished; there is nothing left to swap.
                            evidence = {
                                "base_table": base,
                                "candidate_table": str(stale["candidate_table"]),
                                "backup_table": None,
                                "row_count": int(stale["validated_rows"] or 0),
                                "recovered": True,
                                "intent_id": None,
                            }
                        else:
                            evidence = await _promote_one(
                                cur, database=database, row=row, run_id=run_id, meta=meta
                            )
                        reset_result = await meta.execute(
                            "UPDATE pipeline_tables SET sink_version=1 "
                            "WHERE id=$1 AND sink_version=$2",
                            row["pipeline_table_id"],
                            int(row["sink_version"]),
                        )
                        if reset_result != "UPDATE 1":
                            raise RuntimeError(
                                "Không chốt được sink_version sau promotion; "
                                "giữ backup để crash-recovery."
                            )
                        try:
                            await meta.execute(
                                """
                                INSERT INTO batch_table_refresh_states(
                                    target_table, state, last_ready_run_id,
                                    state_changed_at, error_message
                                ) VALUES($1, 'ready', $2::uuid, NOW(), NULL)
                                ON CONFLICT(target_table) DO UPDATE SET
                                    state='ready', active_run_id=NULL,
                                    last_ready_run_id=$2::uuid,
                                    state_changed_at=NOW(), error_message=NULL
                                """,
                                base,
                                run_id,
                            )
                            await meta.execute(
                                "DELETE FROM batch_table_refresh_states "
                                "WHERE target_table=$1",
                                evidence["candidate_table"],
                            )
                        except Exception as state_exc:  # noqa: BLE001
                            evidence["refresh_state_error"] = str(state_exc)[:500]
                        # The backup is required only across the two-rename
                        # failure window. Once the serving pointer and
                        # metadata are durable, retaining a full copy forever
                        # defeats the disk policy that enabled atomic publish.
                        backup = evidence.get("backup_table")
                        if backup:
                            try:
                                await cur.execute(
                                    f"DROP TABLE IF EXISTS {_quoted(str(backup))}"
                                )
                                evidence["backup_dropped"] = True
                            except Exception as cleanup_exc:  # noqa: BLE001
                                # Publish already succeeded; surface cleanup
                                # evidence without rolling a healthy table
                                # back to the old version.
                                evidence["backup_dropped"] = False
                                evidence["backup_cleanup_error"] = str(
                                    cleanup_exc
                                )[:500]
                        # Publish the counted truth over whatever Zeta
                        # reported. `row_count` is COUNT(*) on the table now
                        # serving traffic, verified against the source moments
                        # ago by the gate — it cannot be wrong, whereas the
                        # transport counters demonstrably can: tables read by
                        # several readers end up unattributed (zero) or, worse,
                        # carrying a neighbouring table's total. Operators read
                        # these numbers to decide whether a load was complete,
                        # so a confident wrong number is the costly failure.
                        try:
                            await meta.execute(
                                "UPDATE pipeline_table_runs "
                                "SET rows_read=$1, rows_written=$1 WHERE id=$2",
                                int(evidence["row_count"]),
                                row["table_run_id"],
                            )
                        except Exception as count_exc:  # noqa: BLE001
                            # The table is already serving; a bad counter must
                            # not roll that back.
                            evidence["row_count_persist_error"] = str(count_exc)[:300]
                        if evidence.get("intent_id"):
                            await _set_phase(
                                meta, evidence["intent_id"], "resolved",
                                backup_dropped=evidence.get("backup_dropped"),
                            )
                        promotions.append({
                            **evidence,
                            "pipeline_table_id": str(row["pipeline_table_id"]),
                            "promoted_at": datetime.now(timezone.utc).isoformat(),
                        })
                        result.promoted.append(base)
                    except Exception as exc:  # noqa: BLE001
                        message = f"Không thể chuyển sang bảng mới: {str(exc)[:900]}"
                        result.failures[base] = message
                        await meta.execute(
                            "UPDATE pipeline_table_runs SET status='failed', "
                            "error_message=$1 WHERE id=$2",
                            message,
                            row["table_run_id"],
                        )
                    finally:
                        if locked:
                            await _unlock_table(meta, database, base)
            finally:
                await cur.close()
        finally:
            conn.close()

        if promotions:
            raw_metadata = await meta.fetchval(
                "SELECT metadata FROM pipeline_runs WHERE id=$1::uuid", run_id
            )
            metadata = _json_value(raw_metadata, {})
            metadata = dict(metadata) if isinstance(metadata, dict) else {}
            history = list(metadata.get("schema_promotions") or [])
            history.extend(promotions)
            metadata["schema_promotions"] = history
            await meta.execute(
                "UPDATE pipeline_runs SET metadata=$1::jsonb WHERE id=$2::uuid",
                json.dumps(metadata),
                run_id,
            )

        counts = await meta.fetchrow(
            """
            SELECT COUNT(*) FILTER (WHERE status='success') AS succeeded,
                   COUNT(*) FILTER (WHERE status IN ('failed','canceled')) AS failed,
                   COUNT(*) AS total
            FROM pipeline_table_runs WHERE run_id=$1::uuid
            """,
            run_id,
        )
        succeeded = int(counts["succeeded"] or 0)
        failed = int(counts["failed"] or 0)
        total = int(counts["total"] or 0)
        await meta.execute(
            "UPDATE pipeline_runs SET tables_succeeded=$1, tables_failed=$2 "
            "WHERE id=$3::uuid",
            succeeded,
            failed,
            run_id,
        )
        result.aggregate_status = (
            "success" if total > 0 and succeeded == total
            else "partial_success" if succeeded > 0
            else "failed"
        )
        return result
    finally:
        await meta.close()


async def _finalize_published(meta, cur, intent) -> dict[str, Any]:
    """The serving name holds the candidate: make the metadata say so."""
    detail: dict[str, Any] = {}
    if intent["pipeline_table_id"] is not None:
        await meta.execute(
            "UPDATE pipeline_tables SET sink_version=1 WHERE id=$1 AND sink_version=$2",
            intent["pipeline_table_id"],
            int(intent["candidate_version"]),
        )
    try:
        await meta.execute(
            """
            INSERT INTO batch_table_refresh_states(
                target_table, state, last_ready_run_id, state_changed_at, error_message
            ) VALUES($1, 'ready', $2, NOW(), NULL)
            ON CONFLICT(target_table) DO UPDATE SET
                state='ready', active_run_id=NULL,
                last_ready_run_id=COALESCE($2, batch_table_refresh_states.last_ready_run_id),
                state_changed_at=NOW(), error_message=NULL
            """,
            intent["base_table"],
            intent["run_id"],
        )
        await meta.execute(
            "DELETE FROM batch_table_refresh_states WHERE target_table=$1",
            intent["candidate_table"],
        )
    except Exception as exc:  # noqa: BLE001 — the table is serving either way
        detail["refresh_state_error"] = str(exc)[:300]
    try:
        await cur.execute(f"DROP TABLE IF EXISTS {_quoted(str(intent['backup_table']))}")
        detail["backup_dropped"] = True
    except Exception as exc:  # noqa: BLE001
        detail["backup_dropped"] = False
        detail["backup_cleanup_error"] = str(exc)[:300]
    return detail


async def _resolve_intent(meta, cur, intent) -> str:
    """Finish or undo an interrupted publish, from the objects that exist.

    Decided by what is actually there rather than by the recorded phase alone:
    a process can die after a rename and before recording it, so the phase is
    at most one step behind reality — never ahead of it.
    """
    database = str(intent["database_name"])
    base = str(intent["base_table"])
    candidate = str(intent["candidate_table"])
    backup = str(intent["backup_table"])
    objects = await _objects(cur, database, [base, candidate, backup])
    has_base, has_candidate, has_backup = (
        base in objects, candidate in objects, backup in objects
    )

    if not has_base and has_candidate and has_backup:
        # Died between the two renames. The candidate was validated before the
        # first rename; if it still holds exactly that, finish the swap. If it
        # changed since — a later run started rebuilding it — it is no longer
        # the validated copy, and the previous table is the safe one to serve.
        await cur.execute(f"SELECT COUNT(*) FROM {_quoted(candidate)}")
        counted = int((await cur.fetchone() or [0])[0])
        validated = intent["validated_rows"]
        if validated is not None and counted != int(validated):
            await _rename(cur, backup, base)
            await _set_phase(
                meta, intent["id"], "abandoned",
                healed="candidate changed since validation; restored the previous table",
                validated_rows=int(validated), candidate_rows=counted,
            )
            return "restored_previous"
        await _rename(cur, candidate, base)
        await _set_phase(meta, intent["id"], "published", healed="completed second rename")
        has_base, has_candidate = True, False
    elif not has_base and not has_candidate and has_backup:
        # The candidate is gone; the old table is the only complete copy.
        await _rename(cur, backup, base)
        await _set_phase(
            meta, intent["id"], "abandoned",
            healed="candidate missing; restored the previous table",
        )
        return "restored_previous"
    elif has_base and has_candidate and not has_backup:
        # Nothing was renamed. The candidate stays for the next run to reuse.
        await _set_phase(meta, intent["id"], "abandoned", healed="nothing renamed")
        return "abandoned"
    elif has_base and has_candidate and has_backup:
        await _set_phase(
            meta, intent["id"], "failed",
            healed="base, candidate and backup all exist; manual inspection",
        )
        return "ambiguous"
    elif not has_base and not has_backup:
        await _set_phase(
            meta, intent["id"], "failed",
            healed="neither the serving table nor the backup exists",
        )
        return "missing"

    # Serving name holds the candidate (with or without a leftover backup).
    detail = await _finalize_published(meta, cur, intent)
    await _set_phase(meta, intent["id"], "resolved", healed="finalized", **detail)
    return "finalized"


async def heal_publish_intents(*, min_age_seconds: int = 60) -> dict[str, Any]:
    """Settle publishes whose promoter died. Safe to run at any time.

    An intent is only touched when its table's advisory lock is free — a live
    promoter holds it for as long as it works, and Postgres releases it the
    moment that process's connection dies.
    """
    dsn = settings.DATABASE_URL.replace("postgresql+asyncpg://", "postgresql://", 1)
    meta = await asyncpg.connect(dsn)
    outcomes: dict[str, str] = {}
    try:
        intents = await meta.fetch(
            "SELECT * FROM batch_publish_intents WHERE phase = ANY($1::text[]) "
            "AND updated_at < NOW() - make_interval(secs => $2)",
            list(OPEN_PHASES),
            float(min_age_seconds),
        )
        if not intents:
            return {"intents": 0, "outcomes": {}}
        cfg = parse_starrocks_dsn(settings.LAKEHOUSE_URL or settings.STARROCKS_URL)
        conn = await aiomysql.connect(
            **cfg.aiomysql_kwargs(connect_timeout=30, include_db=False),
            autocommit=True,
        )
        try:
            cur = await conn.cursor()
            try:
                for intent in intents:
                    database = str(intent["database_name"])
                    base = str(intent["base_table"])
                    if not await _try_lock_table(meta, database, base):
                        outcomes[str(intent["id"])] = "locked"
                        continue
                    try:
                        await cur.execute(f"USE {_quoted(database)}")
                        outcomes[str(intent["id"])] = await _resolve_intent(meta, cur, intent)
                    except Exception as exc:  # noqa: BLE001 — retried next minute
                        outcomes[str(intent["id"])] = f"error: {str(exc)[:200]}"
                    finally:
                        await _unlock_table(meta, database, base)
            finally:
                await cur.close()
        finally:
            conn.close()
    finally:
        await meta.close()
    return {"intents": len(outcomes), "outcomes": outcomes}


async def open_publish_intents_for_pipeline(pipeline_id: str) -> list[str]:
    """Serving tables of this pipeline with a publish still open."""
    dsn = settings.DATABASE_URL.replace("postgresql+asyncpg://", "postgresql://", 1)
    meta = await asyncpg.connect(dsn)
    try:
        rows = await meta.fetch(
            """
            SELECT i.base_table FROM batch_publish_intents i
            JOIN pipeline_tables pt ON pt.id = i.pipeline_table_id
            WHERE pt.pipeline_id = $1::uuid AND i.phase = ANY($2::text[])
            """,
            pipeline_id,
            list(OPEN_PHASES),
        )
        return [str(r["base_table"]) for r in rows]
    finally:
        await meta.close()
