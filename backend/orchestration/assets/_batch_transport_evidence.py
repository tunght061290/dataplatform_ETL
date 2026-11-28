"""Persist per-table terminal DAG counters before engine history expires."""
from __future__ import annotations

import json
from datetime import datetime, timezone
import asyncpg
from app.core.config import settings


def _terminal_transport_evidence(
    row: asyncpg.Record,
    table_metrics: dict[str, dict[str, Any]],
    *,
    run_id: str,
    job_id: Optional[str],
    scoped: bool,
) -> dict[str, Any]:
    """Keep exact per-table measurements and their originating job together.

    Audit counters preserved on an earlier successful table run, an ordinal
    fallback, or the last wave's job id cannot prove a source measurement.
    """
    base = str(row["sink_table"])
    version = int(row["sink_version"] or 1)
    physical = base if version <= 1 else f"{base}_v{version}"
    suffix = f"__rr_{str(run_id).replace('-', '')[:8]}"
    staged = f"{base[:64 - len(suffix)]}{suffix}"
    names = {base.casefold(), physical.casefold(), staged.casefold()}
    candidates = [value for key, value in table_metrics.items() if key.casefold() in names]
    metric = candidates[0] if len(candidates) == 1 else {}

    def _job(value: Any) -> Optional[str]:
        return value if isinstance(value, str) and value and value.strip() == value else None

    pair = metric.get("_last_trusted_counter_pair")
    pair_job = _job(pair.get("job_id")) if isinstance(pair, dict) else None
    measured_origin = _job(metric.get("_metric_job_id")) or pair_job
    table_job = _job(row.get("seatunnel_job_id"))
    # A named scope/pointer can identify a committed sink measurement, but
    # cannot turn LOAD-derived rows_read into an independent source counter.
    origin = measured_origin
    if origin is None and metric:
        origin = (_job(job_id) if scoped else None) or table_job
    identity_ok = (
        origin is not None
        and (table_job is None or table_job == origin)
        and (not scoped or _job(job_id) == origin)
        and (pair_job is None or pair_job == origin)
    )
    source, sink = metric.get("rows_read"), metric.get("rows_written")
    source = source if type(source) is int and source >= 0 else None
    sink = sink if type(sink) is int and sink >= 0 else None
    source_proven = (
        identity_ok and measured_origin is not None and source is not None
        and metric.get("source_attributed") is True
    )
    sink_proven = identity_ok and sink is not None and metric.get("sink_attributed") is True
    result = {
        "source_count": source if source_proven else None,
        "sink_count": sink if sink_proven else None,
        "source_attributed": source_proven,
        "sink_attributed": sink_proven,
        "seatunnel_job_id": origin,
        "pipeline_run_id": str(run_id),
        "pipeline_table_run_id": str(row["id"]),
        "measurement": (
            "seatunnel_dag_terminal" if source_proven
            else "table_sink_terminal" if sink_proven else "unavailable"
        ),
    }
    provenance = metric.get("source_attribution_provenance")
    if source_proven and isinstance(provenance, str) and provenance:
        result["source_attribution_provenance"] = provenance
    return result



def terminal_evidence(rows, metrics, job_id, *, scope=None, run_id=None):
    """Keep independent source proof separate from committed sink proof."""
    result = {}
    scoped = {key.casefold() for key in scope} if scope is not None else None
    for row in rows:
        base = row["sink_table"]
        version = int(row["sink_version"] or 1)
        names = {base.casefold(), (base if version <= 1 else f"{base}_v{version}").casefold()}
        if scoped is not None and not names.intersection(scoped):
            continue
        evidence = _terminal_transport_evidence(
            row, metrics, run_id=run_id, job_id=job_id, scoped=scoped is not None,
        )
        evidence["status"] = "success"
        evidence["captured_at"] = datetime.now(timezone.utc).isoformat()
        result[base] = evidence
    return result


async def persist_terminal_evidence(run_id, job_id, metrics, *, scope=None):
    if not job_id:
        return
    dsn = settings.DATABASE_URL.replace("postgresql+asyncpg://", "postgresql://", 1)
    conn = await asyncpg.connect(dsn)
    try:
        rows = await conn.fetch(
            "SELECT ptr.id, ptr.sink_table, ptr.seatunnel_job_id, COALESCE(pt.sink_version,1) AS sink_version "
            "FROM pipeline_table_runs ptr LEFT JOIN pipeline_tables pt "
            "ON pt.id=ptr.pipeline_table_id WHERE ptr.run_id=$1::uuid", run_id)
        evidence = terminal_evidence(rows, metrics, job_id, scope=scope, run_id=run_id)
        if evidence:
            # Parallel table jobs merge only their own keys; preserve earlier
            # waves and every unrelated metadata field in a single statement.
            await conn.execute(
                "UPDATE pipeline_runs SET metadata=jsonb_set("
                "COALESCE(metadata,'{}'::jsonb),'{transport_reconciliation}',"
                "COALESCE(metadata->'transport_reconciliation','{}'::jsonb) || $1::jsonb) "
                "WHERE id=$2::uuid", json.dumps(evidence), run_id)
    finally:
        await conn.close()
