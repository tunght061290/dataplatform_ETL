"""SeaTunnel Zeta REST client (M2-F).

Wrap 2 thao tác Dagster `ingest_pipeline` op cần:
- submit_job(hocon, job_name) → seatunnel_job_id (string)
- get_job_info(job_id) → {"status", "metrics"} (FINISHED/RUNNING/FAILED/...)

QUY TẮC:
- KHÔNG raise HTTPException. Dùng `SeaTunnelClientError` (502).
- Reuse 1 `httpx.AsyncClient` per instance; caller chịu trách nhiệm `aclose()`.
- HOCON gửi raw text (Content-Type: text/plain). SeaTunnel parse server-side.
- Job status mapping (Zeta engine 2.3.x):
    SCHEDULED, RUNNING, FAILING, FAILED, CANCELING, CANCELED, FINISHED
  → trả nguyên text; caller (op) tự decide.
"""
from __future__ import annotations

import re
from typing import Any, Optional

import httpx
import structlog

from app.core.config import settings
from app.core.error_messages import humanize_infra_error
from app.core.exceptions import AppException

logger = structlog.get_logger()


class SeaTunnelClientError(AppException):
    """Lỗi giao tiếp SeaTunnel (network, 4xx/5xx, parse)."""

    status_code = 502
    error_code = "seatunnel_unavailable"


# Mapping SeaTunnel error patterns → root-cause hint. Operator-facing message
# (Vietnamese, since the platform's audience is Vietnamese banks). Patterns
# checked top-down; first match wins.
_ERROR_HINTS: list[tuple[str, str]] = [
    (
        r"OutOfMemoryError:?\s*Metaspace",
        "SeaTunnel JVM Metaspace OOM (classloader leak sau nhiều job). "
        "Fix nhanh: `docker restart dp_seatunnel`. Fix triệt để đã ship "
        "2026-05-26: JAVA_OPTS Metaspace tuning + history-job-expire=60.",
    ),
    (
        "invalid input syntax for type timestamp: \"\"",
        "Watermark rỗng ở first run — column timestamp nhưng watermark "
        "default `''`. Đã có fix `_substitute_placeholders` strip clause "
        "(2026-05-26); nếu vẫn lỗi, kiểm tra `last_sync_state.tables` "
        "có chứa empty string string thay vì missing key không.",
    ),
    (
        "Unable to create a source for identifier 'Jdbc'",
        "JDBC source factory init failed — SeaTunnel đang introspect SQL "
        "source trước khi chạy. Với Oracle thường do cột object/STRUCT như "
        "SDO_GEOMETRY/XMLTYPE hoặc SQL không parse được; với PostgreSQL "
        "thường do `getMetaData()` từ chối query. Đọc Caused-by trong "
        "`docker logs dp_seatunnel` để tìm root SQL error.",
    ),
    (
        "Unable to create a sink for identifier 'Iceberg'",
        "Iceberg sink init failed — kiểm tra `catalog-impl` = "
        "`org.apache.iceberg.rest.RESTCatalog`, jars iceberg-aws + bundle "
        "trong /opt/seatunnel/plugins/iceberg/lib/, Lakekeeper REST endpoint "
        "(`uri` + `warehouse` + `token` nếu auth bật) reachable từ container "
        "dp_seatunnel, MinIO endpoint reachable.",
    ),
    (
        "Connection refused",
        "Network: SeaTunnel không reach được source/sink. Verify hostname "
        "resolve trong network compose (dùng container name, KHÔNG localhost).",
    ),
    (
        "password authentication failed",
        "Sai password source/sink — kiểm tra encrypted_password trong "
        "connections, hoặc rotate-key flow bị đứt giữa chừng.",
    ),
    (
        "Table .* does not exist",
        "Source table không tồn tại — kiểm tra `source_schema.source_table` "
        "trong pipeline_tables, hoặc user DB chưa được GRANT SELECT.",
    ),
]


def _diagnose_seatunnel_error(message: str) -> Optional[str]:
    """Return a Vietnamese hint matching the first known error pattern.

    Goal: operator hiểu root cause + biết file/log nào để check, KHÔNG cần
    hỏi developer mỗi lần. (Feedback 2026-05-26: surface errors clearly.)
    """
    import re as _re
    for pattern, hint in _ERROR_HINTS:
        if _re.search(pattern, message):
            return hint
    return None


class SeaTunnelClient:
    """Async REST client cho SeaTunnel Zeta engine.

    Endpoints (SeaTunnel 2.3.8):
    - POST /hazelcast/rest/maps/submit-job?jobName=...&isStartWithSavePoint=false
        body: HOCON config (text/plain) → trả {"jobId": "...", "jobName": "..."}
    - GET  /hazelcast/rest/maps/job-info/{jobId}
        → {"jobId","jobName","jobStatus","createTime","jobDag","metrics":{...}}
    - GET  /hazelcast/rest/maps/finished-jobs/FINISHED  (optional fallback)
    """

    def __init__(
        self,
        base_url: Optional[str] = None,
        client: Optional[httpx.AsyncClient] = None,
        timeout: Optional[float] = None,
        *,
        submit_timeout: Optional[float] = None,
    ):
        self.base_url = (base_url or settings.SEATUNNEL_API_URL).rstrip("/")
        self._timeout = (
            timeout if timeout is not None else settings.SEATUNNEL_HTTP_TIMEOUT
        )
        # Timeout riêng (dài) cho submit-job — save-mode tạo N bảng Iceberg hoặc
        # OracleCatalog.getTable() chặn đồng bộ. Mặc định lấy từ settings; nếu
        # caller override `timeout` thủ công thì dùng max(timeout, default) để
        # không vô tình rút ngắn.
        base_submit = (
            submit_timeout
            if submit_timeout is not None
            else settings.SEATUNNEL_SUBMIT_TIMEOUT
        )
        self._submit_timeout = (
            base_submit if timeout is None else max(timeout, base_submit)
        )
        self._client = client or httpx.AsyncClient(timeout=self._timeout)
        self._owns_client = client is None

    async def aclose(self) -> None:
        if self._owns_client:
            await self._client.aclose()

    async def __aenter__(self) -> "SeaTunnelClient":
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        await self.aclose()

    # ─── submit ──────────────────────────────────────────────────────────
    async def submit_job(self, hocon: str, job_name: str) -> str:
        """POST HOCON config. Trả `jobId` (string)."""
        url = f"{self.base_url}/hazelcast/rest/maps/submit-job"
        params = {"jobName": job_name, "isStartWithSavePoint": "false"}
        # Submit CHẶN trong khi SeaTunnel xử lý save-mode / OracleCatalog
        # metadata. Giữ connect timeout ngắn (`self._timeout`) để fail-fast khi
        # SeaTunnel chết, nhưng cho read timeout dài (`self._submit_timeout`).
        # Nếu client được inject sẵn (test) thì giữ timeout của client.
        submit_timeout = (
            httpx.Timeout(self._submit_timeout, connect=self._timeout)
            if self._owns_client
            else httpx.USE_CLIENT_DEFAULT
        )
        try:
            resp = await self._client.post(
                url,
                params=params,
                content=hocon.encode("utf-8"),
                headers={"Content-Type": "application/json"},
                timeout=submit_timeout,
            )
        except (httpx.ReadTimeout, httpx.PoolTimeout, httpx.ConnectTimeout) as e:
            cls = type(e).__name__
            logger.error("seatunnel_timeout", error_class=cls)
            raise SeaTunnelClientError(
                f"BATCH_SUBMIT_UNCONFIRMED: SeaTunnel submit timeout "
                f"sau {self._submit_timeout}s ({cls}). "
                "Job có thể đã được tạo; cần xác minh job hiện có trước khi gửi lại."
            ) from e
        except httpx.HTTPError as e:
            logger.error("seatunnel_http_error", error=str(e), url=url)
            raise SeaTunnelClientError(
                humanize_infra_error(
                    str(e) or type(e).__name__, action="Gửi job sync (SeaTunnel)"
                )
            ) from e

        if resp.status_code >= 400:
            # Parse SeaTunnel error payload `{"status":"fail","message":"..."}`
            # for a cleaner top-line, then append a hint mapping common error
            # codes → likely root cause (operator KHÔNG cần đọc server logs để
            # hiểu lỗi gốc). Falls back to raw text if not JSON.
            msg = resp.text[:500]
            try:
                payload = resp.json()
                if isinstance(payload, dict) and payload.get("message"):
                    msg = str(payload["message"])
            except ValueError:
                pass
            hint = _diagnose_seatunnel_error(msg)
            raise SeaTunnelClientError(
                f"SeaTunnel submit-job HTTP {resp.status_code}: {msg}"
                + (f"\n→ Gợi ý: {hint}" if hint else "")
                + "\n→ Server logs: `docker logs dp_seatunnel --tail 100`"
            )
        try:
            payload = resp.json()
        except ValueError as e:
            raise SeaTunnelClientError(
                f"SeaTunnel submit-job response không phải JSON: {e}"
            ) from e

        # SeaTunnel 2.3.x trả `{"jobId": "<long_string>", "jobName": "..."}`
        job_id = payload.get("jobId")
        if not job_id:
            raise SeaTunnelClientError(
                f"SeaTunnel submit-job thiếu jobId: {payload}"
            )
        return str(job_id)

    # ─── poll ────────────────────────────────────────────────────────────
    async def get_job_info(self, job_id: str) -> dict[str, Any]:
        """Trả `{"status": str, "metrics": dict, "raw": dict}`.

        `status` chuẩn hóa thành: SCHEDULED|RUNNING|FAILING|FAILED|
        CANCELING|CANCELED|FINISHED|UNKNOWN.

        `metrics` cố parse `SourceReceivedCount` / `SinkWriteCount`.
        Nếu schema khác (giữa các minor version), giữ raw để caller debug.
        """
        url = f"{self.base_url}/hazelcast/rest/maps/job-info/{job_id}"
        try:
            resp = await self._client.get(url)
        except (httpx.ReadTimeout, httpx.PoolTimeout, httpx.ConnectTimeout) as e:
            cls = type(e).__name__
            raise SeaTunnelClientError(
                f"SeaTunnel job-info timeout ({cls}) — JVM có thể stuck "
                "(Metaspace OOM hoặc full GC). Check `docker logs "
                "dp_seatunnel | grep -i Metaspace`."
            ) from e
        except httpx.HTTPError as e:
            logger.error("seatunnel_jobinfo_http_error", error=str(e), url=url)
            raise SeaTunnelClientError(
                humanize_infra_error(
                    str(e) or type(e).__name__, action="Lấy trạng thái job (SeaTunnel)"
                )
            ) from e

        if resp.status_code == 404:
            # Job đã hoàn thành và bị evict khỏi running list →
            # caller có thể fallback sang finished-jobs endpoint nếu cần.
            return {"status": "UNKNOWN", "metrics": {}, "raw": {}}
        if resp.status_code >= 400:
            raise SeaTunnelClientError(
                f"SeaTunnel job-info HTTP {resp.status_code}: {resp.text[:200]}"
            )

        try:
            raw = resp.json()
        except ValueError as e:
            raise SeaTunnelClientError(
                f"SeaTunnel job-info response không phải JSON: {e}"
            ) from e

        status = str(raw.get("jobStatus") or "UNKNOWN").upper()
        raw_metrics = raw.get("metrics") or {}
        metrics = _extract_row_metrics(raw_metrics) if raw_metrics else {}
        table_metrics = _extract_table_sink_metrics(
            raw_metrics, job_dag=raw.get("jobDag")
        )
        return {
            "status": status,
            "metrics": metrics,
            "table_metrics": table_metrics,
            "raw": raw,
        }

    async def list_running_jobs(self, *, strict: bool = False) -> list[dict[str, Any]]:
        """List running jobs: `[{jobId, jobName, jobStatus, createTime}, ...]`.

        [2026-06-15] Dùng `/hazelcast/rest/maps/running-jobs` (v1 REST). LƯU Ý:
        endpoint v2 `/running-jobs` + `/overview` BỊ TREO (disconnect) trong
        SeaTunnel 2.3.13 — KHÔNG dùng. Endpoint này cấp cho orphan-job reaper
        để dọn zombie job (pipeline đã xoá/redeploy nhưng job cũ còn chạy →
        loop fetch-error spam → bão hoà cluster). Trả [] nếu lỗi (caller skip)."""
        url = f"{self.base_url}/hazelcast/rest/maps/running-jobs"
        try:
            resp = await self._client.get(url)
            if resp.status_code >= 400:
                if strict:
                    raise SeaTunnelClientError(f"SeaTunnel running-jobs HTTP {resp.status_code}")
                return []
            data = resp.json()
        except (httpx.HTTPError, ValueError) as e:
            if strict:
                raise SeaTunnelClientError("Không xác minh được danh sách SeaTunnel jobs") from e
            logger.warning("seatunnel_list_running_jobs_failed", error=str(e))
            return []
        if strict and (not isinstance(data, list) or any(
            not isinstance(item, dict) or not str(item.get("jobId") or "").strip()
            for item in data
        )):
            raise SeaTunnelClientError("SeaTunnel running-jobs trả response không hợp lệ")
        out: list[dict[str, Any]] = []
        for j in data if isinstance(data, list) else []:
            out.append(
                {
                    "jobId": str(j.get("jobId") or ""),
                    "jobName": str(j.get("jobName") or ""),
                    "jobStatus": str(j.get("jobStatus") or ""),
                    "createTime": str(j.get("createTime") or ""),
                }
            )
        return out

    async def stop_job_confirmed(self, job_id: str, *, timeout_s: float = 15.0) -> dict[str, Any]:
        """A stop request is complete only after a terminal state or verified absence.

        HTTP failures are never interpreted as a stopped writer. An evicted job
        can be absent from history, so UNKNOWN requires a successful, typed
        running-jobs response before it is considered absent on this cluster.
        """
        import asyncio
        import time

        result = await self.stop_job(job_id)
        if not isinstance(result, dict) or (
            result.get("ok") is not True and result.get("http") != 404
        ):
            # SeaTunnel answers a stop for a job that already ended with a
            # 4xx that is not reliably 404. Raising on that alone made a job
            # that had FAILED on its own unstoppable in the engine's eyes: a
            # retry that has to clear its previous attempt's slot, a pause or a
            # delete all refused forever. The refusal proves nothing either
            # way, so the job's own state decides — the same evidence the
            # polling below accepts.
            info = await self.get_job_info(job_id)
            state = info.get("status")
            if state in {"FINISHED", "FAILED", "CANCELED", "CANCELLED"}:
                return {"ok": True, "status": state}
            if state == "UNKNOWN":
                running = await self.list_running_jobs(strict=True)
                if not any(str(item.get("jobId")) == str(job_id) for item in running):
                    return {"ok": True, "status": "ABSENT"}
            raise SeaTunnelClientError(
                f"Không dừng được job {job_id}; engine chưa xác nhận (status={state})"
            )
        deadline = time.monotonic() + timeout_s
        while True:
            info = await self.get_job_info(job_id)
            state = info.get("status")
            if state in {"FINISHED", "FAILED", "CANCELED", "CANCELLED"}:
                return {"ok": True, "status": state}
            if state == "UNKNOWN":
                running = await self.list_running_jobs(strict=True)
                if not any(str(item.get("jobId")) == str(job_id) for item in running):
                    return {"ok": True, "status": "ABSENT"}
            if time.monotonic() >= deadline:
                raise SeaTunnelClientError(f"Job {job_id} chưa dừng (status={state})")
            await asyncio.sleep(0.25)

    # ─── stop (Phase 3.4) ────────────────────────────────────────────────
    async def stop_job(self, job_id: str) -> dict[str, Any]:
        """POST stop-job (graceful cancel). SeaTunnel 2.3.8 API:
        `POST /hazelcast/rest/maps/stop-job` body `{"jobId":"...","isStopWithSavePoint":false}`.

        Idempotent: nếu job đã FINISHED/CANCELED, SeaTunnel trả 4xx — bắt
        làm soft-error (best-effort) thay vì raise, vì caller chỉ cần đảm
        bảo job không còn chạy.
        """
        url = f"{self.base_url}/hazelcast/rest/maps/stop-job"
        body = {"jobId": str(job_id), "isStopWithSavePoint": False}
        try:
            resp = await self._client.post(
                url,
                json=body,
                headers={"Content-Type": "application/json"},
            )
        except httpx.HTTPError as e:
            logger.error("seatunnel_stop_http_error", error=str(e), url=url)
            raise SeaTunnelClientError(
                humanize_infra_error(
                    str(e) or type(e).__name__, action="Dừng job (SeaTunnel)"
                )
            ) from e

        if resp.status_code >= 400:
            # Job có thể đã terminal; log và trả ok=False để caller biết
            logger.warning(
                "seatunnel_stop_soft_fail",
                job_id=job_id,
                http=resp.status_code,
                body=resp.text[:200],
            )
            return {"ok": False, "http": resp.status_code, "body": resp.text[:200]}
        return {"ok": True}


# ─── Helpers ──────────────────────────────────────────────────────────────

# SeaTunnel trả metrics dạng nested JSON, key có dạng
# "TableSourceReader#0.SourceReceivedCount". Tổng tất cả entry chứa từ khóa.
_SOURCE_KEYS = ("SourceReceivedCount", "SourceReadCount")
_SINK_KEYS = ("SinkWriteCount",)
_ERROR_KEYS = ("SinkErrorCount", "SourceErrorCount")
_SOURCE_BYTES_KEYS = ("SourceReceivedBytes", "SourceReadBytes")
_SINK_BYTES_KEYS = ("SinkWriteBytes",)


def _sum_keys(metrics: dict[str, Any], needles: tuple[str, ...]) -> int:
    total = 0
    for k, v in metrics.items():
        if not isinstance(k, str):
            continue
        if any(n in k for n in needles):
            try:
                total += int(v)
            except (TypeError, ValueError):
                continue
    return total


def _extract_row_metrics(metrics: dict[str, Any]) -> dict[str, int]:
    """Best-effort sum theo key prefix. Trả 0 nếu không match.

    Phase 3.4: thêm `bytes_read/bytes_written`. Một số driver SeaTunnel
    không expose bytes metrics → 0 là acceptable (FE fallback hiện '—').
    """
    if not isinstance(metrics, dict):
        return {
            "rows_read": 0,
            "rows_written": 0,
            "rows_errored": 0,
            "bytes_read": 0,
            "bytes_written": 0,
        }
    return {
        "rows_read": _sum_keys(metrics, _SOURCE_KEYS),
        "rows_written": _sum_keys(metrics, _SINK_KEYS),
        "rows_errored": _sum_keys(metrics, _ERROR_KEYS),
        "bytes_read": _sum_keys(metrics, _SOURCE_BYTES_KEYS),
        "bytes_written": _sum_keys(metrics, _SINK_BYTES_KEYS),
    }


_SINK_ORDINAL_RE = re.compile(r"^Sink\[(\d+)]\.", re.IGNORECASE)
_SOURCE_ORDINAL_RE = re.compile(r"^Source\[(\d+)]\.", re.IGNORECASE)


def sink_metric_is_complete(metric: dict[str, Any]) -> bool:
    """Whether a sink's own counters prove it finished writing.

    ``committed == written`` only means "done" when a single vertex owns the
    table. A discrete partition fan-out has several sink vertices whose counters
    are summed here, and a mid-run sum can satisfy that equality while other
    writers are still streaming — freezing the table as ``success`` at a partial
    count. With more than one writer, only the job's terminal status may say a
    table is complete.

    Shared by the live progress updater (`update_table_runs_progress`) and the
    terminal classifier (`classify_table_status`) so the two cannot drift.
    """
    if int(metric.get("writers") or 1) > 1:
        return False
    written = int(metric.get("rows_written") or 0)
    committed = int(metric.get("rows_committed") or 0)
    return written > 0 and committed == written


def _metric_int(value: Any) -> int:
    try:
        return max(0, int(float(value)))
    except (TypeError, ValueError):
        return 0


def _single_physical_target_dag(job_dag: Any) -> Optional[tuple[str, int]]:
    """Prove that every source feeds the same physical table directly.

    A bare ``default.default.default`` source counter has no table identity.
    Only a complete source-to-sink DAG with one destination can supply it;
    incomplete graphs, transforms and multiple targets stay unattributed.
    """
    if not isinstance(job_dag, dict):
        return None
    raw_vertices = job_dag.get("vertexInfoMap")
    groups = job_dag.get("pipelineEdges")
    if not isinstance(raw_vertices, list) or not isinstance(groups, dict):
        return None
    vertices = {str(v.get("vertexId")): v for v in raw_vertices if isinstance(v, dict)}
    if not vertices or len(vertices) != len(raw_vertices) or "None" in vertices:
        return None
    sources, sinks, paths = set(), set(), set()
    for key, vertex in vertices.items():
        kind = str(vertex.get("type") or "").casefold()
        if kind == "source":
            sources.add(key)
        elif kind == "sink":
            target_paths = vertex.get("tablePaths")
            if not isinstance(target_paths, list) or len(target_paths) != 1 or not isinstance(target_paths[0], str):
                return None
            path = target_paths[0].strip().casefold()
            if not path or path == "default.default.default" or "." not in path:
                return None
            paths.add(path)
            sinks.add(key)
        else:
            return None
    if not sources or not sinks or len(paths) != 1:
        return None
    covered_sources, covered_sinks = set(), set()
    for group in groups.values():
        for edge in group if isinstance(group, list) else [group]:
            if not isinstance(edge, dict):
                return None
            source, sink = str(edge.get("inputVertexId")), str(edge.get("targetVertexId"))
            if source not in sources or sink not in sinks:
                return None
            covered_sources.add(source)
            covered_sinks.add(sink)
    if covered_sources != sources or covered_sinks != sinks:
        return None
    return next(iter(paths)), len(sinks)


def _nonnegative_counter(value: Any) -> Optional[int]:
    if type(value) is int:
        return value if value >= 0 else None
    if isinstance(value, str) and re.fullmatch(r"[0-9]+", value.strip()):
        return int(value.strip())
    return None


def _extract_table_sink_metrics(
    metrics: dict[str, Any],
    *,
    job_dag: Optional[dict[str, Any]] = None,
) -> dict[str, dict[str, int | str]]:
    """Extract exact per-sink counters exposed by SeaTunnel ZetaEngine.

    SeaTunnel 2.3.x nests these counters under maps such as::

        TableSinkWriteCount = {
          "Sink[1].coe_gold_zone.BI_SCHEMA_TABLE": "300"
        }

    The old implementation only consumed aggregate ``SinkWriteCount`` and
    later split it equally across every table.  Keep both ordinal and physical
    table name so orchestration can match metrics even when a versioned sink
    table is used.

    A discrete-partitioned table (see ``codegen/partition_values.py``) fans out
    into several reader/writer pairs that all append to one physical table, so
    counters are accumulated per table rather than overwritten.
    """
    if not isinstance(metrics, dict):
        return {}

    groups = {
        "rows_written": metrics.get("TableSinkWriteCount"),
        "rows_committed": metrics.get("TableSinkCommittedCount"),
        "bytes_written": metrics.get("TableSinkWriteBytes"),
        "bytes_committed": metrics.get("TableSinkCommittedBytes"),
        "sink_qps": metrics.get("TableSinkWriteQPS"),
    }
    result: dict[str, dict[str, int | str]] = {}
    writer_ordinals: dict[str, set[int]] = {}
    for field, values in groups.items():
        if not isinstance(values, dict):
            continue
        for path, value in values.items():
            if not isinstance(path, str) or path == "default.default.default":
                continue
            match = _SINK_ORDINAL_RE.match(path)
            # Zeta only prefixes the vertex when a job has more than one sink.
            # A single-sink job reports a bare `<database>.<table>`, which is a
            # real counter — dropping it left the whole table unattributed, so
            # its zeros then read as a zero-row load downstream. A path with no
            # separator at all names no table and stays rejected.
            if match is None and "." not in path:
                continue
            ordinal = int(match.group(1)) if match else 0
            table = path.rsplit(".", 1)[-1]
            key = table.casefold()
            item = result.setdefault(
                key,
                {
                    "sink_table": table,
                    "ordinal": ordinal,
                    "rows_written": 0,
                    "rows_committed": 0,
                    "bytes_written": 0,
                    "bytes_committed": 0,
                    "sink_qps": 0,
                    "rows_read": 0,
                    "source_qps": 0,
                    "source_attributed": False,
                    # This item only exists when a physical TableSink* path
                    # was present, including an exact zero counter.
                    "sink_attributed": True,
                    # A committed counter exists for this table. Under a task
                    # failover the written counter also counts the attempt that
                    # was thrown away (30 written / 20 committed, 30/09).
                    "committed_attributed": False,
                    # How many sink vertices write this table. A discrete
                    # fan-out has several; consumers must not read a mid-run
                    # aggregate as a per-writer completion signal.
                    "writers": 0,
                },
            )
            item[field] = int(item[field]) + _metric_int(value)
            if field == "rows_committed":
                item["committed_attributed"] = True
            # Several writers on one table: keep the lowest ordinal so
            # ordinal-based fallback attribution stays deterministic.
            item["ordinal"] = min(int(item["ordinal"]), ordinal)
            writer_ordinals.setdefault(key, set()).add(ordinal)

    for key, ordinals in writer_ordinals.items():
        result[key]["writers"] = len(ordinals)

    # JDBC query sources expose anonymous table paths.  SeaTunnel 2.3.13 has
    # another sharp edge: TableSourceReceivedCount may label those anonymous
    # counters with Source[N] values that do *not* agree with jobDag's
    # Source[N] vertices (observed live with Source[1]/Source[2] swapped while
    # both physical sink counters were correct).  Treat the physical sink
    # counters as the anchor.  First pair unique equal counts, then use a
    # single remaining one-to-one pair.  Only named source paths may safely
    # fall back to ordinal/jobDag attribution.
    by_ordinal = {int(item["ordinal"]): item for item in result.values()}
    source_to_sink = _source_sink_map_from_job_dag(job_dag)
    source_stats: dict[int, dict[str, Any]] = {}
    for field, values in (
        ("rows_read", metrics.get("TableSourceReceivedCount")),
        ("source_qps", metrics.get("TableSourceReceivedQPS")),
    ):
        if not isinstance(values, dict):
            continue
        for path, value in values.items():
            if not isinstance(path, str) or path == "default.default.default":
                continue
            match = _SOURCE_ORDINAL_RE.match(path)
            anonymous_jdbc_path = path.casefold().endswith(
                ".default.default.default"
            )
            if not match:
                continue
            source_ordinal = int(match.group(1))
            stat = source_stats.setdefault(
                source_ordinal,
                {"rows_read": 0, "source_qps": 0, "anonymous": True},
            )
            stat[field] = _metric_int(value)
            stat["anonymous"] = bool(stat["anonymous"] and anonymous_jdbc_path)

    # A sink may be fed by more than one source (discrete partition fan-out),
    # so an assignment is a list of source ordinals whose counts are summed.
    assignments: dict[str, list[int]] = {}
    used_sources: set[int] = set()

    # Exact count pairing is trustworthy only when the value is unique on
    # both sides.  Duplicate-sized tables stay unattributed instead of being
    # silently swapped.
    sink_count_frequency: dict[int, int] = {}
    source_count_frequency: dict[int, int] = {}
    for item in result.values():
        count = int(item["rows_written"])
        if count > 0:
            sink_count_frequency[count] = sink_count_frequency.get(count, 0) + 1
    for stat in source_stats.values():
        count = int(stat["rows_read"])
        if count > 0:
            source_count_frequency[count] = source_count_frequency.get(count, 0) + 1
    for sink_key, item in result.items():
        count = int(item["rows_written"])
        if (
            count <= 0
            or sink_count_frequency.get(count) != 1
            or source_count_frequency.get(count) != 1
        ):
            continue
        source_ordinal = next(
            ordinal
            for ordinal, stat in source_stats.items()
            if int(stat["rows_read"]) == count
        )
        assignments[sink_key] = [source_ordinal]
        used_sources.add(source_ordinal)

    # Named sources retain deterministic topology/ordinal mapping. Anonymous
    # sources deliberately do not: their Source[N] labels are the live bug
    # this code protects against.
    for source_ordinal, stat in source_stats.items():
        if source_ordinal in used_sources or bool(stat["anonymous"]):
            continue
        mapped_sink = source_to_sink.get(source_ordinal)
        target_item = result.get(mapped_sink) if mapped_sink else by_ordinal.get(
            source_ordinal
        )
        if target_item is None:
            continue
        sink_key = str(target_item["sink_table"]).casefold()
        if sink_key not in assignments:
            assignments[sink_key] = [source_ordinal]
            used_sources.add(source_ordinal)

    # Once all unambiguous pairs are removed, a sole remaining sink absorbs
    # every remaining source. With one target left there is nowhere else those
    # rows could have gone, whether that is the classic single leftover pair
    # (two tiny tables finish first while one large table keeps running) or a
    # discrete-partitioned table read by several readers at once.
    remaining_sinks = [key for key in result if key not in assignments]
    remaining_sources = [
        ordinal for ordinal in source_stats if ordinal not in used_sources
    ]
    if len(remaining_sinks) == 1 and remaining_sources:
        assignments[remaining_sinks[0]] = remaining_sources

    for sink_key, source_ordinals in assignments.items():
        target_item = result[sink_key]
        stats = [source_stats[ordinal] for ordinal in source_ordinals]
        target_item["rows_read"] = sum(int(stat["rows_read"]) for stat in stats)
        target_item["source_qps"] = sum(int(stat["source_qps"]) for stat in stats)
        target_item["source_attributed"] = True

    # A one-table fan-out can expose a bare aggregate source path even though
    # its DAG has several Source[N] vertices. This is independently measured
    # source evidence, not the sink-derived rows_read display fallback.
    layout = _single_physical_target_dag(job_dag)
    written_paths = groups["rows_written"]
    physical_paths = {
        _SINK_ORDINAL_RE.sub("", path).casefold()
        for path in written_paths if isinstance(path, str)
    } if isinstance(written_paths, dict) else set()
    single_target = layout is not None and len(result) == 1 and physical_paths == {layout[0]}
    if single_target:
        # Writer topology is known even when source counters are absent.
        item = next(iter(result.values()))
        item["writers"] = max(int(item["writers"]), layout[1])
    raw_sources = metrics.get("TableSourceReceivedCount")
    if isinstance(raw_sources, dict) and "default.default.default" in raw_sources:
        # Mixed bare/named counters have ambiguous coverage; never attribute
        # only their named subset while silently dropping the bare part.
        for item in result.values():
            item["source_attributed"] = False
        source_count = _nonnegative_counter(raw_sources["default.default.default"])
        job_source = _nonnegative_counter(metrics.get("SourceReceivedCount"))
        if (
            single_target
            and set(raw_sources) == {"default.default.default"}
            and source_count is not None
            and ("SourceReceivedCount" not in metrics or job_source == source_count)
        ):
            item = next(iter(result.values()))
            item["rows_read"] = source_count
            item["source_attributed"] = True
            item["source_attribution_provenance"] = "job_dag_single_physical_target"

    for item in result.values():
        if int(item["rows_read"]) <= 0 and not item["source_attributed"]:
            item["rows_read"] = int(item["rows_written"])
            item["source_qps"] = int(item["sink_qps"])
    return result


def _source_sink_map_from_job_dag(
    job_dag: Optional[dict[str, Any]],
) -> dict[int, str]:
    """Return ``source ordinal -> physical sink casefold`` from Zeta DAG."""
    if not isinstance(job_dag, dict):
        return {}
    raw_vertices = job_dag.get("vertexInfoMap")
    if not isinstance(raw_vertices, list):
        return {}
    vertices: dict[str, dict[str, Any]] = {
        str(v.get("vertexId")): v for v in raw_vertices if isinstance(v, dict)
    }
    raw_edges = job_dag.get("pipelineEdges")
    if not isinstance(raw_edges, dict):
        return {}

    mapped: dict[int, str] = {}
    for edge_group in raw_edges.values():
        edges = edge_group if isinstance(edge_group, list) else [edge_group]
        for edge in edges:
            if not isinstance(edge, dict):
                continue
            source = vertices.get(str(edge.get("inputVertexId")))
            sink = vertices.get(str(edge.get("targetVertexId")))
            if not source or not sink:
                continue
            if str(source.get("type", "")).casefold() != "source":
                continue
            if str(sink.get("type", "")).casefold() != "sink":
                continue
            match = re.search(
                r"Source\[(\d+)]", str(source.get("vertexName") or ""), re.I
            )
            paths = sink.get("tablePaths")
            if not match or not isinstance(paths, list) or not paths:
                continue
            table = str(paths[0]).rsplit(".", 1)[-1]
            if table:
                mapped[int(match.group(1))] = table.casefold()
    return mapped
