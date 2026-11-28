"""Dagster GraphQL client (M2-D).

Wrap 3 thao tác cần cho Pipeline Studio:
- launch_run(job_name, run_config) → dagster_run_id
- get_run_status(run_id) → {"status", "startTime", "endTime"}
- get_run_logs(run_id, cursor=None) → [{"timestamp", "level", "message"}]

QUY TẮC:
- KHÔNG raise HTTPException ở tầng client — service layer convert thành AppException.
- Mọi lỗi protocol/parse → raise `DagsterClientError` (subclass AppException 502).
- Reuse 1 `httpx.AsyncClient` cho mỗi instance; caller chịu trách nhiệm `aclose()`
  (hoặc dùng async context manager).
"""
from __future__ import annotations

from typing import Any, Optional

import httpx
import structlog

from app.core.config import settings
from app.core.exceptions import AppException

logger = structlog.get_logger()


class DagsterClientError(AppException):
    """Lỗi giao tiếp Dagster (network, schema mismatch, GraphQL errors)."""

    status_code = 502
    error_code = "dagster_unavailable"


def _humanize_dagster_error(raw: str) -> str:
    """Map a raw Dagster/SQLAlchemy error blob → a short, actionable VN
    message (cause + how-to-fix). The full blob is logged separately for
    ops; the user NEVER sees a stack trace. [2026-05-29 error-clarity]"""
    low = (raw or "").lower()
    if (
        "server closed the connection" in low
        or "operationalerror" in low
        or "psycopg2" in low
    ):
        return (
            "Dagster tạm thời mất kết nối tới CSDL nội bộ (PG) khi khởi chạy "
            "run — thường do connection bị idle quá lâu. Hãy bấm Chạy lại "
            "(thường thành công ngay). Nếu lặp lại nhiều lần: "
            "docker compose restart dagster-webserver."
        )
    if "could not connect to server" in low or "connection refused" in low:
        return (
            "Dagster không kết nối được tới CSDL nội bộ (PG). Kiểm tra "
            "container postgres còn chạy: docker compose ps postgres."
        )
    if "timeout" in low or "timed out" in low:
        return (
            "Dagster phản hồi quá chậm khi khởi chạy run (timeout). Thử lại; "
            "nếu lặp lại, kiểm tra tải/log của dagster-webserver."
        )
    # Unknown root cause — clean generic + pointer to logs, NO stack trace.
    snippet = raw.strip().splitlines()[0][:160] if raw and raw.strip() else ""
    base = (
        "Dagster gặp lỗi nội bộ khi khởi chạy run. Thử lại; nếu lặp lại, xem "
        "log: docker compose logs --tail=100 dagster-webserver."
    )
    return f"{base} (chi tiết: {snippet})" if snippet else base


_LAUNCH_RUN_MUTATION = """
mutation LaunchRun($executionParams: ExecutionParams!) {
  launchRun(executionParams: $executionParams) {
    __typename
    ... on LaunchRunSuccess { run { runId status } }
    ... on RunConfigValidationInvalid { errors { message reason } }
    ... on PythonError { message stack }
    ... on InvalidStepError { invalidStepKey }
  }
}
"""

_RUN_STATUS_QUERY = """
query RunStatus($runId: ID!) {
  runOrError(runId: $runId) {
    __typename
    ... on Run { runId status startTime endTime }
    ... on RunNotFoundError { message }
    ... on PythonError { message }
  }
}
"""

_TERMINATE_RUN_MUTATION = """
mutation TerminateRun($runId: String!) {
  terminateRun(runId: $runId) {
    __typename
    ... on TerminateRunSuccess { run { runId status } }
    ... on TerminateRunFailure { message }
    ... on RunNotFoundError { message }
    ... on PythonError { message }
  }
}
"""

# logsForRun is the standard Dagster GraphQL surface for fetching event logs
# scoped to a single run. Pagination via `cursor`.
_RUN_LOGS_QUERY = """
query RunLogs($runId: ID!, $cursor: String) {
  logsForRun(runId: $runId, afterCursor: $cursor) {
    __typename
    ... on EventConnection {
      cursor
      events {
        __typename
        ... on MessageEvent { timestamp level message }
      }
    }
    ... on RunNotFoundError { message }
    ... on PythonError { message }
  }
}
"""


class DagsterClient:
    def __init__(
        self,
        url: Optional[str] = None,
        client: Optional[httpx.AsyncClient] = None,
        timeout: Optional[float] = None,
    ):
        self.url = url or settings.DAGSTER_GRAPHQL_URL
        self._timeout = timeout if timeout is not None else settings.DAGSTER_HTTP_TIMEOUT
        self._client = client or httpx.AsyncClient(timeout=self._timeout)
        self._owns_client = client is None

    async def aclose(self) -> None:
        if self._owns_client:
            await self._client.aclose()

    async def __aenter__(self) -> "DagsterClient":
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        await self.aclose()

    # ─── Internal ────────────────────────────────────────────────────────
    async def _post(self, query: str, variables: dict[str, Any]) -> dict[str, Any]:
        try:
            resp = await self._client.post(
                self.url,
                json={"query": query, "variables": variables},
            )
        except httpx.HTTPError as e:
            logger.error("dagster_http_error", error=str(e), url=self.url)
            raise DagsterClientError(f"Không kết nối được Dagster: {e}") from e

        if resp.status_code >= 400:
            # Full body in structured log; UI message gets a stable hint when
            # we recognise common root causes so operators don't have to dig
            # into container logs. Bumped truncation 200→1500 — the underlying
            # psycopg2/SQLAlchemy traceback Dagster returns is usually 800+ chars
            # and the 200-char window cut it off right at "server ter…".
            body = resp.text
            logger.error(
                "dagster_http_error_body",
                status=resp.status_code,
                body=body,
                url=self.url,
            )
            # Full body already in the structured log above; the user gets a
            # short cause + remediation, never the raw stack.
            raise DagsterClientError(_humanize_dagster_error(body))
        try:
            payload = resp.json()
        except ValueError as e:
            raise DagsterClientError(f"Dagster response không phải JSON: {e}") from e

        if payload.get("errors"):
            raise DagsterClientError(
                f"GraphQL errors: {payload['errors']}"
            )
        return payload.get("data") or {}

    # ─── Public API ──────────────────────────────────────────────────────
    async def launch_run(
        self,
        job_name: str,
        run_config: dict[str, Any],
        tags: Optional[list[dict[str, str]]] = None,
    ) -> str:
        """Submit Dagster run. Trả `dagster_run_id`.

        `tags` (optional) gắn metadata để filter trong Dagster UI.
        """
        selector = {
            "repositoryLocationName": settings.DAGSTER_LOCATION_NAME,
            "repositoryName": settings.DAGSTER_REPOSITORY_NAME,
            "jobName": job_name,
        }
        run_input: dict[str, Any] = {
            "selector": selector,
            "runConfigData": run_config,
        }
        if tags:
            run_input["executionMetadata"] = {"tags": tags}

        data = await self._post(
            _LAUNCH_RUN_MUTATION, {"executionParams": run_input}
        )
        result = data.get("launchRun") or {}
        typename = result.get("__typename")
        if typename == "LaunchRunSuccess":
            run = result.get("run") or {}
            run_id = run.get("runId")
            if not run_id:
                raise DagsterClientError("LaunchRunSuccess thiếu runId")
            return run_id
        if typename == "RunConfigValidationInvalid":
            errs = result.get("errors") or []
            msg = "; ".join(e.get("message", "?") for e in errs) or "config invalid"
            raise DagsterClientError(f"Dagster run config invalid: {msg}")
        if typename == "PythonError":
            raw = result.get("message") or ""
            # Full message + stack to ops logs; humanized message to the user.
            logger.error(
                "dagster_launch_python_error",
                job=job_name, message=raw, stack=result.get("stack"),
            )
            raise DagsterClientError(_humanize_dagster_error(raw))
        if typename == "InvalidStepError":
            raise DagsterClientError(
                f"Dagster invalid step: {result.get('invalidStepKey')}"
            )
        raise DagsterClientError(f"launchRun unexpected typename: {typename}")

    async def get_run_status(self, run_id: str) -> dict[str, Any]:
        """Trả `{status, startTime, endTime}`. Raise nếu run không tồn tại."""
        data = await self._post(_RUN_STATUS_QUERY, {"runId": run_id})
        result = data.get("runOrError") or {}
        if result.get("__typename") != "Run":
            raise DagsterClientError(
                f"Run {run_id} không tồn tại hoặc không truy vấn được: {result}"
            )
        return {
            "status": result.get("status"),
            "startTime": result.get("startTime"),
            "endTime": result.get("endTime"),
        }

    async def terminate_run(self, run_id: str) -> dict[str, Any]:
        """Best-effort terminate Dagster run. Trả `{ok, status, message}`.
        KHÔNG raise nếu run đã terminal — chỉ log + ok=False."""
        data = await self._post(_TERMINATE_RUN_MUTATION, {"runId": run_id})
        result = data.get("terminateRun") or {}
        typename = result.get("__typename")
        if typename == "TerminateRunSuccess":
            run = result.get("run") or {}
            return {"ok": True, "status": run.get("status"), "message": None}
        msg = result.get("message") or f"terminateRun {typename}"
        logger.warning("dagster_terminate_soft_fail", run_id=run_id, message=msg)
        return {"ok": False, "status": None, "message": msg}

    async def get_run_logs(
        self, run_id: str, cursor: Optional[str] = None
    ) -> dict[str, Any]:
        """Trả `{cursor, events: [{timestamp, level, message}]}`."""
        data = await self._post(
            _RUN_LOGS_QUERY, {"runId": run_id, "cursor": cursor}
        )
        result = data.get("logsForRun") or {}
        typename = result.get("__typename")
        if typename != "EventConnection":
            raise DagsterClientError(
                f"logsForRun không trả được EventConnection: {result}"
            )
        events = []
        for e in result.get("events") or []:
            events.append(
                {
                    "timestamp": e.get("timestamp"),
                    "level": e.get("level"),
                    "message": e.get("message"),
                }
            )
        return {"cursor": result.get("cursor"), "events": events}
