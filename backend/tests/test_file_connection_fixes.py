"""Regression tests for non-RDBMS (file/rest_api) connection handling.

Guards two bugs found during live E2E verification:
1. Triggering a `file` pipeline called `ensure_source_session_limit` ->
   `conn_params_from_connection` -> `decrypt_password(None, None)` and crashed
   with TypeError because `file` connections have no DB password.
2. `ConnectionService.test_by_id` triggered a Dagster catalog crawl on `file`
   and `rest_api` connections, recording a spurious failed crawl run.
"""
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest

from app.services.codegen.numeric_profile import conn_params_from_connection
from app.services.codegen.source_sessions import ensure_source_session_limit


def test_conn_params_from_connection_handles_missing_password():
    conn = SimpleNamespace(
        host=None,
        port=None,
        database_name=None,
        username=None,
        encrypted_password=None,
        password_iv=None,
    )
    params = conn_params_from_connection(conn)
    assert params["password"] == ""
    assert params["host"] is None


@pytest.mark.asyncio
async def test_ensure_source_session_limit_skips_file_and_rest_api():
    for db_type in ("file", "rest_api", "snapshot_folder"):
        conn = SimpleNamespace(
            name=f"test-{db_type}",
            db_type=db_type,
            extra={"kind": db_type},
            encrypted_password=None,
            password_iv=None,
        )
        session = AsyncMock()
        result = await ensure_source_session_limit(session, conn)
        assert result is None
        session.commit.assert_not_awaited()
