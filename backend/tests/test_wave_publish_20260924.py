"""Tables a wave finished are published before the next wave starts.

24/09: TTS_CU_FULLLOAD_ALL loaded five tables completely in waves 1-2, then
wave 3 of 6 was refused by SingleStore (resource pool out of memory). The
run published only at its very end, so the five finished tables were thrown
away and had to be read from Oracle again. The operator chose per-wave
publishing over keeping every table on the same load date.
"""
import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

RUN_ID = "61ed5a2e-f24f-4a48-b050-1339b9b48856"


def _row(ordinal, sink, *, sync_mode="full_load", prior="running", version=2):
    return {
        "id": ordinal + 100,
        "ordinal": ordinal,
        "sink_table": sink,
        "prior_status": prior,
        "prior_rows_read": 0,
        "prior_rows_written": 0,
        "prior_bytes_read": 0,
        "prior_bytes_written": 0,
        "sync_mode": sync_mode,
        "sink_version": version,
        "source_schema_snapshot": None,
        "row_count_est": None,
    }


class _FakeConn:
    def __init__(self, rows):
        self.rows = rows
        self.executed: list[tuple[str, tuple]] = []

    async def fetch(self, sql, *args):
        return self.rows

    async def execute(self, sql, *args):
        self.executed.append((" ".join(sql.split()), args))

    async def fetchval(self, sql, *args):
        return "{}"

    async def close(self):
        pass

    def table_run_updates(self):
        return [
            args for sql, args in self.executed
            if sql.startswith("UPDATE pipeline_table_runs SET status=")
        ]


def _metric(rows):
    return {"rows_read": rows, "rows_written": rows, "rows_committed": rows}


def _ctx(logs):
    return SimpleNamespace(log=SimpleNamespace(
        info=lambda msg: logs.append(("info", msg)),
        warning=lambda msg: logs.append(("warning", msg)),
        error=lambda msg: logs.append(("error", msg)),
    ))


def _cfg():
    return SimpleNamespace(pipeline_run_id=RUN_ID)


async def _publish(st, logs, *, carried, table_metrics):
    await st._publish_finished_wave(
        _ctx(logs), _cfg(),
        seatunnel_job_id="42",
        wave_label="2/6",
        last_metrics={"rows_read": 5, "rows_written": 5},
        table_metrics=table_metrics,
        carried_table_metrics=carried,
        started_ts=0.0,
    )


def test_only_intermediate_waves_publish_early_and_before_handing_off():
    import orchestration.assets.seatunnel as st

    lines = Path(st.__file__).read_text().splitlines()
    flag = next(
        i for i, line in enumerate(lines)
        if line.strip() == "if last_status in _TERMINAL_OK and not is_last_wave:"
    )
    body = "\n".join(lines[flag:flag + 25])

    assert "await _publish_finished_wave(" in body
    assert body.index("await _publish_finished_wave(") < body.index("return {")

