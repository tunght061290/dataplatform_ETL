"""Snapshot SSH (HRM) on the Iceberg lake (25/09).

The SS loader wrote SingleStore through `LOAD DATA`; the lake loader streams
the same CSVs into Raw/Current/History Iceberg transactions. These tests pin
the parts that must behave exactly like SS — CSV rules, casting, DQ capture,
per-file isolation, reconciliation — plus the lake-only scheduling delay and
the Telegram switch. No test touches the catalog, StarRocks or SSH.
"""
from __future__ import annotations

import io
from datetime import date, datetime
from decimal import Decimal
from zoneinfo import ZoneInfo

import pytest
from pyiceberg.types import DateType, DecimalType, IntegerType, StringType, TimestampType

from app.services import snapshot_iceberg as ice
from app.services import snapshot_loader as loader
from app.services.snapshot_remote import RemoteFileState
from app.services.snapshot_contract import PreparedSnapshot, SnapshotTargetConfig
from app.services.snapshot_metadata import iceberg_type, to_iceberg


def _col(name, data_type, udt, precision="", scale="", length=""):
    return {"column_name": name, "data_type": data_type, "udt_name": udt,
            "numeric_precision": precision, "numeric_scale": scale,
            "character_maximum_length": length, "datetime_precision": ""}


META = [
    _col("id", "integer", "int4"),
    _col("wage", "numeric", "numeric"),
    _col("ngay", "date", "date"),
    _col("active", "boolean", "bool"),
    _col("ten", "character varying", "varchar", length="50"),
]


# ── types and values ──────────────────────────────────────────────────────

def test_metadata_types_map_to_iceberg_as_measured_on_hrm():
    assert [iceberg_type(m) for m in META] == [
        IntegerType(), DecimalType(38, 18), DateType(), StringType(), StringType(),
    ]
    assert iceberg_type(_col("k", "numeric", "numeric", "18", "2")) == DecimalType(18, 2)
    assert iceberg_type(_col("t", "timestamp without time zone", "timestamp")) == TimestampType()


@pytest.mark.parametrize(
    "value, meta, expected, code",
    [
        ("12", META[0], 12, None),
        ("3000000000", META[0], None, "OUT_OF_TARGET_RANGE"),  # int4 column
        ("25083500.1234567890123456", META[1], Decimal("25083500.123456789012345600"), None),
        ("1.1234567890123456789", META[1], None, "OUT_OF_TARGET_RANGE"),  # 19 decimals
        ("0218-05-01", META[2], None, "OUT_OF_TARGET_RANGE"),  # the real HRM DQ rows
        ("2026-09-25", META[2], date(2026, 9, 25), None),
        ("t", META[3], "t", None),
        ("", META[0], None, None),
        ("", META[4], "", None),
    ],
)
def test_values_cast_like_ss_and_misfits_become_dq(value, meta, expected, code):
    converted, issue = to_iceberg(value, meta)
    assert converted == expected
    assert (issue[0] if issue else None) == code


# ── one CSV into the staged transactions ──────────────────────────────────

class FakeStaged:
    def __init__(self):
        self.rows, self.dq, self.batches, self.empty = 0, [], [], False

    def write(self, raw_columns, typed_columns, day_key, source_file):
        self.batches.append((raw_columns, typed_columns, day_key, source_file))
        self.rows += len(raw_columns[0])

    def finish_empty(self):
        self.empty = True


def _stage(text, monkeypatch, batch=2):
    monkeypatch.setattr(ice, "BATCH_ROWS", batch)
    staged = FakeStaged()
    ice.stage_csv(io.StringIO(text), table="t", metadata=META, staged=staged,
                  snapshot_key="20260925_120102", current_name="HRM_PUBLIC_T",
                  source_file="20260925_120102/t.csv")
    return staged


HEADER = "id|wage|ngay|active|ten\n"


def test_csv_rules_match_load_data(monkeypatch):
    staged = _stage(HEADER + '1|10.5|2026-09-01|t|"a|b"\n2|\\N|0218-05-01|f|"x""y"\n3|1|2026-09-02|t|z\n',
                    monkeypatch)
    assert staged.rows == 3 and len(staged.batches) == 2  # flushed every 2 rows
    raw, typed, day, source = staged.batches[0]
    assert raw[4] == ["a|b", 'x"y'] and raw[1] == ["10.5", None]  # \N is NULL
    assert typed[2] == [date(2026, 9, 1), None] and day == "20260925"
    assert [(row[2], row[3], row[7]) for row in staged.dq] == [
        ("NGAY", "ID=2", "OUT_OF_TARGET_RANGE"),
    ]


@pytest.mark.parametrize(
    "text, message",
    [
        ("", "rỗng"),
        ("id|wage\n1|2\n", "header không khớp"),
        (HEADER + "1|2|2026-09-01|t\n", "có 4 cột"),
        (HEADER + HEADER, "lặp dòng header"),
    ],
)
def test_a_malformed_csv_is_refused(text, message, monkeypatch):
    with pytest.raises(RuntimeError, match=message):
        _stage(text, monkeypatch)


def test_a_header_only_csv_empties_the_tables(monkeypatch):
    staged = _stage(HEADER, monkeypatch)
    assert staged.rows == 0 and staged.empty


# ── the orchestration: per-file isolation and reconciliation ──────────────

def _prepared(tables):
    metadata = {t: META for t in tables}
    states = {f"{t}.csv": RemoteFileState(f"{t}.csv", True, 10, 1) for t in tables}
    return PreparedSnapshot("20260925_120102", "1200", r"E:\Exports\HRM\20260925_120102",
                            metadata, "", "h", "m", states)


@pytest.fixture
def wired(monkeypatch):
    state = {"bad": set(), "counts": {}, "runs": [], "published": [], "dq": []}

    class Remote:
        def __init__(self, **_):
            pass

        def __enter__(self):
            return self

        def __exit__(self, *_):
            pass

        def open_text(self, path, **_kwargs):
            table = path.replace("\\", "/").rsplit("/", 1)[-1][:-4]
            body = HEADER + ("1|2|x|t|a\n" if table in state["bad"] else "1|2|2026-09-01|t|a\n")
            from contextlib import contextmanager

            @contextmanager
            def cm():
                yield io.StringIO(body)
            return cm()

    class Staged(FakeStaged):
        def __init__(self, *_args):
            super().__init__()

        def publish(self):
            state["published"].append(self)

    monkeypatch.setattr(loader, "SnapshotRemote", Remote)
    monkeypatch.setattr(loader, "StagedTable", Staged)
    monkeypatch.setattr(loader, "ensure_table", lambda *a: None)
    monkeypatch.setattr(loader, "existing_current_tables", lambda *a: set())
    monkeypatch.setattr(loader, "read_rows", lambda *a: [])
    monkeypatch.setattr(loader, "replace_rows",
                        lambda ns, name, fields, rows, flt: state["runs" if name.endswith("RUNS") else "dq"].append(rows))
    monkeypatch.setattr(loader, "count_rows", lambda ns, name, *a: state["counts"].get(name, 1))
    return state


SOURCE = loader.SnapshotSourceConfig("h", 22, "u", "p", r"E:\Exports\HRM", "fp")
TARGET = SnapshotTargetConfig(database="raw", source_code="HRM")


def test_a_clean_snapshot_publishes_every_table_and_records_success(wired):
    result = loader.load_snapshot(SOURCE, _prepared(["a", "b"]), TARGET, force=True)
    assert result["status"] == "success" and result["reconciliation_status"] == "MATCH"
    assert len(wired["published"]) == 2
    assert [rows[0][2] for rows in wired["runs"]] == ["running", "success"]


def test_a_value_that_does_not_fit_is_a_dq_row_not_a_failed_file(wired):
    wired["bad"] = {"b"}  # 'x' in the date column of b.csv
    result = loader.load_snapshot(SOURCE, _prepared(["a", "b"]), TARGET, force=True)
    assert result["status"] == "success" and result["dq_error_count"] == 1
    assert len(wired["published"]) == 2
    dq_rows = [rows for rows in wired["dq"] if rows]
    assert dq_rows and dq_rows[0][0][7] == "INVALID_DATE_FORMAT"


def test_a_count_mismatch_is_reported_not_published_as_success(wired):
    wired["counts"]["HRM_PUBLIC_B_HIST"] = 0
    with pytest.raises(loader.SnapshotLoadError) as caught:
        loader.load_snapshot(SOURCE, _prepared(["a", "b"]), TARGET, force=True)
    assert caught.value.file_errors["b"]["state"] == "mismatch"
    assert caught.value.partial_result["reconciliation_status"] == "MISMATCH"
    assert [rows[0][2] for rows in wired["runs"]] == ["running", "failed"]


def test_a_malformed_csv_leaves_its_tables_unpublished(wired, monkeypatch):
    def broken(stream, **kw):
        if kw["table"] == "b":
            raise RuntimeError("b.csv dòng 2 có 4 cột, metadata 5")
        return ice.stage_csv(stream, **kw)
    monkeypatch.setattr(loader, "stage_csv", broken)
    with pytest.raises(loader.SnapshotLoadError) as caught:
        loader.load_snapshot(SOURCE, _prepared(["a", "b"]), TARGET, force=True)
    assert set(caught.value.file_errors) == {"b"}
    assert len(wired["published"]) == 1  # only 'a'


# ── lake-only: delayed schedule, Telegram switch ──────────────────────────

def test_the_lake_runs_its_window_thirty_minutes_after_ss():
    from app.queue.tasks.snapshot_sync import due_windows

    cfg = {"kind": "snapshot_ssh", "operating_mode": "direct",
           "expected_windows": ["1200", "2300"], "schedule_delay_minutes": 30}
    tz = ZoneInfo("Asia/Ho_Chi_Minh")
    assert due_windows(cfg, datetime(2026, 9, 25, 12, 0, tzinfo=tz)) == []
    assert due_windows(cfg, datetime(2026, 9, 25, 12, 30, tzinfo=tz)) == [("1200", "20260925")]
    assert due_windows(cfg, datetime(2026, 9, 25, 23, 30, tzinfo=tz)) == [("2300", "20260925")]
    ss = {**cfg, "schedule_delay_minutes": 0}
    assert due_windows(ss, datetime(2026, 9, 25, 12, 0, tzinfo=tz)) == [("1200", "20260925")]


def test_telegram_is_on_by_default_and_can_be_switched_off():
    from app.schemas.snapshot import SnapshotPipelineConfig

    assert SnapshotPipelineConfig(target_database="raw", source_code="ERP").notify_telegram is True
    cfg = SnapshotPipelineConfig(target_database="raw", source_code="ERP", notify_telegram=False,
                                 schedule_delay_minutes=30)
    assert cfg.notify_telegram is False and cfg.schedule_delay_minutes == 30
    with pytest.raises(ValueError):
        SnapshotPipelineConfig(target_database="raw", source_code="ERP", schedule_delay_minutes=90)


def test_a_snapshot_pipeline_without_a_target_lands_in_the_ingest_namespace(monkeypatch):
    # The default used to call the SingleStore-only managed database and
    # failed with InvalidLakehouseDSN on the lake (25/09). Since 27/09 it is
    # the ingest namespace (LAKE_INGEST_NAMESPACE), no longer the literal raw.
    from app.core.config import settings
    from app.schemas.snapshot import SnapshotPipelineConfig

    monkeypatch.setattr(settings, "LAKE_INGEST_NAMESPACE", "raw_daily")
    assert SnapshotPipelineConfig(source_code="ERP").target_database == "raw_daily"
    monkeypatch.setattr(settings, "LAKE_INGEST_NAMESPACE", "raw")
    assert SnapshotPipelineConfig(source_code="ERP").target_database == "raw"
