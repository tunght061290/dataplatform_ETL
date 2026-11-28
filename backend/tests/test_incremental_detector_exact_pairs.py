from types import SimpleNamespace
from uuid import uuid4

import pytest

from app.services.incremental_detector import detect_for_tables


class _ExactPairRepo:
    def __init__(self) -> None:
        self.called_with = None

    async def list_by_pairs(self, connection_id, pairs):
        self.called_with = (connection_id, pairs)
        return [
            SimpleNamespace(
                schema_name="TINHCUOC",
                table_name="DBTB_NHANVIEN_CS",
                columns=[{"name": "KY_CUOC", "data_type": "NUMBER(8,0)"}],
                row_count_est=0,
                partition_strategy=None,
                partition_count=0,
            )
        ]


@pytest.mark.asyncio
async def test_detect_fetches_exact_pairs_beyond_large_cache_windows():
    connection_id = uuid4()
    pairs = [("TINHCUOC", "DBTB_NHANVIEN_CS")]
    repo = _ExactPairRepo()

    result = await detect_for_tables(repo, connection_id, pairs)

    assert repo.called_with == (connection_id, pairs)
    assert result.unknown_tables == []
    assert result.suggestions[0].source_schema == "TINHCUOC"
    assert result.suggestions[0].source_table == "DBTB_NHANVIEN_CS"
    assert [column.column for column in result.suggestions[0].all_columns] == ["KY_CUOC"]
