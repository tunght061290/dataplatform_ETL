"""Multi-dialect detection (2026-06-19 expansion 4 → 10 dialects)."""
from __future__ import annotations

from app.templating.dialect_detector import DialectDetector


def _detect(sql: str) -> str:
    return DialectDetector().detect(sql)[0]


def test_oracle_classic():
    sql = "SELECT TO_CHAR(SYSDATE, 'YYYY-MM-DD'), NVL(amt, 0) FROM raw.orders WHERE ROWNUM <= 100"
    assert _detect(sql) == "oracle"


def test_tsql_top_n_with_nolock():
    sql = "SELECT TOP 100 ISNULL(name, '') FROM dbo.users WITH (NOLOCK)"
    assert _detect(sql) == "tsql"


def test_mysql_backtick_group_concat():
    sql = "SELECT GROUP_CONCAT(`name` SEPARATOR ',') FROM `t` LIMIT 5, 10"
    assert _detect(sql) == "mysql"


def test_postgres_jsonb_cast():
    sql = "SELECT data::jsonb, GENERATE_SERIES(1, 10) FROM t WHERE name ILIKE 'a%'"
    assert _detect(sql) == "postgres"


def test_snowflake_qualify_iff_flatten():
    sql = (
        "SELECT v:name, IFF(amt > 0, 'pos', 'neg') "
        "FROM t, LATERAL FLATTEN(input => arr) f "
        "QUALIFY ROW_NUMBER() OVER (PARTITION BY id ORDER BY ts DESC) = 1"
    )
    assert _detect(sql) == "snowflake"


def test_bigquery_struct_safe_cast():
    sql = (
        "SELECT SAFE_CAST(x AS INT64), STRUCT<a INT64, b STRING>(1, 'x') "
        "FROM UNNEST(GENERATE_DATE_ARRAY('2024-01-01', '2024-12-31'))"
    )
    assert _detect(sql) == "bigquery"


def test_redshift_distkey_sortkey_with_getdate():
    sql = (
        "CREATE TABLE t (id INT IDENTITY(1, 1), ts TIMESTAMP DEFAULT GETDATE()) "
        "DISTKEY(id) SORTKEY(ts)"
    )
    assert _detect(sql) == "redshift"


def test_teradata_sel_qualify():
    sql = (
        "SEL CAST(d AS DATE FORMAT 'YYYY-MM-DD'), x "
        "FROM raw.t "
        "QUALIFY ROW_NUMBER() OVER (PARTITION BY id ORDER BY ts) = 1"
    )
    assert _detect(sql) == "teradata"


def test_databricks_using_delta():
    sql = "CREATE TABLE t (id INT) USING DELTA CLUSTER BY (id)"
    assert _detect(sql) == "databricks"


def test_spark_external_table():
    sql = (
        "CREATE EXTERNAL TABLE t (id INT) STORED AS PARQUET "
        "PARTITIONED BY (d STRING)"
    )
    assert _detect(sql) == "spark"


def test_empty_sql_defaults_postgres():
    assert _detect("") == "postgres"


def test_candidates_top_3():
    sql = "SELECT TO_CHAR(SYSDATE, 'YYYY') FROM raw.t WHERE ROWNUM <= 10"
    cands = DialectDetector().candidates(sql, limit=3)
    assert len(cands) >= 1
    # Oracle should be top.
    assert cands[0][0] == "oracle"
    # Each candidate is (name, score) and score in (0, 1].
    for name, score in cands:
        assert 0.0 < score <= 1.0
