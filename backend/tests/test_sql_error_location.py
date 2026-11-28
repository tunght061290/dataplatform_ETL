"""Tests for parse_sql_error_location (2026-06-19 SQL-clarity)."""
from __future__ import annotations

from app.core.error_messages import parse_sql_error_location


def test_empty_input_returns_none_position():
    out = parse_sql_error_location("")
    assert out == {"message": "", "line": None, "column": None}


def test_sqlglot_canonical_line_col():
    raw = (
        "sqlglot.errors.ParseError: Invalid expression / Unexpected token. "
        "Line 3, Col: 12."
    )
    out = parse_sql_error_location(raw)
    assert out["line"] == 3
    assert out["column"] == 12
    # Prefix stripped:
    assert not out["message"].startswith("sqlglot.errors")


def test_starrocks_aiomysql_tuple_wrapper():
    # aiomysql raises pymysql.err.OperationalError(1064, "...") whose str() is
    # the literal tuple "(1064, \"...\")".
    raw = (
        '(1064, "Getting analyzing error. Detail message: syntax error '
        "near 'FROM' at line 5, column 12.\")"
    )
    out = parse_sql_error_location(raw)
    assert out["line"] == 5
    assert out["column"] == 12
    # Tuple wrapper + "Getting analyzing error" prefix stripped:
    assert "1064" not in out["message"]
    assert "Getting analyzing error" not in out["message"]


def test_calcite_short_form_line_colon_col():
    # Some StarRocks errors come in Apache-Calcite-style "line 5:7".
    raw = "Encountered \"FROM\" at line 5:7. Was expecting one of: ..."
    out = parse_sql_error_location(raw)
    assert out["line"] == 5
    assert out["column"] == 7


def test_duckdb_line_only_no_column():
    raw = (
        'Parser Error: syntax error at or near "FROM"\n'
        "LINE 5: SELECT FROM t\n"
        "               ^"
    )
    out = parse_sql_error_location(raw)
    assert out["line"] == 5
    assert out["column"] is None
    assert "syntax error" in out["message"]


def test_postgres_line_only():
    raw = 'ERROR:  syntax error at or near "FROM"\nLINE 7: SELECT FROM t'
    out = parse_sql_error_location(raw)
    assert out["line"] == 7


def test_message_strips_stack_lines():
    raw = (
        "Traceback (most recent call last):\n"
        '  File "x.py", line 1, in <module>\n'
        "    raise ParseError('Invalid token. Line 2, Col: 5.')\n"
        "sqlglot.errors.ParseError: Invalid token. Line 2, Col: 5."
    )
    out = parse_sql_error_location(raw)
    assert out["line"] == 2
    assert out["column"] == 5
    assert "Traceback" not in out["message"]


def test_no_location_info_still_returns_clean_message():
    raw = "Some random non-locational error blob"
    out = parse_sql_error_location(raw)
    assert out["line"] is None
    assert out["column"] is None
    assert out["message"] == "Some random non-locational error blob"


def test_message_capped_to_300_chars():
    raw = "Line 1, Col: 1. " + ("x" * 1000)
    out = parse_sql_error_location(raw)
    assert len(out["message"]) <= 300
