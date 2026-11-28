"""DialectDetector — auto-detect SQL dialect (Phase 3.8c).

[2026-06-19 multi-dialect expansion]
Bank VN gặp đủ Oracle (core CCBS/BILND/BSS), SQL Server (card system),
MySQL (web app), Postgres (OLTP mới), Teradata + DB2 (DW legacy tier-1),
Snowflake + BigQuery + Redshift + Databricks (DW cloud). Detector mở rộng từ
4 → 10 dialect. Cleanup endpoint dùng `candidates()` để brute-force top 3
khi confidence của top-1 < 0.3.
"""
from __future__ import annotations

import re
from typing import Literal

import sqlglot
from sqlglot.tokens import TokenType

DialectName = Literal[
    "oracle",
    "tsql",
    "mysql",
    "postgres",
    "snowflake",
    "bigquery",
    "redshift",
    "teradata",
    "databricks",
    "spark",
]


class DialectDetector:
    """Score-based dialect detection theo regex patterns đặc thù.

    Trả `(best_dialect, confidence)` cho compat với caller cũ; thêm
    `candidates(sql, limit=3)` cho brute-force fallback ở /sql/cleanup.
    """

    PATTERNS: dict[str, list[str]] = {
        "oracle": [
            r"\bSYSDATE\b",
            r"\bFROM\s+DUAL\b",
            r"\bNVL\s*\(",
            r"\bDECODE\s*\(",
            r"\(\s*\+\s*\)",  # outer join (+)
            r"\bROWNUM\b",
            r"\bCONNECT\s+BY\b",
            r"\bMINUS\b",
            # TO_DATE/TO_CHAR are shared with PostgreSQL, with different
            # semantics. Their spelling alone must not choose Oracle.
            r"\bFETCH\s+FIRST\s+\d+\s+ROWS",
            r"\bLISTAGG\s*\(",
            r"\bWITHIN\s+GROUP\b",
            r"\bADD_MONTHS\s*\(",
            r"\bTRUNC\s*\(",
        ],
        "tsql": [
            r"\bGETDATE\s*\(\s*\)",
            r"\bSELECT\s+TOP\s+\d+",
            r"\bISNULL\s*\(",
            r"\bCONVERT\s*\(\s*\w+\s*,",
            r"\bCROSS\s+APPLY\b",
            r"\bOUTER\s+APPLY\b",
            r"\[\w+\]",  # [bracket identifier]
            r"@@\w+",
            r"\bDATEPART\s*\(",
            r"\bDATENAME\s*\(",
            r"\bDATEDIFF\s*\(\s*\w+\s*,",
            r"\bWITH\s*\(\s*NOLOCK\s*\)",
            r"\bIIF\s*\(",
            r"\bDATEADD\s*\(\s*\w+\s*,",
        ],
        "mysql": [
            r"\bIFNULL\s*\(",
            r"`[\w]+`",  # backtick identifier
            r"\bLIMIT\s+\d+\s*,\s*\d+",  # LIMIT offset, count
            r"\bSTR_TO_DATE\s*\(",
            r"\bTIMESTAMPDIFF\s*\(",
            r"\bGROUP_CONCAT\s*\(",
            r"\bUNSIGNED\b",
            r"\bON\s+DUPLICATE\s+KEY\s+UPDATE\b",
        ],
        "postgres": [
            r"::\w+",  # cast operator
            r"\bDATE_TRUNC\s*\(",
            r"\bILIKE\b",
            r"\bRETURNING\b",
            r"\bDISTINCT\s+ON\s*\(",
            r"\bjsonb_\w+\s*\(",
            r"\bGENERATE_SERIES\s*\(",
            r"\bSERIAL\b",
        ],
        "snowflake": [
            # Snowflake-only constructs (must not overlap with sqlglot
            # parsers that share QUALIFY — Teradata/Databricks also have it,
            # so weight via combination signal).
            r"\bQUALIFY\b",
            r"\bLATERAL\s+FLATTEN\s*\(",
            r"\bIFF\s*\(",
            r"\bCOPY\s+INTO\b",
            r":[a-z_][\w]*\b",  # variant column access (e.g. v:name)
            r"\bTRY_CAST\s*\(",
            r"\bRESULT_SCAN\s*\(",
            r"\bOBJECT_CONSTRUCT\s*\(",
        ],
        "bigquery": [
            r"`[\w\-]+\.[\w\-]+\.[\w\-]+`",  # `project.dataset.table`
            r"\bSAFE_CAST\s*\(",
            r"\bSTRUCT\s*<",
            r"\bARRAY_AGG\s*\(",
            r"\bGENERATE_DATE_ARRAY\s*\(",
            r"\bCURRENT_DATE\s*\(\s*\)\s*",
            r"\bUNNEST\s*\(",
            r"\bEXCEPT\s+DISTINCT\b",
            r"#standardSQL",
        ],
        "redshift": [
            r"\bGETDATE\s*\(\s*\)",  # shares w/ tsql; combo-weighted
            r"\bDATEADD\s*\(\s*\w+\s*,",
            r"\bDISTKEY\b",
            r"\bSORTKEY\b",
            r"\bENCODE\s+\w+\b",
            r"\bIDENTITY\s*\(\s*\d+\s*,\s*\d+\s*\)",
            r"\bAPPROXIMATE\s+COUNT\s*\(\s*DISTINCT\b",
        ],
        "teradata": [
            r"^\s*SEL\s+",  # Teradata SEL shorthand for SELECT
            r"\bQUALIFY\b",
            r"\bSAMPLE\s+\d+",
            r"\bFORMAT\s+'\S+'",  # CAST (.. AS DATE FORMAT 'YYYY-MM-DD')
            r"\bMACRO\b",
            r"\bMULTISET\b",
            r"\bDATABASE\s+\w+;",
            r"\bRESET\s+WHEN\b",
        ],
        "databricks": [
            r"\bMSCK\s+REPAIR\s+TABLE\b",
            r"\bUSING\s+DELTA\b",
            r"\bCLUSTER\s+BY\s*\(",
            r"\bOPTIMIZE\s+\w+\s+ZORDER\s+BY\b",
            r"\bMERGE\s+INTO\s+\w+.+?WHEN\s+MATCHED",
            r"DESCRIBE\s+HISTORY\b",
        ],
        "spark": [
            r"\bCREATE\s+EXTERNAL\s+TABLE\b",
            r"\bSTORED\s+AS\s+(PARQUET|ORC|AVRO)\b",
            r"\bLATERAL\s+VIEW\s+EXPLODE\b",
            r"\bMSCK\s+REPAIR\b",
            r"\bSORT\s+BY\b",
            r"\bDISTRIBUTE\s+BY\b",
        ],
    }

    # Boost combination signals — pairs that uniquely identify a dialect even
    # when individual patterns overlap with siblings.
    _BOOSTS: list[tuple[str, list[str], float]] = [
        # If we see GETDATE() AND (DISTKEY/SORTKEY/ENCODE) → Redshift, not tsql.
        ("redshift", [r"\bGETDATE\s*\(", r"\bDISTKEY\b|\bSORTKEY\b"], 0.4),
        # SEL + QUALIFY → Teradata-only combination.
        ("teradata", [r"^\s*SEL\s+", r"\bQUALIFY\b"], 0.4),
        # USING DELTA → Databricks-only.
        ("databricks", [r"\bUSING\s+DELTA\b"], 0.3),
    ]

    @staticmethod
    def code_only(sql: str) -> str:
        """Mask values/comments before matching dialect syntax.

        PostgreSQL's tokenizer also recognises dollar-quoted values. Keep
        bracket/backtick syntax for SQL Server/MySQL identifiers, but mask
        double-quoted identifier contents so a column called SYSDATE does
        not become an Oracle signal.
        """
        code = ["\n" if char == "\n" else " " for char in sql]
        try:
            tokens = sqlglot.tokenize(sql, read="postgres")
        except sqlglot.errors.TokenError:
            return ""  # Invalid/ambiguous quoting requires an explicit dialect.
        for token in tokens:
            if token.token_type in {TokenType.STRING, TokenType.IDENTIFIER}:
                continue
            code[token.start:token.end + 1] = sql[token.start:token.end + 1]
        return "".join(code)

    def _score(self, sql: str) -> dict[str, float]:
        sql = self.code_only(sql)
        scores: dict[str, float] = {}
        for dialect, patterns in self.PATTERNS.items():
            hits = sum(
                1
                for p in patterns
                if re.search(p, sql, re.IGNORECASE | re.MULTILINE)
            )
            if hits > 0:
                scores[dialect] = hits / len(patterns)

        for dialect, patterns, boost in self._BOOSTS:
            if all(
                re.search(p, sql, re.IGNORECASE | re.MULTILINE)
                for p in patterns
            ):
                scores[dialect] = scores.get(dialect, 0.0) + boost

        return scores

    def detect(self, sql: str) -> tuple[DialectName, float]:
        """Returns (dialect, confidence 0..1). Default postgres khi không match gì."""
        if not sql or not sql.strip():
            return ("postgres", 0.0)

        scores = self._score(sql)
        if not scores:
            return ("postgres", 0.0)

        best_dialect, best_score = max(scores.items(), key=lambda x: x[1])
        return (best_dialect, round(min(best_score, 1.0), 3))  # type: ignore[return-value]

    def candidates(
        self, sql: str, limit: int = 3
    ) -> list[tuple[DialectName, float]]:
        """Top-N dialect candidates ranked by score.

        Empty list when SQL is empty / no pattern matches (caller should
        fall back to 'postgres' identity attempt).
        """
        if not sql or not sql.strip():
            return []
        scores = self._score(sql)
        if not scores:
            return []
        ranked = sorted(scores.items(), key=lambda x: x[1], reverse=True)
        return [
            (d, round(min(s, 1.0), 3))  # type: ignore[misc]
            for d, s in ranked[:limit]
        ]
