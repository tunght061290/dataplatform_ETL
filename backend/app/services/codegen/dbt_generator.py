"""dbt staging model generator (M2-C + D-028 multi-table).

Sinh 1+ file `models/staging/stg_{sink_table}.sql`:
- Single-table (legacy): `write_dbt_staging(pipe)` ghi 1 file từ pipe.field_mappings
- Multi-table (D-028): `write_dbt_staging_for_tables(pipe, tables)` ghi N file,
  mỗi file từ `PipelineTable.field_mappings/where_filter`.

Transforms hỗ trợ: NONE, RENAME, CAST, HASH, UPPER, LOWER, TRIM, CUSTOM, DEFAULT.
- NONE/RENAME: `src AS sink` (bỏ AS nếu trùng tên)
- CAST: `CAST(src AS <type>) AS sink`            (transform_config.type)
- HASH: `MD5(src) AS sink`
- UPPER/LOWER/TRIM: `<FN>(src) AS sink`
- CUSTOM: `(<expression>) AS sink`               (transform_config.expression)
- DEFAULT (cột ảo): `<expression> AS sink`       (transform_config.expression, src bỏ qua)
"""
import os
from collections.abc import Iterable
from pathlib import Path

from jinja2 import Environment, FileSystemLoader, StrictUndefined

from app.models.pipeline import Pipeline
from app.models.pipeline_table import PipelineTable

_TEMPLATE_DIR = Path(__file__).parent / "templates"
_env = Environment(
    loader=FileSystemLoader(str(_TEMPLATE_DIR)),
    undefined=StrictUndefined,
    keep_trailing_newline=True,
)
_TEMPLATE_NAME = "dbt_staging_model.sql.j2"


def _render_transform(m: dict) -> str:
    src = m.get("source") or ""
    sink = m.get("sink") or src
    t = (m.get("transform") or "NONE").upper()
    cfg = m.get("transform_config") or {}

    if t in ("NONE", "RENAME"):
        return src if src == sink else f"{src} AS {sink}"
    if t == "CAST":
        type_ = cfg.get("type", "TEXT")
        return f"CAST({src} AS {type_}) AS {sink}"
    if t == "HASH":
        return f"MD5({src}) AS {sink}"
    if t == "UPPER":
        return f"UPPER({src}) AS {sink}"
    if t == "LOWER":
        return f"LOWER({src}) AS {sink}"
    if t == "TRIM":
        return f"TRIM({src}) AS {sink}"
    if t == "CUSTOM":
        expr = cfg.get("expression") or src
        return f"({expr}) AS {sink}"
    if t == "DEFAULT":
        # cột ảo (sync_date = CURRENT_DATE)
        expr = cfg.get("expression", "NULL")
        return f"{expr} AS {sink}"
    # transform lạ → fallback rename
    return src if src == sink else f"{src} AS {sink}"


def model_name_for(pipe: Pipeline) -> str:
    """Convention: stg_{sink_table}."""
    return f"stg_{pipe.sink_table}"


def generate_dbt_sql(pipe: Pipeline) -> str:
    """Render SQL string của dbt staging model. KHÔNG ghi file."""
    if pipe.field_mappings:
        columns = [_render_transform(m) for m in pipe.field_mappings]
    else:
        columns = ["*"]

    # Pre-compute Jinja-trong-Jinja literals để template không phải đụng tới
    # `{% raw %}` block lằng nhằng.
    dbt_config = "{{ config(materialized='view', schema='staging') }}"
    from_clause = f"{{{{ source('{pipe.sink_schema}', '{pipe.sink_table}') }}}}"

    tmpl = _env.get_template(_TEMPLATE_NAME)
    return tmpl.render(
        pipeline_name=pipe.name,
        dbt_config=dbt_config,
        from_clause=from_clause,
        columns=columns,
        where_filter=pipe.where_filter,
    )


def staging_file_path(dbt_root: str, pipe: Pipeline) -> Path:
    return Path(dbt_root) / "models" / "staging" / f"{model_name_for(pipe)}.sql"


def write_dbt_staging(pipe: Pipeline, dbt_root: str) -> Path:
    """Render + ghi file. Tạo parent dir nếu thiếu. Return path đã ghi."""
    sql = generate_dbt_sql(pipe)
    out = staging_file_path(dbt_root, pipe)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(sql, encoding="utf-8")
    return out


def remove_dbt_staging(pipe: Pipeline, dbt_root: str) -> None:
    """Best-effort cleanup khi delete pipeline. KHÔNG raise nếu file không tồn tại."""
    out = staging_file_path(dbt_root, pipe)
    try:
        os.remove(out)
    except FileNotFoundError:
        pass
    except OSError:
        # log mà không raise — delete pipeline không nên fail vì I/O
        pass


# ─── D-028 Multi-table helpers ───────────────────────────────────────────
def model_name_for_sink(sink_table: str) -> str:
    return f"stg_{sink_table}"


def staging_file_path_for_sink(dbt_root: str, sink_table: str) -> Path:
    return (
        Path(dbt_root) / "models" / "staging" / f"{model_name_for_sink(sink_table)}.sql"
    )


def generate_dbt_sql_for_table(pipe: Pipeline, table: PipelineTable) -> str:
    """Render staging SQL từ 1 row `pipeline_tables`.

    `pipe.sink_schema` (group-level) + `table.sink_table/field_mappings/
    where_filter`. Materialized = view (giống legacy).
    """
    if table.field_mappings:
        columns = [_render_transform(m) for m in table.field_mappings]
    else:
        columns = ["*"]

    dbt_config = "{{ config(materialized='view', schema='staging') }}"
    from_clause = (
        f"{{{{ source('{pipe.sink_schema}', '{table.sink_table}') }}}}"
    )

    tmpl = _env.get_template(_TEMPLATE_NAME)
    return tmpl.render(
        pipeline_name=pipe.name,
        dbt_config=dbt_config,
        from_clause=from_clause,
        columns=columns,
        where_filter=table.where_filter,
    )


def write_dbt_staging_for_tables(
    pipe: Pipeline, tables: Iterable[PipelineTable], dbt_root: str
) -> list[Path]:
    """Ghi N file staging — 1 file mỗi `PipelineTable`. Return list paths."""
    out_paths: list[Path] = []
    for t in tables:
        sql = generate_dbt_sql_for_table(pipe, t)
        out = staging_file_path_for_sink(dbt_root, t.sink_table)
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(sql, encoding="utf-8")
        out_paths.append(out)
    return out_paths


def remove_dbt_staging_for_sinks(
    sink_tables: Iterable[str], dbt_root: str
) -> None:
    """Best-effort cleanup nhiều file staging (khi delete pipeline multi-table)."""
    for st in sink_tables:
        out = staging_file_path_for_sink(dbt_root, st)
        try:
            os.remove(out)
        except FileNotFoundError:
            pass
        except OSError:
            pass
