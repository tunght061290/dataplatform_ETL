"""Pipeline service — CRUD logic (M2-B + D-028 multi-table).

Lifecycle:
- create()  → status='draft' → codegen multi-source/sink → status='active'
- update()  → chỉ allow khi status IN ('draft','inactive'); 'active' phải pause trước
- delete()  → cho phép mọi status (FK CASCADE → pipeline_runs/pipeline_tables xóa cùng)

D-028:
- Payload `tables: [...]` ⇒ multi-table mode (N rows trong pipeline_tables)
- Payload không có `tables` ⇒ legacy single-table (auto-wrap thành 1 row)
- Codegen luôn dùng `generate_seatunnel_hocon_for_tables` + N dbt staging files
- Legacy fields `pipeline.source_*/sink_*` được populate từ tables[0] cho
  backward-compat (FE list/detail vẫn đọc được; defer drop tới v3.0)

QUY TẮC:
- Connection FK validate (raise NotFoundException nếu source_connection_id không tồn tại)
- Tên duy nhất (ConflictException 409)
- depends_on_pipeline_id: validate tồn tại, KHÔNG cho self-reference
- Multi-table incremental → reject (defer v3.0)
"""
from datetime import datetime, timezone
from uuid import UUID

import structlog
from sqlalchemy import select, text

from app.core.config import settings
from app.core.exceptions import (
    ConflictException,
    NotFoundException,
    ValidationException,
)
from app.models.pipeline import Pipeline, PipelineReadinessCheck
from app.models.pipeline_run import PipelineRun
from app.models.pipeline_table import PipelineTable
from app.repositories.connection_repository import ConnectionRepository
from app.repositories.pipeline_repository import PipelineRepository
from app.repositories.pipeline_table_repository import PipelineTableRepository
from app.schemas.pipeline import (
    PipelineCreate,
    PipelineTableCreate,
    PipelineUpdate,
    SourceSelector,
)
from app.schemas.snapshot import SnapshotPipelineConfig
from app.services.codegen.dbt_generator import (
    model_name_for_sink,
    remove_dbt_staging_for_sinks,
    write_dbt_staging_for_tables,
)
from app.services.codegen.seatunnel_generator import (
    generate_seatunnel_hocon_dispatch,
    generate_seatunnel_hocon_for_tables,
    generate_seatunnel_waves,
)
from app.services.codegen.partition_values import (
    fetch_partition_costs,
    resolve_partition_values,
)
from app.services.codegen.source_columns import (
    fetch_columns_by_table,
    fetch_row_count_by_table,
)
from app.services.oracle_index_health import ensure_index_health
from app.services.reconciliation_validator import (
    validate_count_condition,
    validate_count_source_sql,
)
from app.services.source_filter import validate_source_filter
from app.utils.naming import effective_sink_table_prefix

logger = structlog.get_logger()


# Field-set cho phép update khi pipeline đang 'active' — không ảnh hưởng
# codegen / running ingest job. Tất cả field khác bị coi là "dangerous"
# và phải so VALUE (pipe vs payload) trước khi raise 409.
_SAFE_WHEN_ACTIVE: frozenset[str] = frozenset(
    {
        "expected_version",
        "name",
        "description",
        "schedule_type",
        "cron_expression",
        "depends_on_pipeline_id",
        "reconciliation_enabled",
        "count_source_sql",
        "count_condition",
        "reconciliation_cron",
        "cdc_tolerance_seconds",
    }
)
# Fields `/pipelines/{id}` may change on a non-batch pipeline. The
# Reconciliation tab is shared between batch and CDC and saves through the
# generic route; nothing here touches a writer, a connector or codegen.
_SHARED_WITH_NON_BATCH: frozenset[str] = frozenset(
    {
        "reconciliation_enabled",
        "count_source_sql",
        "count_condition",
        "reconciliation_cron",
        "cdc_tolerance_seconds",
    }
)
_IN_FLIGHT_RUN_STATUSES = (
    "pending",
    "queued",
    "waiting_source",
    "running",
    "canceling",
)


def _safe_pipeline_reader_ceiling(source_conn) -> int:
    """Conservative UI/API ceiling before table bounds are known.

    Oracle's fixed range splitter can temporarily open one planning session
    for MIN/MAX. Explicit lower/upper bounds remove that reserve at codegen,
    but the parent pipeline default is an analyzer setting and therefore keeps
    the reserve. Other databases may consume the whole configured pool.
    """
    pool = max(1, int(source_conn.max_pool_size or 1))
    if source_conn.db_type == "oracle":
        pool = max(1, pool - 1)
    return min(pool, max(1, settings.BATCH_SOURCE_MAX_READER_BUDGET))


def derive_sink_table_convention(
    sink_prefix: str, source_schema: str | None, source_table: str
) -> str:
    """SingleStore convention: `<PREFIX>_<SCHEMA>_<TABLE>` UPPERCASE.

    SS namespace flat, không schema layer → sink table name phải carry cả
    source connection prefix + source schema để tránh collision khi ingest
    nhiều nguồn/schema vào chung `coe_gold_zone`. Khớp 420 bảng có sẵn
    (BI_OCDM_STAGE_STG_*, BRIS_QLKD3_*, CCBS_CCS_ADMIN_*…).
    """
    parts = [sink_prefix]
    if source_schema:
        parts.append(source_schema)
    parts.append(source_table)
    return "_".join(p.strip() for p in parts if p).upper()


def _apply_sink_convention(
    tables: list[PipelineTableCreate], sink_prefix: str
) -> list[PipelineTableCreate]:
    """Normalize each sink name, deriving one only when none was supplied.

    ``<PREFIX>_<SCHEMA>_<TABLE>`` is the default, not a cage. Replacing every
    supplied name meant an operator who renamed a target watched the save
    succeed and the old name come straight back, with nothing said — the wizard
    already resolves an override ahead of the convention, and the answer was
    discarded here.

    Upper-casing still holds the line the override was protecting: SingleStore
    never receives a mixed-case target. The name itself is the operator's.
    """
    guard = f"{(sink_prefix or '').strip().upper()}_"
    out: list[PipelineTableCreate] = []
    for t in tables:
        supplied = (t.sink_table or "").strip().upper()
        # The prefix is the part that must not be negotiable: SingleStore has a
        # flat namespace, so it is what keeps two sources with the same table
        # name off the same target. Everything after it is the operator's.
        keep = bool(supplied) and len(guard) > 1 and supplied.startswith(guard)
        if getattr(t, "source_set", None) and supplied:
            # A set's target is named by the business list it replaces
            # (BILLING_CCS_ALL_DANHBA_DDS_TONGHOP reads CCBS), never derived
            # from one source table.
            keep = True
        out.append(
            t.model_copy(
                update={
                    "sink_table": supplied if keep else derive_sink_table_convention(
                        sink_prefix, t.source_schema, t.source_table or ""
                    )
                }
            )
        )
    return out


def _apply_lake_sink_convention(
    tables: list[PipelineTableCreate],
    sink_prefix: str,
    existing: "dict[tuple[str, str], str] | None" = None,
) -> list[PipelineTableCreate]:
    """Iceberg/StarRocks naming: the SingleStore convention, minus its cage.

    New targets get the same `<PREFIX>_<SCHEMA>_<TABLE>` UPPERCASE default as
    the SingleStore deployment (2026-09-26 — the Lake used to lowercase, so
    the Oracle name typed as-is did not resolve on a case-sensitive StarRocks
    catalog). A name the operator typed is kept, upper-cased; the Iceberg
    namespace already separates it, so the prefix is not forced.

    A table the pipeline already writes keeps its stored name when the request
    sends that name back (in any case): re-casing it would point the next run
    at a new, empty Iceberg table and reload everything into it. A genuinely
    different name is the operator's rename and is honoured.
    """
    existing = existing or {}
    out: list[PipelineTableCreate] = []
    for t in tables:
        supplied = (t.sink_table or "").strip()
        stored = existing.get((t.source_schema or "", t.source_table or ""))
        if stored and (not supplied or supplied.upper() == stored.upper()):
            name = stored
        elif supplied:
            name = supplied.upper()
        else:
            name = derive_sink_table_convention(
                sink_prefix, t.source_schema, t.source_table or ""
            )
        out.append(t.model_copy(update={"sink_table": name}))
    return out


async def _store_partition_costs(source_conn, tables) -> None:
    """Record how heavy each partition value is, once, at save time.

    Doing it here rather than per run keeps the nightly job free of an extra
    dictionary read, and the numbers move slowly enough that re-reading them
    whenever the pipeline is edited is often enough.
    """
    costs_map = await fetch_partition_costs(source_conn, tables)
    for table in tables:
        costs = costs_map.get((table.source_schema or "", table.source_table))
        if costs:
            table.partition_value_costs = costs


def _first_wave_or_dispatch(pipe, source_conn, tables, **kwargs) -> str:
    """Validate and store this pipeline's generated config.

    A pipeline whose tables exceed the source's concurrent-session ceiling runs
    as several waves. Save-time validation has to plan those waves too —
    otherwise the reader guard rejects, at save time, a configuration the
    runtime is perfectly able to run, which is what stopped twelve TTS tables
    from being one pipeline.

    Only the first wave is stored: `pipelines.seatunnel_job_config` is a
    snapshot for display and diffing, and every trigger regenerates the full
    set from the current table rows.
    """
    if source_conn.db_type in ("file", "rest_api"):
        return generate_seatunnel_hocon_dispatch(
            pipe, source_conn, tables, **kwargs
        )
    return generate_seatunnel_waves(pipe, source_conn, tables, **kwargs)[0]


def _resolve_tables_from_payload(payload: PipelineCreate) -> list[PipelineTableCreate]:
    """Trả về list[PipelineTableCreate] đã resolve cho cả single-table legacy."""
    if payload.tables:
        # Sort theo ordinal cho deterministic insert order; nếu user không
        # set ordinal, giữ thứ tự FE gửi.
        sorted_tables = sorted(
            [(i, t) for i, t in enumerate(payload.tables)],
            key=lambda x: (x[1].ordinal, x[0]),
        )
        # Re-assign ordinal 0..N-1 để không phụ thuộc input có hợp lệ chưa.
        out: list[PipelineTableCreate] = []
        for idx, (_, t) in enumerate(sorted_tables):
            out.append(t.model_copy(update={"ordinal": idx}))
        return out
    # Legacy single-table — wrap root fields. Model validator đã đảm bảo
    # source_table và sink_table không None.
    assert payload.source_table is not None and payload.sink_table is not None
    return [
        PipelineTableCreate(
            source_schema=payload.source_schema,
            source_table=payload.source_table,
            sink_table=payload.sink_table,
            field_mappings=payload.field_mappings,
            where_filter=payload.where_filter,
            watermark_column=payload.watermark_column,
            ordinal=0,
        )
    ]


def _to_pipeline_table(
    pipeline_id: UUID,
    t: PipelineTableCreate,
    *,
    default_sync_mode: str = "full_load",
) -> PipelineTable:
    # [D-056] Per-table sync_mode: payload-provided thắng pipeline default.
    # Pipeline cũ (FE chưa gửi `sync_mode`) → fallback về pipeline-level mode.
    # [D-056 Phase 2] delete_handling default 'none'; chỉ có nghĩa khi
    # sync_mode='incremental' — validator service raise nếu mâu thuẫn.
    override_profile = None
    if t.numeric_overrides is not None:
        override_profile = {
            "columns": {
                column: {
                    "p": override.p,
                    "s": override.s,
                    "origin": "business",
                    "rounding_accepted": override.rounding_accepted,
                    "needs_review": True,
                }
                for column, override in t.numeric_overrides.items()
            },
            "checked_at": datetime.now(timezone.utc).isoformat(),
        }

    return PipelineTable(
        pipeline_id=pipeline_id,
        source_schema=t.source_schema,
        source_table=t.source_table,
        sink_table=t.sink_table,
        field_mappings=[m.model_dump() for m in t.field_mappings],
        where_filter=t.where_filter,
        partition_column=t.partition_column or None,
        reader_parallelism=t.reader_parallelism,
        partition_splits=t.partition_splits,
        partition_lower_bound=t.partition_lower_bound,
        partition_upper_bound=t.partition_upper_bound,
        partition_values=t.partition_values,
        read_split_mode=t.read_split_mode,
        watermark_column=t.watermark_column,
        # [2026-06-11] Mốc bắt đầu — chỉ lưu khi incremental (full_load không
        # dùng watermark). '' → NULL để đồng nhất "chưa đặt".
        watermark_initial=(
            (t.watermark_initial or None)
            if (t.sync_mode or default_sync_mode) == "incremental"
            else None
        ),
        watermark_value_kind=(
            (t.watermark_value_kind or None)
            if (t.sync_mode or default_sync_mode) == "incremental"
            else None
        ),
        sync_mode=t.sync_mode or default_sync_mode,
        delete_handling=t.delete_handling or "none",
        numeric_profile=override_profile,
        source_set=t.source_set,
        ordinal=t.ordinal,
    )


_SOURCE_SET_JOB_PLACEHOLDER = (
    '{"note": "Pipeline gộp nhiều bảng nguồn: job được dựng lúc chạy từ danh sách '
    'thành viên và kỳ (OpenSpec 011)."}'
)


def _check_source_set_tables(source_conn, tables) -> bool:
    """Whether the pipeline is made of source sets, refusing a mix."""
    sets = [t for t in tables if getattr(t, "source_set", None)]
    if not sets:
        return False
    if len(sets) != len(tables):
        raise ValidationException(
            "Pipeline có bảng gộp nhiều nguồn chỉ được chứa bảng gộp; hãy tách "
            "bảng thường sang pipeline khác."
        )
    if getattr(source_conn, "db_type", None) != "oracle":
        raise ValidationException("Bảng gộp nhiều nguồn hiện chỉ hỗ trợ nguồn Oracle.")
    return True


# Settings a client may leave out when it resends an existing table.
_KEEP_WHEN_OMITTED = (
    "where_filter",
    "partition_column",
    "reader_parallelism",
    "partition_splits",
    "partition_lower_bound",
    "partition_upper_bound",
    "partition_values",
    "read_split_mode",
    "watermark_column",
    "watermark_initial",
    "watermark_value_kind",
    "delete_handling",
    # Column mappings have no editor for database sources; a resent table
    # without them keeps the renames/transforms it had. `[]` sent on purpose
    # still clears them.
    "field_mappings",
    # A source set resent by a client that does not know the field stays a
    # set; reading its label as a table name would fail every night.
    "source_set",
)


def _keep_omitted_table_settings(
    new_table: PipelineTable, requested: PipelineTableCreate, old: PipelineTable
) -> None:
    """Treat a setting missing from a resent table as unchanged, not as reset.

    The add-tables dialog resends existing tables without their start value,
    and a table sent without `sync_mode` used to take the pipeline-level mode,
    which the wizard leaves at full_load. Either way an incremental table came
    back reading the whole source on its next run (01/10).
    """
    sent = requested.model_fields_set
    if requested.sync_mode is None:
        new_table.sync_mode = old.sync_mode
    for field in _KEEP_WHEN_OMITTED:
        if field not in sent:
            setattr(new_table, field, getattr(old, field))
        elif field in ("watermark_initial", "watermark_value_kind"):
            # _to_pipeline_table judged these against the pipeline default
            # mode; the table's own mode is only settled here.
            setattr(new_table, field, getattr(requested, field) or None)
    if new_table.sync_mode != "incremental":
        new_table.watermark_initial = None
        new_table.watermark_value_kind = None
        new_table.delete_handling = "none"


class PipelineService:
    def __init__(
        self,
        pipe_repo: PipelineRepository,
        conn_repo: ConnectionRepository,
        tables_repo: PipelineTableRepository | None = None,
        dbt_root: str | None = None,
    ):
        self.pipe_repo = pipe_repo
        self.conn_repo = conn_repo
        # Tables repo: nếu caller không inject, build từ cùng session với
        # pipe_repo để giữ chung 1 transaction.
        self.tables_repo = tables_repo or PipelineTableRepository(pipe_repo.session)
        # Override được trong test (tmp_path) để không đụng repo thật.
        self.dbt_root = dbt_root or settings.DBT_PROJECT_DIR

    async def _fan_out_recon_rules(
        self, pipeline_id: UUID, tables: list[PipelineTable]
    ) -> int:
        """Create a default 'auto+count' rule for every pipeline_table that
        doesn't already have one. Idempotent — re-toggling
        reconciliation_enabled never duplicates or replaces existing rules.

        Default comparison_mode='count' because:
        - cheapest fan-out for the common case (most pipelines just need to
          confirm row counts match)
        - operator can upgrade individual rules to checksum / sampled_checksum
          in the per-table card UI without re-enabling the pipeline
        - keeps the DB CHECK satisfied (no sample_percent / checksum_columns
          required for count mode)

        Returns the number of rules created — used by callers that want to
        log fan-out activity for audit.
        """
        from app.models.pipeline_reconciliation_rule import (
            PipelineReconciliationRule,
        )
        from app.repositories.recon_rule_repository import ReconRuleRepository

        if not tables:
            return 0
        repo = ReconRuleRepository(self.pipe_repo.session)
        created = 0
        for pt in tables:
            existing = await repo.get_by_pipeline_table(pipeline_id, pt.id)
            if existing is not None:
                continue
            rule = PipelineReconciliationRule(
                pipeline_id=pipeline_id,
                pipeline_table_id=pt.id,
                mode="auto",
                comparison_mode="count",
                enabled=True,
            )
            await repo.create(rule)
            created += 1
        if created:
            logger.info(
                "recon_rules_fanned_out",
                pipeline_id=str(pipeline_id),
                created=created,
            )
        return created

    # ─── [D-033] Lazy create (pattern / schema_all) ─────────────────────
    async def _create_lazy(
        self,
        payload: PipelineCreate,
        selector: SourceSelector,
        user_id: UUID,
    ) -> Pipeline:
        """Tạo pipeline với source_selector lazy. KHÔNG codegen, KHÔNG persist
        pipeline_tables — expand tại trigger qua source_table_cache.

        Validate schedule_type giống nhánh explicit. sync_mode='incremental'
        đã bị Pydantic chặn ở `_check_tables_or_root`.
        """
        if payload.schedule_type == "cron" and not payload.cron_expression:
            raise ValidationException(
                "schedule_type='cron' yêu cầu cron_expression"
            )
        if payload.schedule_type == "event" and not payload.depends_on_pipeline_id:
            raise ValidationException(
                "schedule_type='event' yêu cầu depends_on_pipeline_id"
            )

        pipe = Pipeline(
            name=payload.name,
            description=payload.description,
            source_connection_id=payload.source_connection_id,
            source_schema=selector.schema_name,
            source_table=None,  # nullable trong mode lazy (D-033)
            sink_database=payload.sink_database,
            sink_schema=payload.sink_schema,
            sink_table=None,
            sync_mode=payload.sync_mode,
            watermark_column=None,
            field_mappings=[],
            where_filter=None,
            batch_size=payload.batch_size,
            partition_column=payload.partition_column,
            parallelism=payload.parallelism,
            error_handling=payload.error_handling,
            schedule_type=payload.schedule_type,
            cron_expression=payload.cron_expression,
            depends_on_pipeline_id=payload.depends_on_pipeline_id,
            created_by=user_id,
            # Trực tiếp 'active' — không codegen nên không có gì để fail.
            # Trigger sẽ thấy seatunnel_job_config=None + mode!='explicit' →
            # build HOCON just-in-time.
            status="active",
            source_selector=selector.model_dump(exclude_none=True),
            mapping_rules=payload.mapping_rules,
        )
        created = await self.pipe_repo.create(pipe)
        logger.info(
            "pipeline_created_lazy",
            pipeline_id=str(created.id),
            name=created.name,
            mode=selector.mode,
            schema_name=selector.schema_name,
            pattern=selector.pattern,
        )
        return created

    async def _create_snapshot_direct(
        self,
        payload: PipelineCreate,
        config: SnapshotPipelineConfig,
        user_id: UUID,
    ) -> Pipeline:
        """Create a direct Snapshot SSH pipeline without SeaTunnel/dbt artifacts.

        The ARQ worker owns discovery/loading. ``source_code`` provides a
        stable table namespace, while the target database is selected per
        pipeline.
        """
        await self._assert_snapshot_namespace_available(config)
        await self._assert_snapshot_quality_connection(config)
        pipe = Pipeline(
            name=payload.name,
            description=payload.description,
            source_connection_id=payload.source_connection_id,
            source_schema="public",
            source_table=None,
            sink_database=config.target_database,
            sink_schema=config.target_database,
            sink_table=None,
            sync_mode="full_load",
            watermark_column=None,
            field_mappings=[],
            where_filter=None,
            batch_size=payload.batch_size,
            partition_column=None,
            parallelism=1,
            error_handling="abort_job",
            schedule_type="manual",
            cron_expression=None,
            depends_on_pipeline_id=None,
            created_by=user_id,
            status="active",
            source_selector={"mode": "explicit"},
            mapping_rules=None,
            snapshot_config=config.model_dump(mode="json"),
            seatunnel_job_config=None,
            dbt_model_name=None,
        )
        created = await self.pipe_repo.create(pipe)
        logger.info(
            "snapshot_ssh_direct_pipeline_created",
            pipeline_id=str(created.id),
            target_database=config.target_database,
            raw_database=config.raw_database or config.target_database,
            raw_table_name_mode=config.raw_table_name_mode,
            source_code=config.source_code,
            execution_owner="dataplatform_worker_97",
            loader="direct_ssh",
        )
        return created

    async def _assert_snapshot_namespace_available(
        self,
        config: SnapshotPipelineConfig,
        *,
        exclude_id: UUID | None = None,
    ) -> None:
        """Prevent two pipelines from publishing the same physical tables."""
        def namespaces(cfg: SnapshotPipelineConfig) -> set[tuple[str, str]]:
            source = cfg.source_code.casefold()
            raw_prefix = (
                f"{source}_public_"
                if cfg.raw_table_name_mode == "legacy"
                else f"{source}_raw_public_"
            )
            return {
                (cfg.target_database.casefold(), f"{source}_public_"),
                (
                    (cfg.raw_database or cfg.target_database).casefold(),
                    raw_prefix,
                ),
            }

        requested = namespaces(config)
        rows = (
            await self.pipe_repo.session.execute(
                select(Pipeline).where(Pipeline.snapshot_config.is_not(None))
            )
        ).scalars().all()
        for other in rows:
            if exclude_id is not None and other.id == exclude_id:
                continue
            # A JSON `null` passes `IS NOT NULL` but is no snapshot pipeline;
            # read as `{}` it took the default source code and claimed 'HRM'
            # for a batch pipeline (Lake BI_FULLLOAD_DAILY, 22/10/2026).
            if not other.snapshot_config:
                continue
            try:
                other_config = SnapshotPipelineConfig.model_validate(
                    other.snapshot_config
                )
            except Exception:
                continue
            if requested & namespaces(other_config):
                raise ConflictException(
                    f"Database đích đã có pipeline dùng namespace "
                    f"'{config.source_code}' ({other.name}). Hãy chọn database "
                    "hoặc mã nguồn khác để "
                    "không ghi đè bảng."
                )

    async def _assert_snapshot_quality_connection(
        self, config: SnapshotPipelineConfig
    ) -> None:
        """Quality audit is optional, but a selected sink must be usable Oracle."""
        if config.quality_connection_id is None:
            return
        connection = await self.conn_repo.get_by_id(config.quality_connection_id)
        if connection is None:
            raise NotFoundException(
                f"quality_connection {config.quality_connection_id} không tồn tại"
            )
        if connection.db_type != "oracle":
            raise ValidationException(
                "Nhật ký đối soát Snapshot SSH yêu cầu connection loại Oracle"
            )
        if not connection.encrypted_password or not connection.password_iv:
            raise ValidationException(
                "Connection Oracle ghi đối soát chưa có mật khẩu"
            )

    async def _update_snapshot_direct(
        self, pipe: Pipeline, payload: PipelineUpdate
    ) -> Pipeline:
        provided = payload.model_dump(exclude_unset=True)
        allowed = {
            "name",
            "description",
            "status",
            "source_connection_id",
            "sink_database",
            "sink_schema",
            "snapshot_config",
        }
        unsupported = sorted(set(provided) - allowed)
        if unsupported:
            raise ValidationException(
                "Pipeline Snapshot SSH chỉ cho sửa tên, mô tả, trạng thái, nguồn và đích; "
                f"không nhận: {', '.join(unsupported)}"
            )
        if payload.status is not None and payload.status not in {"active", "inactive"}:
            raise ValidationException(
                "Pipeline Snapshot SSH chỉ hỗ trợ trạng thái active/inactive"
            )
        if payload.name is not None and payload.name != pipe.name:
            existing = await self.pipe_repo.get_by_name(payload.name)
            if existing and existing.id != pipe.id:
                raise ConflictException(f"Tên pipeline '{payload.name}' đã tồn tại")
            pipe.name = payload.name
        if "description" in provided:
            pipe.description = payload.description
        old_cfg = SnapshotPipelineConfig.model_validate(pipe.snapshot_config or {})
        config = payload.snapshot_config or old_cfg
        if payload.sink_database is not None and payload.sink_database != config.target_database:
            raise ValidationException(
                "sink_database phải khớp snapshot_config.target_database"
            )
        if payload.sink_schema is not None and payload.sink_schema != config.target_database:
            raise ValidationException(
                "sink_schema phải khớp snapshot_config.target_database"
            )

        routing_changed = (
            config.target_database.casefold() != old_cfg.target_database.casefold()
            or (config.raw_database or config.target_database).casefold()
            != (old_cfg.raw_database or old_cfg.target_database).casefold()
            or config.raw_table_name_mode != old_cfg.raw_table_name_mode
            or config.source_code.casefold() != old_cfg.source_code.casefold()
            or (
                payload.source_connection_id is not None
                and payload.source_connection_id != pipe.source_connection_id
            )
        )
        if routing_changed:
            in_flight = (
                await self.pipe_repo.session.execute(
                    select(PipelineRun.id)
                    .where(
                        PipelineRun.pipeline_id == pipe.id,
                        PipelineRun.status.in_(_IN_FLIGHT_RUN_STATUSES),
                    )
                    .limit(1)
                )
            ).scalar_one_or_none()
            if in_flight is not None:
                raise ConflictException(
                    "Pipeline đang có run chưa kết thúc; hãy chờ run xong trước khi đổi nguồn/đích."
                )

        if payload.source_connection_id is not None:
            source_conn = await self.conn_repo.get_by_id(payload.source_connection_id)
            if source_conn is None:
                raise NotFoundException(
                    f"source_connection {payload.source_connection_id} không tồn tại"
                )
            if source_conn.db_type != "snapshot_folder":
                raise ValidationException(
                    "Snapshot SSH yêu cầu connection loại snapshot_folder"
                )
            pipe.source_connection_id = payload.source_connection_id

        await self._assert_snapshot_namespace_available(config, exclude_id=pipe.id)
        await self._assert_snapshot_quality_connection(config)
        # JSON mode: `quality_connection_id` is a UUID, which the JSONB column
        # cannot take as is — every edit of a pipeline that logs quality
        # failed with a 500 (rename of HRM, 22/10/2026).
        pipe.snapshot_config = config.model_dump(mode="json")

        # Re-assert routing invariants on every update, including rows altered
        # outside the API.
        pipe.sink_database = config.target_database
        pipe.sink_schema = config.target_database
        if payload.status is not None:
            pipe.status = payload.status
        pipe.schedule_type = "manual"
        pipe.cron_expression = None
        pipe.next_run_at = None
        pipe.seatunnel_job_config = None
        pipe.seatunnel_job_id = None
        pipe.dbt_model_name = None
        pipe.version = (pipe.version or 1) + 1
        return await self.pipe_repo.update(pipe)

    # ─── CRUD ────────────────────────────────────────────────────────────
    async def create(self, payload: PipelineCreate, user_id: UUID) -> Pipeline:
        # Unique name
        if await self.pipe_repo.get_by_name(payload.name):
            raise ConflictException(f"Tên pipeline '{payload.name}' đã tồn tại")

        # Validate source_connection FK
        source_conn = await self.conn_repo.get_by_id(payload.source_connection_id)
        if not source_conn:
            raise NotFoundException(
                f"source_connection {payload.source_connection_id} không tồn tại"
            )
        reader_ceiling = _safe_pipeline_reader_ceiling(source_conn)
        if payload.parallelism > reader_ceiling:
            raise ValidationException(
                f"parallelism={payload.parallelism} vượt mức an toàn "
                f"{reader_ceiling} của connection '{source_conn.name}'. "
                "Hãy tăng Kích thước nhóm kết nối sau khi DBA nâng giới hạn "
                "session, hoặc giảm số reader."
            )

        # Native SingleStore has exactly one operator-managed physical target.
        # Client/persisted compatibility fields cannot override .env routing.
        if settings.DATALAKE_DIALECT.lower() == "singlestore":
            from app.core.lakehouse_dsn import managed_lakehouse_database

            managed_db = managed_lakehouse_database()
            updates = {"sink_database": managed_db, "sink_schema": managed_db}
            payload = payload.model_copy(update=updates)

        if payload.snapshot_config is not None:
            if source_conn.db_type != "snapshot_folder":
                raise ValidationException(
                    "snapshot_config chỉ dùng với connection loại snapshot_folder"
                )
            if (
                "sink_database" in payload.model_fields_set
                and payload.sink_database != payload.snapshot_config.target_database
            ):
                raise ValidationException(
                    "sink_database phải khớp snapshot_config.target_database"
                )
            if (
                "sink_schema" in payload.model_fields_set
                and payload.sink_schema != payload.snapshot_config.target_database
            ):
                raise ValidationException(
                    "sink_schema phải khớp snapshot_config.target_database"
                )
            return await self._create_snapshot_direct(
                payload, payload.snapshot_config, user_id
            )
        if source_conn.db_type == "snapshot_folder":
            raise ValidationException(
                "Connection snapshot_folder yêu cầu snapshot_config HRM"
            )

        # Validate depends_on FK (nếu có)
        if payload.depends_on_pipeline_id is not None:
            dep = await self.pipe_repo.get_by_id(payload.depends_on_pipeline_id)
            if not dep:
                raise NotFoundException(
                    f"depends_on_pipeline {payload.depends_on_pipeline_id} không tồn tại"
                )

        # [D-033] Lazy mode: skip tables persistence + codegen ở create-time.
        # Expand sẽ chạy tại trigger qua source_table_cache.
        selector = payload.source_selector or SourceSelector(mode="explicit")
        if selector.mode != "explicit":
            return await self._create_lazy(payload, selector, user_id)

        # Resolve tables list (multi hoặc legacy single)
        tables_data = _resolve_tables_from_payload(payload)

        # SingleStore has a flat target namespace and therefore needs a source
        # prefix. Iceberg/StarRocks keeps the Lake namespace and the explicit
        # sink name chosen by the operator, but names it UPPERCASE the same way.
        if settings.DATALAKE_DIALECT.lower() == "singlestore":
            tables_data = _apply_sink_convention(
                tables_data, effective_sink_table_prefix(source_conn)
            )
        else:
            tables_data = _apply_lake_sink_convention(
                tables_data, effective_sink_table_prefix(source_conn)
            )

        # [D-056] Per-table sync_mode validation: mọi row sync_mode='incremental'
        # (explicit hoặc fall back về pipeline-level) phải có watermark_column.
        # Pydantic đã check ở model_validator nhưng giữ guard ở service vì
        # legacy single-table path không đi qua đó.
        for t in tables_data:
            row_mode = t.sync_mode or payload.sync_mode
            if row_mode == "incremental" and not t.watermark_column and not t.source_set:
                raise ValidationException(
                    f"tables[{t.ordinal}] sync_mode='incremental' yêu cầu "
                    f"watermark_column (source_table={t.source_table!r})"
                )
            # [D-056 Phase 2] delete_handling cross-field: chỉ có nghĩa khi
            # incremental; 'hard' chưa implement codegen → reject.
            dh = t.delete_handling or "none"
            if dh != "none" and row_mode != "incremental":
                raise ValidationException(
                    f"tables[{t.ordinal}] delete_handling={dh!r} chỉ áp dụng "
                    f"khi sync_mode='incremental' (source_table={t.source_table!r})"
                )
            if dh == "hard":
                raise ValidationException(
                    f"tables[{t.ordinal}] delete_handling='hard' chưa được "
                    f"hỗ trợ (defer Phase 3 — dùng 'soft' hoặc 'none')"
                )
            validate_source_filter(
                t.where_filter,
                watermark_column=(
                    t.watermark_column if row_mode == "incremental" else None
                ),
            )

        # Validate schedule_type='cron' phải có cron_expression
        if payload.schedule_type == "cron" and not payload.cron_expression:
            raise ValidationException(
                "schedule_type='cron' yêu cầu cron_expression"
            )
        if payload.schedule_type == "event" and not payload.depends_on_pipeline_id:
            raise ValidationException(
                "schedule_type='event' yêu cầu depends_on_pipeline_id"
            )

        # Tạo Pipeline (legacy fields populated từ tables_data[0] cho backward compat)
        primary = tables_data[0]
        pipe = Pipeline(
            name=payload.name,
            description=payload.description,
            source_connection_id=payload.source_connection_id,
            source_schema=primary.source_schema,
            source_table=primary.source_table,
            sink_database=payload.sink_database,
            sink_schema=payload.sink_schema,
            sink_table=primary.sink_table,
            # One table: the pipeline's mode is that table's, like every other
            # legacy field here. The wizard sends its step default otherwise.
            sync_mode=(
                (primary.sync_mode or payload.sync_mode)
                if len(tables_data) == 1
                else payload.sync_mode
            ),
            watermark_column=primary.watermark_column,
            field_mappings=[m.model_dump() for m in primary.field_mappings],
            where_filter=primary.where_filter,
            batch_size=payload.batch_size,
            partition_column=payload.partition_column,
            parallelism=payload.parallelism,
            error_handling=payload.error_handling,
            schedule_type=payload.schedule_type,
            cron_expression=payload.cron_expression,
            depends_on_pipeline_id=payload.depends_on_pipeline_id,
            created_by=user_id,
            status="draft",
            source_selector={"mode": "explicit"},
            mapping_rules=payload.mapping_rules,
        )
        created = await self.pipe_repo.create(pipe)

        # [C6 2026-05-18] Cross-pipeline sink collision → hard block 409.
        # Trước đây chỉ FE check soft qua GET /sink-collisions. Bug: 2 user
        # cùng deploy 2 pipeline cùng sink (race) → cả 2 cùng ghi 1 Iceberg
        # table → corrupt. Service phải block.
        sink_names = [t.sink_table for t in tables_data]
        collisions = await self.pipe_repo.find_sink_collisions(
            payload.sink_schema, sink_names, exclude_pipeline_id=None, lock=True
        )
        if collisions:
            details = ", ".join(
                f"{sink} (đã có ở pipeline '{pname}')"
                for sink, _pid, pname in collisions
            )
            raise ConflictException(
                f"sink_table trùng với pipeline khác trong schema "
                f"'{payload.sink_schema}': {details}"
            )

        # Insert N pipeline_tables rows
        tables_orm = [
            _to_pipeline_table(
                created.id, t, default_sync_mode=payload.sync_mode
            )
            for t in tables_data
        ]
        await self.tables_repo.replace_for_pipeline(created.id, tables_orm)

        # ─── Codegen side-effect ─────────────────────────────────────────
        # Multi-source/sink HOCON + N dbt staging files. Thành công → active.
        # Thất bại → raise → DB rollback (no record).
        # [081 / 2026-06-10] dispatch router theo source.db_type — JDBC giữ
        # legacy path; file/rest_api dùng template mới (LocalFile/S3File/Http).
        try:
            if _check_source_set_tables(source_conn, tables_orm):
                # A source set is planned against the source dictionary when it
                # runs (members, columns, months); nothing to read at save.
                created.seatunnel_job_config = _SOURCE_SET_JOB_PLACEHOLDER
                write_dbt_staging_for_tables(created, tables_orm, self.dbt_root)
                created.dbt_model_name = model_name_for_sink(primary.sink_table)
                created.status = "active"
                created = await self.pipe_repo.update(created)
                logger.info("pipeline_created", pipeline_id=str(created.id), name=created.name,
                            tables=len(tables_orm), source_set=True)
                return created
            # [2026-06-11] Oracle: nạp metadata cột để CAST bare-NUMBER —
            # xem source_columns.fetch_columns_by_table (DB khác trả {}).
            cols_map = await fetch_columns_by_table(
                self.pipe_repo.session, source_conn.id, tables_orm,
                source_conn.db_type,
            )
            # A table joining a pipeline gets its index health verified now,
            # not at the next nightly crawl.
            await ensure_index_health(
                self.pipe_repo.session, source_conn,
                [(t.source_schema, t.source_table) for t in tables_orm], cols_map,
            )
            # [SS fork 2026-08-07] row_count_est từ catalog để auto-decide
            # partition_column + parallelism per-table (chuẩn Airbyte/DMS).
            rowcount_map = await fetch_row_count_by_table(
                self.pipe_repo.session, source_conn.id, tables_orm,
            )
            # Resolve discrete reader domains here too, not only at trigger.
            # Without them this save-time codegen falls back to a range split
            # and its extra split-planner session, so the reader-budget guard
            # rejects a configuration that is actually within budget.
            # Segments are not among them: every run reads its own, and the
            # stored config is a display snapshot.
            pvals_map = await resolve_partition_values(
                source_conn, tables_orm, probe_segments=False,
            )
            await _store_partition_costs(source_conn, tables_orm)
            hocon = _first_wave_or_dispatch(
                created, source_conn, tables_orm,
                columns_by_table=cols_map,
                row_count_by_table=rowcount_map,
                partition_values_by_table=pvals_map,
            )
            write_dbt_staging_for_tables(created, tables_orm, self.dbt_root)
            created.seatunnel_job_config = hocon
            created.dbt_model_name = model_name_for_sink(primary.sink_table)
            created.status = "active"
            created = await self.pipe_repo.update(created)
        except (OSError, ValidationException) as e:
            logger.error(
                "pipeline_codegen_failed",
                pipeline_id=str(created.id),
                error=str(e),
            )
            raise

        logger.info(
            "pipeline_created",
            pipeline_id=str(created.id),
            name=created.name,
            sync_mode=created.sync_mode,
            tables=len(tables_orm),
            dbt_model=created.dbt_model_name,
        )
        return created

    async def get(self, pipeline_id: UUID) -> Pipeline:
        pipe = await self.pipe_repo.get_by_id(pipeline_id)
        if not pipe:
            raise NotFoundException(f"Pipeline {pipeline_id} không tồn tại")
        return pipe

    async def _update_lazy(
        self,
        pipe: Pipeline,
        payload: PipelineUpdate,
        non_status_fields: set[str],
    ) -> Pipeline:
        """Update path cho pipeline lazy (source_selector.mode != 'explicit').
        Skip codegen + tables rebuild. KHÔNG cho chuyển sang explicit ngược lại."""
        if payload.tables is not None:
            raise ValidationException(
                "Pipeline lazy (pattern/schema_all) không nhận `tables`. "
                "Đổi `source_selector` hoặc delete + recreate."
            )
        new_selector = payload.source_selector
        if new_selector is not None:
            if new_selector.mode == "explicit":
                raise ValidationException(
                    "Không hỗ trợ chuyển pipeline lazy → explicit. "
                    "Delete + recreate."
                )
            pipe.source_selector = new_selector.model_dump(exclude_none=True)
            if new_selector.schema_name:
                pipe.source_schema = new_selector.schema_name

        # Unique name + scalar fields (cùng logic explicit path)
        if payload.name is not None and payload.name != pipe.name:
            existing = await self.pipe_repo.get_by_name(payload.name)
            if existing and existing.id != pipe.id:
                raise ConflictException(
                    f"Tên pipeline '{payload.name}' đã tồn tại"
                )
            pipe.name = payload.name

        for f in (
            "description",
            "sink_database",
            "sink_schema",
            "batch_size",
            "partition_column",
            "parallelism",
            "error_handling",
            "schedule_type",
            "cron_expression",
            "status",
        ):
            v = getattr(payload, f)
            if v is not None:
                setattr(pipe, f, v)

        if 'depends_on_pipeline_id' in payload.model_fields_set:
            pipe.depends_on_pipeline_id = payload.depends_on_pipeline_id
        if pipe.schedule_type == 'event' and not pipe.depends_on_pipeline_id:
            raise ValidationException('Lịch theo sự kiện yêu cầu pipeline đầu vào.')
        if pipe.schedule_type == "cron" and not pipe.cron_expression:
            raise ValidationException(
                "schedule_type='cron' yêu cầu cron_expression"
            )

        if non_status_fields:
            pipe.version = (pipe.version or 1) + 1

        updated = await self.pipe_repo.update(pipe)
        logger.info(
            "pipeline_updated_lazy",
            pipeline_id=str(updated.id),
            version=updated.version,
            mode=(updated.source_selector or {}).get("mode"),
        )
        return updated

    async def _detect_dangerous_value_changes(
        self, pipe: Pipeline, payload: PipelineUpdate
    ) -> list[str]:
        """Trả list field 'dangerous' THỰC SỰ đổi value so với pipe hiện tại.

        Wizard PUT gửi full payload (kể cả field unchanged), nên không thể
        gate trên presence — phải compare value. Field nằm trong
        `_SAFE_WHEN_ACTIVE` luôn được skip. `status` được caller bỏ riêng.
        """
        payload_dict = payload.model_dump(exclude_unset=True)
        changed: list[str] = []

        # Pre-load current tables 1 lần (chỉ khi cần)
        current_tables = None

        for field, new_val in payload_dict.items():
            if field == "status" or field in _SAFE_WHEN_ACTIVE:
                continue

            if field == "tables":
                if current_tables is None:
                    current_tables = await self.tables_repo.list_by_pipeline(
                        pipe.id
                    )
                current_norm = sorted(
                    (
                        {
                            "source_schema": t.source_schema or "",
                            "source_table": t.source_table or "",
                            "sink_table": t.sink_table or "",
                            "field_mappings": t.field_mappings or [],
                            "where_filter": t.where_filter,
                            "watermark_column": t.watermark_column,
                            "sync_mode": t.sync_mode,
                            "delete_handling": (
                                getattr(t, "delete_handling", None) or "none"
                            ),
                        }
                        for t in current_tables
                    ),
                    key=lambda r: (
                        r["source_schema"],
                        r["source_table"],
                        r["sink_table"],
                    ),
                )
                new_norm = sorted(
                    (
                        {
                            "source_schema": (t.get("source_schema") or ""),
                            "source_table": (t.get("source_table") or ""),
                            "sink_table": (t.get("sink_table") or ""),
                            "field_mappings": t.get("field_mappings") or [],
                            "where_filter": t.get("where_filter"),
                            "watermark_column": t.get("watermark_column"),
                            "sync_mode": t.get("sync_mode"),
                            "delete_handling": (
                                t.get("delete_handling") or "none"
                            ),
                        }
                        for t in (new_val or [])
                    ),
                    key=lambda r: (
                        r["source_schema"],
                        r["source_table"],
                        r["sink_table"],
                    ),
                )
                if current_norm != new_norm:
                    changed.append(field)
                continue

            if field == "field_mappings":
                current_val = pipe.field_mappings or []
                if (new_val or []) != current_val:
                    changed.append(field)
                continue

            if field in ("source_selector", "mapping_rules"):
                current_val = getattr(pipe, field, None) or {}
                if (new_val or {}) != current_val:
                    changed.append(field)
                continue

            # Scalar dangerous fields: source_connection_id, source_schema,
            # source_table, sink_database, sink_schema, sink_table,
            # sync_mode, watermark_column, where_filter, batch_size,
            # partition_column, parallelism, error_handling.
            current_val = getattr(pipe, field, None)
            # Normalize UUID vs str ở source_connection_id
            if field == "source_connection_id":
                current_str = str(current_val) if current_val is not None else None
                new_str = str(new_val) if new_val is not None else None
                if current_str != new_str:
                    changed.append(field)
                continue
            if new_val != current_val:
                changed.append(field)

        return changed

    async def update(self, pipeline_id: UUID, payload: PipelineUpdate) -> Pipeline:
        from app.services.pipeline_operations import record_revision
        if 'depends_on_pipeline_id' in payload.model_fields_set:
            await self.pipe_repo.session.execute(text('SELECT pg_advisory_xact_lock(11920260905)'))
        pipe = await self.get(pipeline_id)
        await self._assert_batch_lifecycle(pipe, "sửa", payload)
        await self.pipe_repo.session.execute(select(Pipeline.id).where(Pipeline.id == pipeline_id).with_for_update())
        await self.pipe_repo.session.refresh(pipe)
        if 'depends_on_pipeline_id' in payload.model_fields_set:
            await self._validate_dependency(pipe.id, payload.depends_on_pipeline_id)
        await record_revision(self.pipe_repo.session, pipe)
        old_schedule = (pipe.schedule_type, pipe.cron_expression, pipe.depends_on_pipeline_id)
        result = await self._update_config(pipeline_id, payload)
        if old_schedule != (result.schedule_type, result.cron_expression, result.depends_on_pipeline_id):
            result.next_run_at = None
            result.last_event_run_id = None
        await record_revision(self.pipe_repo.session, result)
        # `updated_at` carries a server-side `onupdate`, so every flush that
        # touches this row expires the attribute to pick up the value the
        # database generated. The caller serialises the returned object with
        # Pydantic, which is synchronous — the refresh that expiry demands
        # would fire there with no greenlet and raise MissingGreenlet. Editing
        # the schedule is what reliably triggers it: that is the branch above
        # that dirties the row, so those saves returned a 500 while every
        # other field saved fine. Load the values here, inside async context.
        await self.pipe_repo.session.refresh(result)
        return result

    async def _validate_dependency(self, pipeline_id, dependency_id):
        seen = {pipeline_id}
        while dependency_id:
            if dependency_id in seen:
                raise ValidationException('Quan hệ phụ thuộc tạo vòng lặp. Hãy chọn pipeline không phụ thuộc ngược vào pipeline này.')
            seen.add(dependency_id)
            row = (await self.pipe_repo.session.execute(select(Pipeline.id, Pipeline.depends_on_pipeline_id).where(Pipeline.id == dependency_id))).first()
            if row is None:
                raise NotFoundException('Pipeline phụ thuộc không tồn tại.')
            dependency_id = row.depends_on_pipeline_id

    async def _update_config(self, pipeline_id: UUID, payload: PipelineUpdate) -> Pipeline:
        pipe = await self.get(pipeline_id)
        await self.pipe_repo.session.execute(
            select(Pipeline.id).where(Pipeline.id == pipeline_id).with_for_update()
        )
        await self.pipe_repo.session.refresh(pipe)
        if payload.expected_version is not None and payload.expected_version != pipe.version:
            raise ConflictException("Pipeline đã được người khác cập nhật. Hãy tải phiên bản mới và kiểm tra thay đổi trước khi lưu lại.")
        original_source_connection_id = pipe.source_connection_id

        # SingleStore exposes one operator-managed physical namespace.  Treat
        # wire fields as compatibility-only on update as well as create, so an
        # older client cannot persist a per-pipeline override after the global
        # target changes.
        if settings.DATALAKE_DIALECT.lower() == "singlestore":
            from app.core.lakehouse_dsn import managed_lakehouse_database

            managed_db = managed_lakehouse_database()
            normalized_updates = {}
            if pipe.snapshot_config is not None or payload.sink_database is not None:
                normalized_updates["sink_database"] = managed_db
            if pipe.snapshot_config is not None or payload.sink_schema is not None:
                normalized_updates["sink_schema"] = managed_db
            if normalized_updates:
                payload = payload.model_copy(update=normalized_updates)

        if pipe.snapshot_config is not None:
            return await self._update_snapshot_direct(pipe, payload)
        if payload.snapshot_config is not None:
            raise ValidationException(
                "Không hỗ trợ chuyển pipeline thường thành HRM snapshot; hãy tạo pipeline mới"
            )

        budget_connection_id = (
            payload.source_connection_id or pipe.source_connection_id
        )
        budget_conn = await self.conn_repo.get_by_id(budget_connection_id)
        if budget_conn is None:
            raise NotFoundException(
                f"source_connection {budget_connection_id} không tồn tại"
            )
        reader_ceiling = _safe_pipeline_reader_ceiling(budget_conn)
        if payload.parallelism is not None and payload.parallelism > reader_ceiling:
            raise ValidationException(
                f"parallelism={payload.parallelism} vượt mức an toàn "
                f"{reader_ceiling} của connection '{budget_conn.name}'. "
                "Hãy tăng Kích thước nhóm kết nối sau khi DBA nâng giới hạn "
                "session, hoặc giảm số reader."
            )

        # Chỉ allow update khi draft/inactive — active phải pause trước
        # NGOẠI LỆ: cho phép chỉnh `status` + các metadata-only field
        # (schedule, retry, recon, name/desc/depends_on). Wizard PUT thường
        # gửi full payload (kể cả field chưa đổi), nên phải SO VALUE chứ
        # không chỉ so presence — banking complaint 2026-05-26: đổi cron
        # ở Step 5 bị 409 dù tables/sink chưa đụng.
        non_status_fields = {
            k for k, v in payload.model_dump(exclude_unset=True).items() if k not in {"status", "expected_version"}
        }
        dangerous = await self._detect_dangerous_value_changes(pipe, payload)
        if dangerous:
            in_flight = (
                await self.pipe_repo.session.execute(
                    select(PipelineRun.id)
                    .where(
                        PipelineRun.pipeline_id == pipe.id,
                        PipelineRun.status.in_(_IN_FLIGHT_RUN_STATUSES),
                    )
                    .limit(1)
                )
            ).scalar_one_or_none()
            if in_flight is not None:
                raise ConflictException(
                    "Pipeline đang có run chưa kết thúc — không thể sửa cấu hình "
                    "nguồn/bảng/sink/sync lúc job đang chạy. Hãy dừng hoặc chờ "
                    "run kết thúc rồi chỉnh sửa."
                )
            if pipe.status == "active":
                raise ConflictException(
                    f"Pipeline đang 'active' — không thể đổi cấu hình "
                    f"codegen ({', '.join(sorted(dangerous))}). Chuyển "
                    f"'inactive' trước khi cập nhật."
                )

        # A persistent business filter and an incremental checkpoint form one
        # logical contract. Broadening the filter after a checkpoint would
        # skip older matching rows; narrowing it would leave stale rows in
        # SingleStore. Require one safe full reload instead of silently
        # accepting an inconsistent target.
        if payload.tables is not None:
            current_tables = await self.tables_repo.list_by_pipeline(pipe.id)
            current_by_source = {
                ((t.source_schema or "").casefold(), t.source_table.casefold()): t
                for t in current_tables
            }
            state = (
                pipe.last_sync_state
                if isinstance(pipe.last_sync_state, dict)
                else {}
            )
            state_tables = state.get("tables", {})
            if not isinstance(state_tables, dict):
                state_tables = {}
            for new_table in payload.tables:
                key = (
                    (new_table.source_schema or "").casefold(),
                    new_table.source_table.casefold(),
                )
                old_table = current_by_source.get(key)
                if old_table is None:
                    continue
                old_filter = (old_table.where_filter or "").strip()
                new_filter = (new_table.where_filter or "").strip()
                if old_filter == new_filter:
                    continue
                new_mode = new_table.sync_mode or pipe.sync_mode
                old_state = state_tables.get(old_table.sink_table, {})
                checkpoint = (
                    old_state.get("last_watermark")
                    if isinstance(old_state, dict)
                    else None
                )
                if checkpoint is None and len(current_tables) == 1:
                    checkpoint = state.get("last_watermark")
                if checkpoint is not None and new_mode == "incremental":
                    raise ConflictException(
                        f"Không thể đổi bộ lọc nguồn của bảng "
                        f"{new_table.source_table!r} khi checkpoint "
                        f"{checkpoint!r} vẫn còn. Hãy chuyển bảng sang Full "
                        "load, lưu và chạy lại một lần; sau đó mới chuyển lại "
                        "Incremental. Việc này tránh bỏ sót hoặc giữ dữ liệu cũ."
                    )
        elif payload.where_filter is not None:
            effective_watermark = (
                payload.watermark_column or pipe.watermark_column
            )
            effective_mode = payload.sync_mode or pipe.sync_mode
            validate_source_filter(
                payload.where_filter,
                watermark_column=(
                    effective_watermark
                    if effective_mode == "incremental"
                    else None
                ),
            )
            if (
                (payload.where_filter or "").strip()
                != (pipe.where_filter or "").strip()
                and effective_mode == "incremental"
                and isinstance(pipe.last_sync_state, dict)
                and pipe.last_sync_state.get("last_watermark") is not None
            ):
                raise ConflictException(
                    "Không thể đổi bộ lọc nguồn khi checkpoint incremental "
                    "vẫn còn. Hãy chạy Full load một lần trước khi chuyển lại "
                    "Incremental."
                )

        # [D-033] Lazy pipeline update: chuyển mode (explicit↔lazy) chưa hỗ trợ
        # — user delete + recreate. Update fields thường (name/schedule/...)
        # và source_selector replacement vẫn OK miễn là KHÔNG đổi mode.
        current_selector_mode = (pipe.source_selector or {}).get("mode", "explicit")
        new_selector = payload.source_selector
        if current_selector_mode != "explicit" or (
            new_selector is not None and new_selector.mode != "explicit"
        ):
            return await self._update_lazy(pipe, payload, non_status_fields)

        # Unique name
        if payload.name is not None and payload.name != pipe.name:
            existing = await self.pipe_repo.get_by_name(payload.name)
            if existing and existing.id != pipe.id:
                raise ConflictException(f"Tên pipeline '{payload.name}' đã tồn tại")
            pipe.name = payload.name

        # FK validation
        if payload.source_connection_id is not None:
            conn = await self.conn_repo.get_by_id(payload.source_connection_id)
            if not conn:
                raise NotFoundException(
                    f"source_connection {payload.source_connection_id} không tồn tại"
                )
            pipe.source_connection_id = payload.source_connection_id

        if 'depends_on_pipeline_id' in payload.model_fields_set:
            pipe.depends_on_pipeline_id = payload.depends_on_pipeline_id
        if payload.depends_on_pipeline_id is not None:
            if payload.depends_on_pipeline_id == pipe.id:
                raise ValidationException(
                    "depends_on_pipeline_id không được trỏ tới chính nó"
                )
            dep = await self.pipe_repo.get_by_id(payload.depends_on_pipeline_id)
            if not dep:
                raise NotFoundException(
                    f"depends_on_pipeline {payload.depends_on_pipeline_id} không tồn tại"
                )
            pipe.depends_on_pipeline_id = payload.depends_on_pipeline_id

        # Apply remaining scalar fields (legacy + group)
        for f in (
            "description",
            "source_schema",
            "source_table",
            "sink_database",
            "sink_schema",
            "sink_table",
            "sync_mode",
            "watermark_column",
            "where_filter",
            "batch_size",
            "partition_column",
            "parallelism",
            "error_handling",
            "schedule_type",
            "cron_expression",
            "status",
        ):
            v = getattr(payload, f)
            if v is not None or (f in payload.model_fields_set and f in {'description', 'source_schema', 'watermark_column', 'where_filter', 'partition_column', 'cron_expression'}):
                setattr(pipe, f, v)

        if payload.field_mappings is not None:
            pipe.field_mappings = [m.model_dump() for m in payload.field_mappings]

        # [D-038 Phase 3.7b] mapping_rules JSONB — replace whole dict if provided.
        if 'mapping_rules' in payload.model_fields_set:
            pipe.mapping_rules = payload.mapping_rules

        # ─── Resolve new tables list ─────────────────────────────────────
        # Nếu payload.tables provided → replace pipeline_tables hoàn toàn.
        # Nếu không, sync tables[0] với legacy fields (giữ consistency cho
        # single-table edit từ FE cũ).
        if payload.tables is not None:
            if not payload.tables:
                raise ValidationException("tables không được rỗng")
            sinks = [t.sink_table for t in payload.tables]
            if len(set(sinks)) != len(sinks):
                raise ValidationException(
                    "tables[].sink_table phải duy nhất trong cùng pipeline"
                )
            # [D-056] Per-table incremental — validate per-row watermark required.
            effective_mode = pipe.sync_mode
            for t in payload.tables:
                row_mode = t.sync_mode or effective_mode
                if row_mode == "incremental" and not t.watermark_column and not t.source_set:
                    raise ValidationException(
                        f"tables[{t.ordinal}] sync_mode='incremental' yêu cầu "
                        f"watermark_column (source_table={t.source_table!r})"
                    )
                # [D-056 Phase 2] delete_handling cross-field.
                dh = t.delete_handling or "none"
                if dh != "none" and row_mode != "incremental":
                    raise ValidationException(
                        f"tables[{t.ordinal}] delete_handling={dh!r} chỉ áp dụng "
                        f"khi sync_mode='incremental' (source_table={t.source_table!r})"
                    )
                if dh == "hard":
                    raise ValidationException(
                        f"tables[{t.ordinal}] delete_handling='hard' chưa "
                        f"được hỗ trợ (defer Phase 3 — dùng 'soft' hoặc 'none')"
                    )
                validate_source_filter(
                    t.where_filter,
                    watermark_column=(
                        t.watermark_column if row_mode == "incremental" else None
                    ),
                )
            # Re-assign ordinal cho deterministic
            new_data = [
                t.model_copy(update={"ordinal": i})
                for i, t in enumerate(payload.tables)
            ]
            _conn_for_slug = await self.conn_repo.get_by_id(
                pipe.source_connection_id
            )
            if _conn_for_slug is not None:
                if settings.DATALAKE_DIALECT.lower() == "singlestore":
                    new_data = _apply_sink_convention(
                        new_data, effective_sink_table_prefix(_conn_for_slug)
                    )
                else:
                    stored = {
                        (row.source_schema or "", row.source_table or ""): row.sink_table
                        for row in await self.tables_repo.list_by_pipeline(pipe.id)
                    }
                    new_data = _apply_lake_sink_convention(
                        new_data,
                        effective_sink_table_prefix(_conn_for_slug),
                        existing=stored,
                    )
            # [C6 2026-05-18] Cross-pipeline sink collision hard-block trên
            # update path — exclude_pipeline_id=pipe.id để self-overlap không
            # tính (vd user chỉ đổi sync_mode, sink giữ nguyên).
            collisions = await self.pipe_repo.find_sink_collisions(
                pipe.sink_schema,
                [t.sink_table for t in new_data],
                exclude_pipeline_id=pipe.id,
                lock=True,
            )
            if collisions:
                details = ", ".join(
                    f"{sink} (đã có ở pipeline '{pname}')"
                    for sink, _pid, pname in collisions
                )
                raise ConflictException(
                    f"sink_table trùng với pipeline khác trong schema "
                    f"'{pipe.sink_schema}': {details}"
                )
            new_tables = [
                _to_pipeline_table(pipe.id, t, default_sync_mode=pipe.sync_mode)
                for t in new_data
            ]
            # Wizard saves replace the declarative table config, but must not
            # silently reset operational schema history. Preserve the source
            # snapshot/profile for the same source object; otherwise an edit
            # could bypass a blocked drift by turning the next trigger into a
            # fake "first snapshot". A changed connection is a genuinely new
            # source and therefore starts with a clean snapshot.
            if original_source_connection_id == pipe.source_connection_id:
                old_by_source = {
                    (
                        (old.source_schema or "").casefold(),
                        old.source_table.casefold(),
                    ): old
                    for old in current_tables
                }
                for new_table, requested in zip(new_tables, new_data):
                    old = old_by_source.get(
                        (
                            (new_table.source_schema or "").casefold(),
                            new_table.source_table.casefold(),
                        )
                    )
                    if old is None:
                        continue
                    _keep_omitted_table_settings(new_table, requested, old)
                    new_table.source_schema_snapshot = old.source_schema_snapshot
                    requested_profile = new_table.numeric_profile
                    if requested_profile is None:
                        # Field omitted: preserve the whole measured contract.
                        new_table.numeric_profile = old.numeric_profile
                    else:
                        # Field present: replace only business overrides while
                        # retaining auto-measured columns not mentioned by the
                        # operator. An explicit empty map therefore clears old
                        # business overrides without throwing away observations.
                        old_profile = dict(old.numeric_profile or {})
                        old_cols = {
                            name: value
                            for name, value in old_profile.get("columns", {}).items()
                            if value.get("origin") != "business"
                        }
                        old_cols.update(requested_profile.get("columns", {}))
                        new_table.numeric_profile = {
                            **old_profile,
                            "columns": old_cols,
                            "checked_at": requested_profile["checked_at"],
                        }
                    # Measured per-value read costs are observations about the
                    # source, not configuration. A wizard save must not throw
                    # them away and send the reader packer back to guessing.
                    new_table.partition_value_costs = old.partition_value_costs
                    if old.sink_table.casefold() == new_table.sink_table.casefold():
                        new_table.sink_version = old.sink_version
            # Sync legacy fields với primary. Settings come from the reconciled
            # table, not the request: one the client left out was kept on the
            # table, and a later table-less save copies these back onto it.
            primary = new_data[0]
            pipe.source_schema = primary.source_schema
            pipe.source_table = primary.source_table
            pipe.sink_table = primary.sink_table
            pipe.field_mappings = list(new_tables[0].field_mappings or [])
            pipe.where_filter = new_tables[0].where_filter
            pipe.watermark_column = new_tables[0].watermark_column
            if len(new_tables) == 1:
                pipe.sync_mode = new_tables[0].sync_mode
            await self._refuse_dropping_flagged_tables(
                pipe.id, new_tables,
                preserve_identity=original_source_connection_id == pipe.source_connection_id,
            )
            tables_orm = await self.tables_repo.replace_for_pipeline(
                pipe.id, new_tables,
                preserve_identity=original_source_connection_id == pipe.source_connection_id,
            )
        else:
            # payload.tables không có trong PUT — caller chỉ đổi field khác
            # (status toggle, name, schedule, ...). Phải PRESERVE pipeline_tables
            # hiện tại — bug 2026-05-14: trước đây luôn rebuild 1 row từ legacy
            # fields, làm sập multi-table pipeline xuống còn 1 table khi user
            # bấm Run (gửi PUT {status:'active'}).
            existing = await self.tables_repo.list_by_pipeline(pipe.id)
            # Preserve rows for both single- and multi-table pipelines. The
            # previous single-table replacement dropped source_schema_snapshot
            # on harmless status/schedule updates and let a blocked schema be
            # accepted accidentally on the next run.
            if len(existing) == 1:
                primary = existing[0]
                primary.source_schema = pipe.source_schema
                primary.source_table = pipe.source_table
                primary.sink_table = pipe.sink_table
                primary.field_mappings = pipe.field_mappings or []
                primary.where_filter = pipe.where_filter
                primary.watermark_column = pipe.watermark_column
                # Unlike the fields above, the pipeline-level mode is never
                # synced from the table: the wizard leaves it at full_load
                # while the table is incremental. Copying it turned a one-period
                # reload into a full reload on the next schedule or post-load
                # save (01/10). Only a mode sent in this request may change it.
                if payload.sync_mode is not None:
                    primary.sync_mode = pipe.sync_mode
            tables_orm = existing

        # Cross-field validation sau khi merge
        # [D-056] Per-table check: mọi row sync_mode='incremental' phải có watermark.
        for t in tables_orm:
            if t.sync_mode == "incremental" and not t.watermark_column and not getattr(t, "source_set", None):
                raise ValidationException(
                    f"tables[{t.ordinal}] sync_mode='incremental' yêu cầu "
                    f"watermark_column (source_table={t.source_table!r})"
                )
            # [D-056 Phase 2] sanity check post-merge.
            dh = getattr(t, "delete_handling", None) or "none"
            if dh != "none" and t.sync_mode != "incremental":
                raise ValidationException(
                    f"tables[{t.ordinal}] delete_handling={dh!r} chỉ áp dụng "
                    f"khi sync_mode='incremental' (source_table={t.source_table!r})"
                )
            if dh == "hard":
                raise ValidationException(
                    f"tables[{t.ordinal}] delete_handling='hard' chưa "
                    f"được hỗ trợ (defer Phase 3)"
                )
        if pipe.schedule_type == "cron" and not pipe.cron_expression:
            raise ValidationException(
                "schedule_type='cron' yêu cầu cron_expression"
            )
        if pipe.schedule_type == "event" and not pipe.depends_on_pipeline_id:
            raise ValidationException(
                "schedule_type='event' yêu cầu depends_on_pipeline_id"
            )

        # [I2 Reconciliation v1.1] Apply recon fields + validate SQL/condition
        # via sqlglot before persist. Re-validated at execute time in
        # reconciliation_service as defence-in-depth. cdc_tolerance_seconds
        # only meaningful for pipeline_type='cdc' — UI should hide otherwise
        # but BE accepts (harmless when ignored).
        recon_changed = False
        for f in (
            "reconciliation_enabled",
            "count_source_sql",
            "count_condition",
            "reconciliation_cron",
            "cdc_tolerance_seconds",
        ):
            v = getattr(payload, f)
            if v is not None:
                setattr(pipe, f, v)
                recon_changed = True
        if pipe.reconciliation_enabled and not recon_changed and payload.tables is not None and tables_orm:
            # A table added (or re-added) to an already reconciled pipeline
            # needs its default rule too; rules used to be created only when
            # reconciliation was switched on, so such a table was never
            # row-count checked (30/10/2026: DNA_MTD after its re-add, two
            # TTS_MOI tables, a new TTS_CU table). Idempotent.
            await self._fan_out_recon_rules(pipe.id, tables_orm)
        if recon_changed and pipe.reconciliation_enabled:
            # Two paths at enable time:
            # 1) Per-table rules exist (or pipeline has pipeline_tables) →
            #    fan-out auto rules for any pipeline_table that doesn't have
            #    one yet. comparison_mode defaults to 'count' (cheapest fan-
            #    out default; operator can switch to checksum per-row in UI).
            # 2) Legacy single-SQL path — keep strict require_both validation
            #    so pipelines that opt into the legacy column at enable time
            #    still get a clean ValidationException, not a silent ERROR
            #    log every tick. The fan-out path takes precedence when
            #    tables_orm is non-empty (which it always is for D-028
            #    pipelines).
            if tables_orm:
                await self._fan_out_recon_rules(pipe.id, tables_orm)
            elif not pipe.count_source_sql or not pipe.count_condition:
                raise ValidationException(
                    "reconciliation_enabled=true yêu cầu count_source_sql + "
                    "count_condition (hoặc pipeline_tables để auto fan-out)"
                )
            # validate_* if operator still provided legacy SQL — defence in
            # depth even when per-table rules will take over at execute time.
            if pipe.count_source_sql and pipe.count_condition:
                validate_count_source_sql(pipe.count_source_sql)
                validate_count_condition(pipe.count_condition)

        # Bump version khi đổi config (ngoài status)
        if non_status_fields:
            pipe.version = (pipe.version or 1) + 1

        # ─── Re-gen codegen khi field ảnh hưởng output thay đổi ──────────
        codegen_fields = {
            "source_connection_id", "source_schema", "source_table",
            "sink_database", "sink_schema", "sink_table",
            "sync_mode", "watermark_column",
            "field_mappings", "where_filter",
            "batch_size", "partition_column", "parallelism",
            "tables",
        }
        if non_status_fields & codegen_fields:
            src_conn = await self.conn_repo.get_by_id(pipe.source_connection_id)
            if not src_conn:
                raise NotFoundException(
                    f"source_connection {pipe.source_connection_id} không tồn tại"
                )
            try:
                if _check_source_set_tables(src_conn, tables_orm):
                    write_dbt_staging_for_tables(pipe, tables_orm, self.dbt_root)
                    pipe.seatunnel_job_config = _SOURCE_SET_JOB_PLACEHOLDER
                    pipe.dbt_model_name = model_name_for_sink(tables_orm[0].sink_table)
                else:
                    # Cleanup file staging cũ KHÔNG còn trong tables_orm (sink_table đổi)
                    # [081 / 2026-06-10] dispatch router cho file/rest_api source.
                    cols_map = await fetch_columns_by_table(
                        self.pipe_repo.session, src_conn.id, tables_orm,
                        src_conn.db_type,
                    )
                    await ensure_index_health(
                        self.pipe_repo.session, src_conn,
                        [(t.source_schema, t.source_table) for t in tables_orm], cols_map,
                    )
                    rowcount_map = await fetch_row_count_by_table(
                        self.pipe_repo.session, src_conn.id, tables_orm,
                    )
                    # Same as create: no per-table segment probe while the
                    # row lock is held.
                    pvals_map = await resolve_partition_values(
                        src_conn, tables_orm, probe_segments=False,
                    )
                    await _store_partition_costs(src_conn, tables_orm)
                    hocon = _first_wave_or_dispatch(
                        pipe, src_conn, tables_orm,
                        columns_by_table=cols_map,
                        row_count_by_table=rowcount_map,
                        partition_values_by_table=pvals_map,
                    )
                    write_dbt_staging_for_tables(pipe, tables_orm, self.dbt_root)
                    pipe.seatunnel_job_config = hocon
                    pipe.dbt_model_name = model_name_for_sink(tables_orm[0].sink_table)
            except (OSError, ValidationException) as e:
                logger.error(
                    "pipeline_codegen_regen_failed",
                    pipeline_id=str(pipe.id),
                    error=str(e),
                )
                raise

        updated = await self.pipe_repo.update(pipe)
        logger.info(
            "pipeline_updated",
            pipeline_id=str(updated.id),
            version=updated.version,
            status=updated.status,
            tables=len(tables_orm),
        )
        return updated

    async def _assert_batch_lifecycle(
        self,
        pipe: Pipeline,
        action: str,
        payload: PipelineUpdate | None = None,
    ) -> None:
        """Refuse a batch-shaped mutation on a pipeline that is not batch.

        `/pipelines/{id}` is the batch surface — its list is hard-filtered to
        `pipeline_type='batch'` — but the item routes never were, so a CDC
        pipeline id reached this service and got deleted or edited as if it
        were batch. CDC has its own lifecycle at `/pipelines/cdc/{id}` that
        confirms the SeaTunnel writers are stopped and removes the connector;
        skipping it leaves jobs streaming into a target whose metadata is gone.

        One thing is genuinely shared: the reconciliation settings. The
        Reconciliation tab is the same component for both kinds and saves
        through this route, so an update touching only those fields is
        allowed. Refusing it outright, as the first version of this guard did,
        broke "Lưu" on every CDC pipeline's reconciliation tab.
        """
        ptype = (pipe.pipeline_type or "batch").strip().lower()
        if ptype != "batch" and payload is not None:
            touched = set(payload.model_fields_set) - {"expected_version"}
            if touched and touched <= _SHARED_WITH_NON_BATCH:
                return
        if ptype != "batch":
            raise ValidationException(
                f"Pipeline {pipe.name!r} thuộc loại {ptype!r}; không {action} "
                f"được qua đường chung. Dùng vòng đời riêng của {ptype} "
                f"(/pipelines/{ptype}/{{id}}) để dừng writer đúng cách."
            )

    async def _assert_no_inflight_run(self, pipe: Pipeline, action: str) -> None:
        """Refuse while a run of this pipeline is still executing.

        Deleting cascades `pipeline_runs`/`pipeline_tables` and removes the dbt
        staging files, but it does not stop the SeaTunnel job that is writing
        right now. That job keeps writing into `_vN` tables belonging to a run
        row that no longer exists — the same zombie-writer shape that corrupted
        a later run on 2026-09-11.
        """
        from app.services.pipeline_run_service import _IN_FLIGHT_TRIGGER_STATUSES

        busy = (
            await self.pipe_repo.session.execute(
                select(PipelineRun.id, PipelineRun.status)
                .where(
                    PipelineRun.pipeline_id == pipe.id,
                    PipelineRun.status.in_(sorted(_IN_FLIGHT_TRIGGER_STATUSES)),
                )
                .limit(1)
            )
        ).first()
        if busy is not None:
            raise ConflictException(
                f"Pipeline {pipe.name!r} đang có run ở trạng thái "
                f"{busy.status!r}; không {action} khi còn job đang ghi. "
                "Hãy huỷ run đó và đợi nó dừng hẳn trước."
            )

    async def _refuse_dropping_flagged_tables(
        self, pipeline_id: UUID, new_tables: list[PipelineTable], *, preserve_identity: bool,
    ) -> None:
        """A table's source-readiness check goes with its row (FK CASCADE).

        Taking a table out and adding it back gives it a new row: on 28/10/2026
        that is how DNA_MTD lost its BI completion flag and loaded the next day
        without waiting for it. Removing such a table must be a decision about
        the check, taken where the check is managed — so refuse, and say which.
        The key is the one ``replace_for_pipeline`` keeps a row by.
        """
        kept = {
            (t.source_schema or "", t.source_table, t.sink_table) for t in new_tables
        } if preserve_identity else set()
        dropped = {
            t.id: t for t in await self.tables_repo.list_by_pipeline(pipeline_id)
            if (t.source_schema or "", t.source_table, t.sink_table) not in kept
        }
        if not dropped:
            return
        rows = (await self.pipe_repo.session.execute(
            select(PipelineReadinessCheck.name, PipelineReadinessCheck.pipeline_table_id)
            .where(PipelineReadinessCheck.pipeline_table_id.in_(list(dropped)))
            .order_by(PipelineReadinessCheck.name)
        )).all()
        if rows:
            details = "; ".join(f"{dropped[table_id].sink_table}: '{name}'" for name, table_id in rows)
            raise ConflictException(
                f"Bảng sắp bỏ khỏi pipeline đang có điều kiện bắt đầu ({details}). Bỏ bảng sẽ xoá luôn "
                "điều kiện này, kể cả khi thêm lại bảng ngay sau đó. Nếu thật sự muốn bỏ, hãy xoá điều kiện "
                "ở mục 'Điều kiện bắt đầu' của pipeline trước rồi lưu lại."
            )

    async def delete(self, pipeline_id: UUID) -> None:
        """Hard delete. FK CASCADE sẽ xóa pipeline_runs/pipeline_tables liên quan.
        Best-effort xóa luôn các file dbt staging."""
        pipe = await self.get(pipeline_id)
        await self._assert_batch_lifecycle(pipe, "xoá")
        await self._assert_no_inflight_run(pipe, "xoá")
        # `depends_on_pipeline_id` is a real foreign key, so deleting the head
        # of a chain while something still points at it fails in the database
        # and surfaces as a 500. Name the pipelines that have to go first, or
        # be repointed, instead of asking the operator to read a stack trace.
        dependents = (
            await self.pipe_repo.session.execute(
                select(Pipeline.name).where(
                    Pipeline.depends_on_pipeline_id == pipeline_id
                ).order_by(Pipeline.name)
            )
        ).scalars().all()
        if dependents:
            raise ConflictException(
                f"Không xoá được '{pipe.name}' vì còn pipeline chạy sau nó: "
                + ", ".join(dependents)
                + ". Hãy xoá hoặc đổi 'chạy sau' của các pipeline đó trước."
            )
        # Lấy tables TRƯỚC khi delete (CASCADE sẽ xóa pipeline_tables)
        tables = await self.tables_repo.list_by_pipeline(pipe.id)
        sink_names = [t.sink_table for t in tables]
        if not sink_names and pipe.sink_table:
            sink_names = [pipe.sink_table]
        # [D-033] Lazy pipeline: không có dbt staging — skip cleanup.
        if sink_names:
            remove_dbt_staging_for_sinks(sink_names, self.dbt_root)
        await self.pipe_repo.delete(pipe)
        logger.info("pipeline_deleted", pipeline_id=str(pipeline_id))

    async def list(
        self,
        skip: int = 0,
        limit: int = 20,
        status: str | None = None,
        search: str | None = None,
        sync_mode: str | None = None,
        source_connection_id: str | None = None,
        pipeline_type: str | None = None,
        run_state: str | None = None,
    ) -> tuple[list[Pipeline], int]:
        return await self.pipe_repo.list(
            skip=skip,
            limit=limit,
            status=status,
            search=search,
            sync_mode=sync_mode,
            source_connection_id=source_connection_id,
            pipeline_type=pipeline_type,
            run_state=run_state,
        )
