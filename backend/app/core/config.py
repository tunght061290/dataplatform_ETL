"""Application settings — đọc từ .env qua Pydantic Settings."""
from functools import lru_cache
from typing import List, Optional
import warnings

from pydantic import Field, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        case_sensitive=True,
        extra="ignore",
    )

    DATABASE_URL: str
    DATABASE_URL_SYNC: str
    TEST_DATABASE_URL: str = "postgresql+asyncpg://root:root_password@postgres:5432/dataplatform_test"
    DAGSTER_PG_URL: str
    # LEGACY (Phase 1-3) — Sprint B+ sẽ thay bằng STARROCKS_URL.
    # Optional để Sprint A có thể bỏ DATALAKE_* khỏi compose mà app vẫn boot.
    DATALAKE_URL: str | None = None
    DATALAKE_HOST: str = "postgres"
    DATALAKE_PORT: int = 5432
    DATALAKE_USER: str = "root"
    DATALAKE_PASSWORD: str = ""
    DATALAKE_DB: str = "datalake"

    # ─── Lakehouse (Sprint A — 2026-05-14) ───────────────────────────────
    # StarRocks compute (MySQL wire). None ở Phase 1-3 (engine lazy-init skip),
    # set khi Sprint B sink Iceberg.
    STARROCKS_URL: str | None = None
    DATALAKE_DIALECT: str = "starrocks"  # "postgres" | "starrocks" | "singlestore"

    # Canonical lakehouse DSN. STARROCKS_URL is accepted as a legacy input
    # alias for older compose profiles, but SingleStore runtime code uses this
    # neutral name exclusively.
    LAKEHOUSE_URL: str | None = None
    LAKEHOUSE_DATABASE: str | None = None

    @model_validator(mode="after")
    def _alias_lakehouse_url(self) -> "Settings":
        from app.core.lakehouse_dsn import resolve_lakehouse_config

        (
            self.LAKEHOUSE_URL,
            self.STARROCKS_URL,
            self.LAKEHOUSE_DATABASE,
            derived,
        ) = resolve_lakehouse_config(
            self.LAKEHOUSE_URL,
            self.STARROCKS_URL,
            self.LAKEHOUSE_DATABASE,
        )
        if derived:
            warnings.warn(
                "LAKEHOUSE_DATABASE was derived from LAKEHOUSE_URL; set the "
                "single authoritative LAKEHOUSE_DATABASE env value",
                DeprecationWarning,
                stacklevel=2,
            )
        return self
    # [2026-05-26] Hard cutover to Lakekeeper REST catalog. JDBC SqlCatalog
    # path removed entirely (PyIceberg SqlCatalog raises NotImplementedError
    # on create_view, blocking the CDC auto-VIEW pattern). The deprecated
    # ICEBERG_CATALOG_URI / ICEBERG_WAREHOUSE / ICEBERG_CATALOG_BACKEND
    # settings were dropped in this commit.
    # Lakekeeper default: http://lakekeeper:8181/catalog (internal DNS, port 8181).
    # Empty token = no auth (dev only). Production: set Bearer token from IdP.
    ICEBERG_REST_URI: str = "http://lakekeeper:8181/catalog"
    ICEBERG_REST_WAREHOUSE: str = "lakehouse"  # warehouse name registered in Lakekeeper
    ICEBERG_REST_TOKEN: str = ""
    # [2026-05-21] SR external catalog name (CREATE EXTERNAL CATALOG ...).
    # Mặc định `iceberg_catalog`. Nếu deployment đặt tên khác (ví dụ trùng
    # OM service entity name), override qua env STARROCKS_ICEBERG_CATALOG.
    STARROCKS_ICEBERG_CATALOG: str = "iceberg_catalog"
    # Iceberg namespace every ingest (batch, CDC, Snapshot SSH) writes to and
    # the one new pipelines default to. `raw` stays readable as the legacy
    # ingest namespace; this deployment moved to `raw_daily` on
    # 2026-09-27 (see app/core/lake_namespaces.py).
    LAKE_INGEST_NAMESPACE: str = "raw"
    S3_ENDPOINT: str = "http://minio:9000"
    S3_ACCESS_KEY: str = "minioadmin"
    S3_SECRET_KEY: str = "minioadmin"
    # [2026-06-10] Token đọc MinIO Prometheus metrics (capacity per-node/drive).
    # Để theo dõi dung lượng MinIO mà KHÔNG quét object: MinIO phơi capacity qua
    # `/minio/v2/metrics/{cluster,node}`. Endpoint cần auth nếu MinIO không bật
    # MINIO_PROMETHEUS_AUTH_TYPE=public. Lấy token: `mc admin prometheus generate
    # <alias> node` (read-only, chỉ metrics). Để rỗng nếu MinIO đã public.
    S3_METRICS_BEARER_TOKEN: str = ""
    # Sprint B (2026-05-14, REST cutover 2026-05-26): toggle SeaTunnel sink.
    # True = Iceberg sink via Lakekeeper REST catalog → MinIO bronze namespace;
    # False = legacy JDBC PG datalake sink (PG-as-datalake, plain JDBC sink type,
    # unrelated to Iceberg catalog backend — kept as emergency rollback only).
    USE_ICEBERG_SINK: bool = True

    # [Proposal 002 / 2026-05-28] Per-table post-mortem + partial_success
    # status for batch pipelines. When TRUE, after each SeaTunnel job
    # reaches terminal state the orchestrator probes Iceberg per sink_table
    # to determine which tables actually committed; runs where some tables
    # succeeded AND some failed are marked `partial_success` and become
    # eligible for the "Retry failed tables" endpoint. When FALSE (default),
    # the legacy all-or-nothing marking applies — every table inherits the
    # SeaTunnel job's final status, the run is `success` or `failed` only,
    # and retry-failed-tables endpoint returns 409 "not partial-success
    # capable". Has no effect when `USE_ICEBERG_SINK=False` because the
    # per-table detection requires Iceberg snapshot inspection. Recommended
    # default: FALSE in v1.1.0 staging week 1, flip TRUE after validation.
    BATCH_PARTIAL_SUCCESS_ENABLED: bool = False
    # While a multi-table SeaTunnel batch job is running, probe Iceberg
    # snapshots at this cadence and mark each committed table success
    # immediately. Effective only when BATCH_PARTIAL_SUCCESS_ENABLED and
    # USE_ICEBERG_SINK are both true.
    BATCH_TABLE_STATUS_REFRESH_SEC: float = 10.0

    # [FINAL_BATCH Section 65 / 2026-08-14] Optional platform metadata
    # cols on batch Iceberg raw tables. When TRUE, generator injects a
    # Sql transform stage that adds `_ingest_run_id` (string, run UUID)
    # and `_ingest_at` (timestamp) to every batched row; SeaTunnel Iceberg
    # sink auto-adds cols to the target schema on first write, and
    # subsequent runs reuse them for audit trails. Default FALSE because
    # this changes downstream table shape — enable only after operator
    # updates any BI/StarRocks views that project `*` on raw tables and
    # after ADR-014's "raw tables mirror source 100%" clause is updated
    # to allow platform metadata cols on the batch path (CDC-raw stays
    # unchanged, that path never routes through this flag). Only affects
    # batch generation (`generate_seatunnel_hocon_for_tables`), NOT the
    # CDC generator or file/http variants.
    BATCH_INGEST_METADATA_COLS_ENABLED: bool = False

    # StarRocks FE HTTP port for Stream Load (DuckDB → gold tables).
    STARROCKS_FE_HTTP_HOST: str = "starrocks-fe"
    STARROCKS_FE_HTTP_PORT: int = 8030
    STARROCKS_LOAD_USER: str = "root"
    STARROCKS_LOAD_PASSWORD: str = ""

    # ─── Redis ───────────────────────────────────────────────────────────
    REDIS_URL: str
    REDIS_PASSWORD: str = ""

    # ─── External services ───────────────────────────────────────────────
    SEATUNNEL_API_URL: str = "http://seatunnel:5801"
    # JSON map of Zeta member attributes a batch job must run on, e.g.
    # {"dp_egress": "all_sources"}; empty = any worker. Batch readers open JDBC
    # connections to the sources from whichever node holds their slot, and on
    # the lake cluster node .94 had no route to BSS/BI/CSDH (25/09), so
    # batch is pinned to the node that has one until the firewall is opened.
    # Needs the same attribute under `member-attributes` in that node's
    # hazelcast.yaml. CDC table reloads and bulk snapshots read the source
    # too and are pinned the same way; CDC Job B reads Kafka and is not.
    SEATUNNEL_BATCH_TAG_FILTER: str = ""
    SEATUNNEL_HTTP_TIMEOUT: float = 10.0     # giây — timeout 1 HTTP call (poll/status)
    # [2026-06-24] Zeta cluster .96 + .94 (2-node, scale-out CDC many-jobs).
    # App submit vào .96; Zeta phân task batch+CDC ra cả 2 node. Health-check
    # cảnh báo khi số member tụt dưới ngưỡng (1 node rời cluster → mất nửa
    # compute âm thầm). =1 cho dev/single-node. Topology cluster cấu hình ở
    # hazelcast.yaml trên host, KHÔNG ở app — xem docs/golive/03-ha-tang.
    SEATUNNEL_CLUSTER_EXPECTED_MEMBERS: int = 2
    # Submit-job CHẶN đồng bộ trong khi SeaTunnel xử lý "save mode" (tạo N bảng
    # Iceberg qua REST catalog). Job nhiều bảng (vd 13 bảng) tốn >10s → dùng
    # timeout riêng dài hơn, KHÔNG dùng chung với poll (poll cần fail-fast khi
    # cluster hang). (audit 2026-05-31: orphaned-job do submit timeout 10s)
    # Submit also blocks while SeaTunnel asks Oracle for every source query's
    # column metadata. At night BSS took 57 s, then 5.5 min, for the first two
    # DIACHI_HDTB readers (05/10, 6.5 min in all); the job then read 65M rows in
    # ~4 min, but the run had already given up at 120 s and the staged branch
    # was never published (tables stale since 29/09 and 02/10).
    SEATUNNEL_SUBMIT_TIMEOUT: float = 900.0   # giây — timeout riêng cho submit-job
    # Dedicated batch-worker floor matching SEATUNNEL_SUBMIT_TIMEOUT (paired with
    # 30s heartbeat pump during submit so orphan_run_sweeper never reaps a slow
    # OracleCatalog metadata probe).
    BATCH_SEATUNNEL_SUBMIT_TIMEOUT: float = 900.0
    SEATUNNEL_POLL_INTERVAL_SEC: float = 3.0 # giây — interval poll job-info
    # A one-reader 3.78B-row Oracle slice takes ~66h at the observed 15.9k/s;
    # a 6h cap would kill healthy work. Use a 96h hard ceiling and pair it with
    # the much shorter no-progress watchdog below so genuinely hung jobs still
    # stop promptly instead of consuming the source for four days.
    SEATUNNEL_JOB_TIMEOUT_SEC: int = 345600  # 96 giờ
    SEATUNNEL_NO_PROGRESS_TIMEOUT_SEC: int = 1800  # 30 phút không tăng counter
    # Numeric profiling is a separate source query and must not inherit the
    # 96h transport deadline. It is fail-open and can self-heal next run.
    NUMERIC_GUARD_TIMEOUT_SEC: int = 1800
    # Above this estimated source size a whole-table guard scan cannot finish
    # within the timeout (217 GB took >30 min, 01/10): skip it up front and say
    # so, instead of making every run wait for the same timeout. 0 = no limit.
    NUMERIC_GUARD_MAX_SCAN_GB: float = 50
    # A numeric profile is a sink contract, so expiry must not silently change
    # DECIMAL(p,s).  Instead, expiry marks the profile for a risk-only guard in
    # the Dagster worker.  The API can still return the run id without scanning
    # source data.  Set 0 to disable periodic review (new/default profiles are
    # still reviewed once).
    BATCH_NUMERIC_PROFILE_TTL_DAYS: int = 90
    # [2026-06-25] Per-source JDBC timeouts. Trước đây template hardcode
    # socketTimeout=60s cho mọi nguồn (kể cả Oracle — sai tên property → bị
    # silent-ignore), bảng to + nguồn chậm là rớt với "Connection timed out"
    # không rõ ràng (sự cố TEST_BATCH_2/DWB_ACCT_ACTVTN_BH ngày 2026-06-25).
    # 10 phút đủ cho phần lớn full-load Oracle BI; bảng cực lớn cần thêm
    # partition_column để chia split chứ không nâng timeout vô tận.
    JDBC_SOURCE_READ_TIMEOUT_MS: int = 600000   # 10 phút
    JDBC_SOURCE_CONNECT_TIMEOUT_MS: int = 30000  # 30 giây
    # SingleStore sink: one transient JDBC batch must not be replayed inside
    # SeaTunnel because commit outcome may be unknown. Retry is performed at
    # table-run level (TRUNCATE + complete reload). Keep socket timeout long
    # enough for large distributed INSERT batches, but finite.
    JDBC_SINK_SOCKET_TIMEOUT_MS: int = 600000
    JDBC_SINK_CONNECT_TIMEOUT_MS: int = 30000
    # Keep Oracle reader concurrency independent from SingleStore writers.
    # Sources override env parallelism per connector from Pipeline.parallelism;
    # JDBC sinks inherit this job-level value.  Four writers removes the
    # observed full intermediate-queue bottleneck without adding Oracle
    # sessions. Cap/override operationally if the SingleStore target is small.
    BATCH_SINGLESTORE_SINK_PARALLELISM: int = 4
    # Batch source reader policy.  The default is the analyzer's ceiling for
    # one heavy table; the hard maximum also caps the aggregate live JDBC
    # readers admitted for one source connection/job.  Separate connections
    # receive independent budgets, so unrelated sources may run concurrently.
    BATCH_SOURCE_DEFAULT_READER_BUDGET: int = 8
    BATCH_SOURCE_MAX_READER_BUDGET: int = 10
    # One SeaTunnel job per table for these pipelines ("*" = every pipeline,
    # names comma-separated, empty = off), as on the SingleStore stack: the
    # tables load side by side within the source's reader budget, each is
    # published the moment its own job finishes, and a table that fails fails
    # alone — the run ends partial_success instead of taking every table of a
    # shared job down with it (BSS_MONTHLY_INCREMENTAL, 19/10/2026: one
    # value that did not fit DBTB failed all nine tables). A pipeline of one
    # table keeps its single job.
    BATCH_TABLE_JOBS_PIPELINES: str = ""
    # Table jobs in flight at once, whatever the source allows (AWS DMS loads
    # 8 tables per task by default, Qlik Replicate 5).
    BATCH_TABLE_JOBS_MAX_PARALLEL: int = 8
    # Reserved input for the weighted-wave coordinator.  It is published to
    # the UI/config contract now, but must not be treated as an execution
    # guarantee until the coordinator submits table subsets as separate waves.
    BATCH_SOURCE_SMALL_TABLE_CONCURRENCY: int = 4
    # Hard gate before a destructive full-load TRUNCATE.  The check uses each
    # online leaf's MV_NODES values and requires BOTH percentage and absolute
    # reserve (whichever is larger).  Keep this conservative for local storage:
    # old columnstore segments/snapshots may not be reclaimed immediately.
    BATCH_SINGLESTORE_MIN_FREE_DISK_PERCENT: float = 15.0
    BATCH_SINGLESTORE_MIN_FREE_DISK_GB: int = 100
    # Full-load JDBC tables are built into the existing ``<table>_vN``
    # candidate path and promoted only after schema + row-count validation.
    # Incremental and lazy/pattern tables retain their current behaviour.
    BATCH_SINGLESTORE_ATOMIC_FULL_LOAD_ENABLED: bool = True
    # [17/11/2026, port from the SingleStore stack] Oracle full loads read in
    # ROWID slices where that shortens the run: a physical segment that would
    # hold up the run (one partition taken whole by one reader), or a plain
    # table nobody split and the planner finds no key for. Only a table already
    # served on the lake is planned: it loads on a WAP branch, and the source's
    # topology is checked again before that branch is published. False keeps
    # every table on its existing read; a table can opt out with
    # pipeline_tables.read_split_mode = 'off'.
    BATCH_ORACLE_ROWID_AUTO_ENABLED: bool = True
    BATCH_SINGLESTORE_ATOMIC_SIZE_FACTOR: float = 1.25
    # A dedicated empty probe table verifies that distributed DDL can commit
    # on every SingleStore partition before any business table is touched.
    # Replica failures must fail fast instead of leaving startup spinning in
    # "Waiting for partitions to write PREPARE log message" for minutes.
    BATCH_SINGLESTORE_DDL_HEALTH_TIMEOUT_SEC: float = 15.0
    # A healthy TRUNCATE is metadata-only and should finish quickly regardless
    # of table size. Keep a larger per-target ceiling for transient contention,
    # but never allow pipeline initialization to wait indefinitely.
    BATCH_SINGLESTORE_TRUNCATE_TIMEOUT_SEC: float = 60.0
    # The lakehouse is a shared cluster, so an unrelated long-running query can
    # hold a read lock the distributed TRUNCATE must queue behind. A single
    # attempt turned that transient contention into a failed run for every
    # table in the pipeline. Retry a bounded number of times instead; total
    # worst-case wait is ATTEMPTS x TIMEOUT plus a short backoff.
    BATCH_SINGLESTORE_TRUNCATE_ATTEMPTS: int = 3
    # Oracle connection that receives the optional copy of the sync flags
    # (SYNC_FLAG_ORACLE_*). Blank = the single Oracle connection carrying the
    # `sink` role.
    BATCH_QUALITY_LOG_CONNECTION_ID: str = ""
    # Sync flags for downstream consumers (orchestration/assets/_sync_flag):
    # one row per target table and data date (SYNC_FLAG) and one per attempt
    # (SYNC_FLAG_HIST), in a native StarRocks database (empty = the database
    # named LAKE_INGEST_NAMESPACE). An optional copy goes to an Oracle account
    # (a data-governance database that downstream jobs poll) when
    # SYNC_FLAG_ORACLE_ENABLED=true.
    SYNC_FLAG_ENABLED: bool = True
    SYNC_FLAG_DATABASE: str = ""
    SYNC_FLAG_TABLE: str = "SYNC_FLAG"
    SYNC_FLAG_HIST_TABLE: str = "SYNC_FLAG_HIST"
    SYNC_FLAG_ORACLE_ENABLED: bool = False
    SYNC_FLAG_ORACLE_TABLE: str = "TBL_SYNC_FLAG_SR"
    SYNC_FLAG_HIST_ORACLE_TABLE: str = "TBL_SYNC_FLAG_SR_HIST"
    SYNC_FLAG_TIMEOUT_SEC: float = 30.0
    # Auto retry for runs that did not finish everything. The sensor picks the
    # failed/skipped/canceled ordinals of a terminal run and enqueues a
    # child retry via `PipelineRunService.enqueue(parent_run_id=...)`, so only
    # the tables still behind are reloaded.
    # Roll out recovery loops explicitly on Lake after the first canaries have
    # proved their idempotency against Iceberg.  The SingleStore fork enables
    # these by default, but carrying that default across would change runtime
    # behaviour as soon as the daemon restarts.
    BATCH_PARTIAL_SUCCESS_AUTO_RETRY_ENABLED: bool = False
    # How many auto retries one original run may chain before the sensor
    # gives up and leaves it to a human.
    #
    # This was a single attempt, bounded by requiring `parent_run_id IS NULL`.
    # That is too few for a nightly load whose failures are contention — a
    # source at its session ceiling, a view that occasionally runs past its
    # read timeout — where attempt two often succeeds and attempt three
    # almost always does. The data has to be complete by morning, and one
    # retry at +5 minutes leaves the rest of the night unused.
    #
    # It stays bounded because the alternative hides defects: only failures
    # that look transient get here at all (see the sensor's pattern list), and
    # a chain that burns through its attempts is a real problem that should
    # surface as a failure rather than retry until someone notices.
    #
    # Eight is sized to the window that matters: the nightly loads start at
    # 03:15 and the data is expected by 07:00. At a ten-minute gap plus the
    # measured run times that is the most attempts that fit, so a source which
    # is merely having a bad night gets every chance before anyone is woken.
    BATCH_PARTIAL_SUCCESS_AUTO_RETRY_MAX_ATTEMPTS: int = 8
    # Gap between one attempt finishing and the next starting. Long enough
    # that the hot path (finalize + notification + audit) has landed and that
    # a source which just refused work gets a moment to recover, short enough
    # that a night's worth of attempts still fits before the morning.
    BATCH_PARTIAL_SUCCESS_AUTO_RETRY_DELAY_MIN: int = 10
    BATCH_PARTIAL_SUCCESS_AUTO_RETRY_LOOKBACK_HOURS: int = 24
    # A source whose account quota is shared (Oracle SESSIONS_PER_USER): how
    # long a wave waits for enough free sessions before it is submitted anyway,
    # and how many times a wave the source refused (ORA-02391 at connect) is
    # re-sent inside the same run before the run fails. Waiting inside the run
    # replaces re-running the whole pipeline ten minutes later (25/09).
    BATCH_SOURCE_SESSION_WAIT_MAX_SEC: int = 2700
    BATCH_SOURCE_SESSION_REFUSAL_RETRIES: int = 3
    BATCH_PARTIAL_SUCCESS_AUTO_RETRY_BATCH_SIZE: int = 10
    # Freshness reconciler: reload any table whose data is older than its own
    # last scheduled run, whatever the reason. The auto-retry above only fires
    # on error signatures it recognises, so it misses a slot lost before a run
    # existed and any error nobody has listed yet; this one asks about the data
    # instead and needs no list.
    BATCH_FRESHNESS_RECONCILE_ENABLED: bool = False
    # How long after a scheduled time a pipeline is given before it counts as
    # behind. Must clear a normal run plus the auto-retry chain, or the two
    # would both be reloading the same tables.
    BATCH_FRESHNESS_GRACE_MIN: int = 120
    # Reloads per scheduled occurrence. A gap that survives this many is a real
    # problem and should stand as an alert rather than loop all day.
    BATCH_FRESHNESS_MAX_ATTEMPTS: int = 3
    # Minutes between reconcile attempts, multiplied by the attempts already
    # made (20 → the 2nd waits 20', the 3rd 40'), so one bad quarter-hour on a
    # source cannot spend the day's whole budget.
    BATCH_FRESHNESS_RETRY_BACKOFF_MIN: int = 20
    # Lake tables loaded day by day whose past months keep only their last
    # day, "SINK_TABLE:DAY_COLUMN,…" (YYYYMMDD column; the namespace is the
    # owning pipeline's). Trimmed on the 5th, once the T-2 month-end slice is
    # in (`orchestration/assets/_lake_month_end.py`). Empty: nothing trimmed.
    LAKE_MONTH_END_RETENTION: str = ""
    # Oracle batch trigger schema guard.  The hot path reads only the exact
    # selected objects from ALL_OBJECTS; it never scans ALL_TAB_COLUMNS unless
    # the object token changed or the local metadata baseline is incomplete.
    # python-oracledb call_timeout is per round-trip and cancels work server-side
    # when the source dictionary is overloaded instead of piling up sessions.
    # 5 s was too tight for a data warehouse: the first ALL_OBJECTS lookup on
    # BI hard-parses the dictionary view in ~11 s (then 0 s once cached), so a
    # pipeline that runs a few days a month failed its gate every time (25/09).
    BATCH_ORACLE_DDL_TOKEN_TIMEOUT_MS: int = 20000
    # Revalidating a stale view means hard-parsing its whole definition, which
    # takes far longer than the dictionary read that found the INVALID flag.
    BATCH_ORACLE_OBJECT_PROBE_TIMEOUT_MS: int = 30000
    # [2026-09-29] BI tables add a partition every day, so every nightly run
    # takes this cold refresh; 20 s timed out on BI at 05:00 (DPY-4024). The
    # trigger job may hold its transaction 300 s (orchestration pipeline_trigger).
    BATCH_ORACLE_SCHEMA_REFRESH_TIMEOUT_MS: int = 90000
    # A due cron pipeline whose readiness checks fail is held by the scheduler
    # (no run, no source claim) and looked at again every POLL minutes, for at
    # most WAIT minutes after its cron time; then it fires and the in-run check
    # fails it. BI T-1 flags came up to ~7.5 h after a 03:30 schedule (09/2026).
    # Every look opens a new source session; at 5 minutes the BI DBA counted
    # them as constant polling and killed GOVDB sessions (04/11/2026).
    BATCH_READINESS_SCHEDULE_WAIT_MINUTES: int = 540
    BATCH_READINESS_SCHEDULE_POLL_MINUTES: int = 15
    # Period audit (OpenSpec 012 of the SingleStore fork): every loaded period
    # is compared with its source (counts only on the Lake), and a source that
    # ran a loaded period again is noticed. off | report | repair (bounded).
    PERIOD_AUDIT_MODE: str = "off"
    # Comma-separated source system labels (connection name slugs) to audit.
    PERIOD_AUDIT_SOURCES: str = ""
    # Periods loaded in this many days are tracked; only periods this recent
    # by their own date are compared or repaired.
    PERIOD_AUDIT_LOOKBACK_DAYS: int = 35
    # Per 10-minute tick. Measured 25/10/2026 on one sub-partition: ACCS 9 s,
    # GEO 30 s, DNA_MTD 15 s of source time.
    PERIOD_AUDIT_MAX_CHECKS_PER_TICK: int = 6
    PERIOD_AUDIT_TICK_BUDGET_SEC: int = 120
    PERIOD_AUDIT_QUERY_TIMEOUT_SEC: int = 60
    PERIOD_AUDIT_MIN_FREE_READERS: int = 2
    # Above this many target rows, a period of a source table without
    # sub-partitions is not queried (the load's own row check stands).
    PERIOD_AUDIT_FULL_MAX_ROWS: int = 2_000_000
    # Ten reloads a day, one every ten minutes in the afternoon on each system,
    # was read by the BI DBA as us scanning the source nonstop (04/11/2026):
    # now two a day, queued only in the local hours of PERIOD_AUDIT_REPAIR_HOURS
    # ("22-6" = 22:00 to 06:00; empty = any hour).
    PERIOD_AUDIT_MAX_REPAIRS_PER_DAY: int = 2
    PERIOD_AUDIT_REPAIR_HOURS: str = "22-6"
    # The source's ETL log (when it finished each period again) is read in the
    # same hours, once per this many hours per source log: every 10 minutes
    # all day it was ~290 queries a day on BI from SS and SR (05/11/2026). A
    # period the source reloads is compared again up to this much later.
    PERIOD_AUDIT_SOURCE_LOG_EVERY_HOURS: int = 24
    PERIOD_AUDIT_MIN_FREE_GB: int = 9
    PERIOD_AUDIT_SCHEDULE_GUARD_MIN: int = 120
    # Defaults a reload campaign is created with (editable per campaign): no
    # part starts inside the quiet window (APP_TIMEZONE, "HH:MM-HH:MM", empty =
    # none), nor when a schedule on the same source connection is due within
    # YIELD minutes. The nightly loads own the sources 00:00-07:30 (09/2026).
    BATCH_BACKFILL_QUIET_WINDOW: str = "00:00-07:30"
    BATCH_BACKFILL_YIELD_MINUTES: int = 60
    DAGSTER_GRAPHQL_URL: str = "http://dagster-webserver:3000/graphql"
    DAGSTER_HOME: str = "/app/orchestration"

    # ─── Security: JWT RS256 ─────────────────────────────────────────────
    JWT_PRIVATE_KEY_PATH: str
    JWT_PUBLIC_KEY_PATH: str
    JWT_ALGORITHM: str = "RS256"
    # [P0-4 audit 2026-05-19 / D-Module10-A] NHNN TT09 guidance: access ≤30min,
    # refresh ≤24h. Was 1440min (24h) / 30d which is unsafe for banking. Banks
    # may override via env if their internal policy permits longer sessions.
    JWT_ACCESS_TOKEN_EXPIRE_MINUTES: int = 30
    JWT_REFRESH_TOKEN_EXPIRE_DAYS: int = 1
    SECRET_KEY: str
    AES_KEY: str
    BCRYPT_ROUNDS: int = 12

    # ─── Auth cookies (P0-1 audit 2026-05-19 — httpOnly migration) ───────
    # Browser session dùng httpOnly cookie thay vì localStorage để chặn XSS
    # đọc token. PAT (Bearer header) vẫn dùng được cho non-browser clients.
    # AUTH_COOKIE_SECURE=True bắt buộc khi deploy production (HTTPS); dev
    # localhost set False để cookie set được trên HTTP.
    # SameSite=Lax: chặn cross-site POST (CSRF) nhưng cho phép top-level GET
    # navigation. Đủ cho internal banking platform (không có OAuth redirect).
    AUTH_COOKIE_NAME_ACCESS: str = "dp_access"
    AUTH_COOKIE_NAME_REFRESH: str = "dp_refresh"
    AUTH_COOKIE_SECURE: bool = False
    AUTH_COOKIE_SAMESITE: str = "lax"  # lax | strict | none
    AUTH_COOKIE_DOMAIN: str = ""  # empty = host-only cookie

    # ─── CORS ────────────────────────────────────────────────────────────
    CORS_ORIGINS: str = "http://localhost,http://localhost:5173"

    # ─── Security: Proxy trust (BUG-FIX 2026-05-16 — IP spoofing) ────────
    # CSV của trusted proxy IP/CIDR. Empty (default) = KHÔNG bao giờ tin
    # `X-Forwarded-For` → audit log + login throttle dùng peer IP thật.
    # Khi deploy sau nginx/traefik, set TRUSTED_PROXIES="10.0.0.0/8,127.0.0.1"
    # (private network của reverse proxy). Chỉ khi peer.host nằm trong list
    # này thì XFF mới được sử dụng làm client IP — tránh client tự inject
    # `X-Forwarded-For: 8.8.8.8` để bypass IP-based filter / che dấu trong
    # audit log (vi phạm yêu cầu compliance bank/healthcare).
    TRUSTED_PROXIES: str = ""

    # ─── Rate limit ──────────────────────────────────────────────────────
    RATE_LIMIT_DEFAULT: str = "100/minute"
    # P0-2 audit 2026-05-19: brute-force protection trên /auth/login +
    # /auth/ldap/login. 5/minute = max 5 attempts per IP per minute, đủ chặt
    # cho banking. Bank có thể nới qua env nếu LDAP TLS handshake chậm gây
    # false-positive.
    RATE_LIMIT_LOGIN: str = "5/minute"
    # Module 3 P1-8 audit 2026-05-19: rate-limit connection test endpoints.
    # Test endpoints open a real TCP socket to a user-supplied host:port → vector
    # for internal-network port scan + DOS on target DB. 10/minute là đủ cho
    # workflow bình thường (admin test 1-2 lần/connection khi cấu hình).
    RATE_LIMIT_CONNECTION_TEST: str = "10/minute"

    # [M3-C2 pre-tag round 3] When True, skip SSRF host-blocklist validation
    # in /connections/test. Useful for dev (connecting to localhost PG/MySQL).
    # MUST be False in production — prevents admin/DE from port-scanning
    # internal network or hitting cloud metadata endpoints.
    # [pre-tag round 4] Default flipped to False — banks deploy safe-by-default.
    # Devs override via .env (ALLOW_INTERNAL_DB_TEST=True) when needed.
    ALLOW_INTERNAL_DB_TEST: bool = False
    # Comma-separated private CIDRs where source databases live (e.g.
    # "10.10.0.0/16,10.20.0.0/16"). With ALLOW_INTERNAL_DB_TEST=False a
    # connection test reaches a private address only inside these networks;
    # loopback, link-local (cloud metadata) and Docker bridges stay blocked.
    INTERNAL_DB_ALLOWED_CIDRS: str = ""

    # ─── Monitoring (Sprint E1 — 2026-05-15) ─────────────────────────────
    # Prometheus HTTP API (host metrics, PromQL alert rules). Empty = not
    # deployed: the nodes card and PromQL rules stay empty, nothing errors.
    PROMETHEUS_HOST: str = ""
    # JSON {"<node_exporter instance>": ["postgresql","redis","fastapi",
    # "worker","dagster","prometheus","seatunnel","node_exporter"]}: the
    # services shown under each host on System health. Empty = not shown.
    MONITORING_HOST_SERVICES: str = ""

    # ─── Elasticsearch (T1.2 + T2.8 — 2026-05-17) ────────────────────────
    # AsyncElasticsearch URL. Empty → ES disabled (admin History APIs fall
    # back to PG, worker indexing is a no-op so the queue still drains).
    ES_URL: str = ""
    ES_USERNAME: str = ""
    ES_PASSWORD: str = ""
    ES_REQUEST_TIMEOUT: float = 5.0  # seconds — keep low so app stays responsive

    # ─── Notifications (Sprint F1 — 2026-05-15) ──────────────────────────
    # SMTP — None/empty host → email dispatcher skips (graceful).
    SMTP_HOST: str = ""
    SMTP_PORT: int = 587
    SMTP_USER: str = ""
    SMTP_PASSWORD: str = ""
    SMTP_FROM: str = "dataplatform@localhost"
    SMTP_USE_TLS: bool = True
    # Telegram — None/empty token → telegram dispatcher skips (graceful).
    TELEGRAM_BOT_TOKEN: str = ""
    TELEGRAM_API_BASE: str = "https://api.telegram.org"
    # Infra health alert — group chat ID for ops team. Empty = skip Telegram.
    HEALTH_ALERT_CHAT_ID: str = ""
    # Frontend base URL for action links in emails/telegram.
    APP_BASE_URL: str = "http://localhost"
    # Name at the head of every team-chat alert, so a forwarded alert still
    # says which deployment sent it.
    TELEGRAM_SYSTEM_LABEL: str = "ETL"

    # ─── Privilege escalation gate (P0-3 audit 2026-05-19 / D-Module10-B) ─
    # Pre-tag v1.0 stopgap: only usernames in this list may assign the `admin`
    # role to themselves or others. v1.1 will introduce a proper super_admin
    # role + separation of duty UI; until then any admin could otherwise
    # promote arbitrary users to admin (privilege escalation). Default matches
    # the seeded admin user from `scripts/seed-admin-user.py`. Override via
    # env (CSV): `SUPER_ADMIN_USERNAMES=admin,ops_lead`.
    SUPER_ADMIN_USERNAMES: list[str] = Field(default_factory=lambda: ["admin"])

    @field_validator("SUPER_ADMIN_USERNAMES", mode="before")
    @classmethod
    def _split_super_admins(cls, v):
        if isinstance(v, str):
            return [s.strip() for s in v.split(",") if s.strip()]
        if isinstance(v, list):
            return [str(s).strip() for s in v if str(s).strip()]
        return v

    # When True, admin still goes through policy engine. Default OFF so admin
    # always bypasses (for debugging + escape hatch). Flip to True when audit
    # team requires every admin query to be policy-evaluated.
    STRICT_ADMIN_MODE: bool = False

    # ─── Sprint G3 — Settings & SSO ──────────────────────────────────────
    SETTINGS_CACHE_TTL_SECONDS: int = 300
    # LDAP (override qua env trong Phase đầu; sau này UI quản lý)
    LDAP_ENABLED: bool = False
    LDAP_URI: str = ""           # ldap://host:389 hoặc ldaps://host:636
    LDAP_BIND_DN: str = ""
    LDAP_BIND_PASSWORD: str = ""
    LDAP_USER_BASE_DN: str = ""
    LDAP_USER_FILTER: str = "(uid={username})"
    LDAP_USE_TLS: bool = True
    LDAP_DEFAULT_ROLES: list[str] = ["viewer"]

    # ─── PII response-mask fallback ──────────────────────────────────────
    # Primary enforcement uses tag-based policies. This list is an extra
    # response-level safety net for common names.
    # Override via env: PII_COLUMNS=email,phone,cccd,full_name
    PII_COLUMNS: list[str] = Field(
        default=["email", "phone", "cccd", "full_name", "address", "salary"],
        description="Fallback PII column names masked after query execution",
    )

    @field_validator("PII_COLUMNS", mode="before")
    @classmethod
    def _split_pii_columns(cls, v):
        # Pydantic Settings: cho phép truyền CSV qua env (PII_COLUMNS=a,b,c)
        if isinstance(v, str):
            return [s.strip().lower() for s in v.split(",") if s.strip()]
        if isinstance(v, list):
            return [str(s).strip().lower() for s in v if str(s).strip()]
        return v

    # ─── Query / SQL Workspace (M4) ──────────────────────────────────────
    QUERY_AUTO_LIMIT: int = 500           # auto LIMIT khi DA/Business SELECT không có LIMIT
    QUERY_DA_EXPORT_MAX_ROWS: int = 50_000  # DA export max 50k; Business không được export
    QUERY_TIMEOUT_SECONDS: int = 60       # max thời gian chạy 1 query (legacy default)
    # Module 11 P1-1 audit 2026-05-19: per-role timeout. DA/Business chỉ nên ≤60s
    # để tránh resource hog; admin/DE analytical query có thể cần 5min.
    QUERY_TIMEOUT_ADMIN_SECONDS: int = 300
    QUERY_TIMEOUT_DEFAULT_SECONDS: int = 60
    # Module 11 P0-3 audit 2026-05-19: global cap cho mọi role (admin/DE/DA/Business).
    # Trước đây admin/DE uncapped → SELECT * FROM huge_table 1M rows → browser OOM
    # + audit log bloat. Admin override qua `?unsafe_no_limit=true` (audit event
    # QUERY_EXECUTE_UNSAFE_NO_LIMIT severity=warning).
    QUERY_MAX_ROWS_RETURNED: int = 50_000
    # Module 11 P0-4 audit 2026-05-19 / D-Module11-A: NHNN TT09 §5 yêu cầu 5 năm
    # retention cho query history (audit trail). v1.0 stopgap = bump từ 100 →
    # 5000/user; v1.1 = partition by month + Dagster archive ra MinIO cold.
    QUERY_HISTORY_KEEP_PER_USER: int = 5000

    # ─── Pipeline codegen (M2-C) ─────────────────────────────────────────
    # Root dir của dbt project — generators ghi `models/staging/stg_*.sql` vào đây.
    # Override qua env trong test (tmp_path) để không đụng repo thật.
    DBT_PROJECT_DIR: str = "/app/dbt_project"

    # ─── Dagster trigger (M2-D) ──────────────────────────────────────────
    # Tên Dagster job được trigger cho mọi pipeline (1 job dùng chung,
    # discriminate qua run_config.pipeline_id). Sẽ định nghĩa ở orchestration/.
    DAGSTER_JOB_NAME: str = "dataplatform_pipeline_job"
    DAGSTER_PIPELINE_TRIGGER_JOB_NAME: str = "pipeline_trigger_job"
    DAGSTER_LOCATION_NAME: str = "dataplatform"
    DAGSTER_REPOSITORY_NAME: str = "__repository__"
    DAGSTER_HTTP_TIMEOUT: float = 10.0  # giây — timeout cho mọi GraphQL call

    # ─── Governance Metadata Propagation (Wave 1 — proposal 003) ─────────
    # 6 wire-up items để metadata đã có (column desc, PII tag, owner, DQ
    # score) chảy đến nơi ra quyết định (search/SQL editor/AI/mask/notify).
    # Mỗi flag độc lập, có thể bật từng cái sau smoke test riêng. Xem:
    #   openspec/changes/003-governance-metadata-propagation/proposal.md
    SEARCH_INDEX_COLUMN_DESC: bool = False         # W1 — needs OM ES _mapping verify

    # ─── Catalog auto-refresh (Layer 3 — 2026-05-28) ─────────────────────
    # Layer 1 (lazy on wizard open) + Layer 2 (auto on Test Connection) are
    # always-on (TTL-based). Layer 3 = scheduled background crawl, default
    # OFF for banks (avoid surprise load on source DBs). Ops turn ON in
    # Settings → Feature Flags after sizing review. Cron must use APP_TIMEZONE.
    CATALOG_SCHEDULE_ENABLED: bool = False
    # [2026-10-13] Which tables the Oracle crawl verifies index health for:
    # "pipelines" — only tables batch pipelines read (others are checked on
    # demand when a pipeline is saved/run); "all" — every table, with the
    # database-wide UNUSABLE scan (16–24 min cold on BSS). Rollback knob.
    CATALOG_INDEX_HEALTH_SCOPE: str = "pipelines"
    CATALOG_SCHEDULE_CRON: str = "0 */6 * * *"  # default every 6h

    # Push source-system metadata (Oracle/MySQL/PG/SS) into OpenMetadata as
    # DatabaseService + Database + Schema + Table entities after every
    # successful crawl. Global kill-switch — even ON, each connection must
    # opt-in via `crawl_filter.sync_to_om=true` (per-connection safety on
    # heavy source systems). Fail-soft: OM errors never block crawl.
    FEATURE_SOURCE_OM_SYNC: bool = False

    # ─── CDC multi-table (Phase 1.5 — 2026-05-27) ────────────────────────
    # [2026-06-19] Default soft cap 30 bảng/pipeline (sau khi triển khai cluster
    # Zeta 2-node + slot-based Job B 5 bảng/slot, đã verify Pattern A scale OK
    # tới ~50 bảng/pipeline). Vượt cap → reject 422. Pydantic hard ceiling 100
    # (xem schemas.CdcPipelineCreate.tables) chống DoS payload.
    # Lý do cap = 30: cân bằng giữa (a) blast Debezium connector khi 1 connector
    # vỡ, (b) bulk_then_cdc parallel load nguồn, (c) Kafka Connect REST PUT
    # config payload size. Vượt 30 → tách pipeline thay vì tăng cap.
    CDC_MAX_TABLES_PER_PIPELINE: int = 30

    # [2026-06-19] Slot-based Job B: số bảng/slot SeaTunnel job (cô lập refresh).
    # 1 pipeline N bảng → ceil(N/SLOT_SIZE) SeaTunnel job consumer. Refresh 1
    # bảng pause CHỈ slot chứa bảng đó (vài bảng khác trong slot pause cùng,
    # các slot khác không ảnh hưởng). Trade-off:
    #   slot=5: blast 4 bảng pause, ~1GB heap/slot. Sweet spot (cluster Zeta
    #     2 node ~220 bảng total).
    #   slot=10: blast 9 bảng pause, ~1.5GB heap/slot. RAM rẻ hơn 30%, blast 2x.
    # Set 0 → DISABLE slot-based, dùng pattern legacy 1 job/pipeline (BC).
    CDC_SLOT_SIZE: int = 5

    # [2026-06-16] Cadence sensor `cdc_reconciliation_schedule_sensor` (phút).
    # CDC live → 15 phút phản ánh thay đổi NHẸ trên UI Đối soát.
    # Set lớn hơn (vd 1440 = 24h) nếu muốn quay về pattern T+1 bank.
    CDC_RECON_CADENCE_MINUTES: int = 15

    # Daily logical backup of the metadata + Dagster databases, run by the
    # worker (app/queue/tasks/metadata_backup.py) into a mounted volume. If
    # nothing is mounted at this path the task refuses rather than filling the
    # container's own disk.
    METADATA_BACKUP_DIR: str = "/backups/postgres"
    METADATA_BACKUP_RETENTION: int = 14

    # ─── Logging ─────────────────────────────────────────────────────────
    LOG_LEVEL: str = "INFO"
    LOG_FORMAT: str = "json"  # json | console

    # ─── Environment ─────────────────────────────────────────────────────
    ENVIRONMENT: str = "development"
    DEBUG: bool = True

    # ─── App timezone (V3 v1.1 — 2026-05-18) ─────────────────────────────
    # Single source of truth for cron schedules + UI hints. All Dagster
    # @schedule decorators read this via `settings.APP_TIMEZONE` instead of
    # hardcoding "Asia/Ho_Chi_Minh"; the FE shows it as a footnote on the
    # Schedule dialog so operators know which TZ their cron expression is
    # evaluated in. Banks deploying outside VN (e.g. KH branch) can override
    # via env without touching code.
    APP_TIMEZONE: str = "Asia/Ho_Chi_Minh"

    @property
    def cors_origins_list(self) -> List[str]:
        return [o.strip() for o in self.CORS_ORIGINS.split(",") if o.strip()]

    @property
    def jwt_private_key(self) -> str:
        with open(self.JWT_PRIVATE_KEY_PATH) as f:
            return f.read()

    @property
    def jwt_public_key(self) -> str:
        with open(self.JWT_PUBLIC_KEY_PATH) as f:
            return f.read()

@lru_cache
def get_settings() -> Settings:
    return Settings()

settings = get_settings()
