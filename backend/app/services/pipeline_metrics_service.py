"""Pipeline metrics aggregation — Phase 3.8 (D-053 Amended).

Tách ra service riêng (thay vì nhồi vào `pipeline_service.py` 586 LOC) để
tuân quy tắc 300 LOC/file. Chỉ aggregate read-only, không side-effect.
"""
from datetime import datetime, timedelta, timezone
from uuid import UUID
from zoneinfo import ZoneInfo

import structlog
from croniter import croniter

from app.core.config import settings
from app.core.exceptions import NotFoundException, ValidationException
from app.models.pipeline import Pipeline
from app.models.pipeline_run import PipelineRun
from app.repositories.pipeline_repository import PipelineRepository
from app.repositories.pipeline_run_repository import PipelineRunRepository
from app.schemas.pipeline import (
    MetricsLastSuccess,
    MetricsNextRun,
    MetricsSuccessRate,
    PipelineMetricsResponse,
)

logger = structlog.get_logger(__name__)

# Map window string → số ngày. Reject window không hỗ trợ để FE không
# gửi giá trị tuỳ tiện gây query phạm vi lớn.
_WINDOW_DAYS = {"1d": 1, "7d": 7, "30d": 30}

# Ngưỡng đánh giá trend: >1.2× → increasing; <0.8× → decreasing; còn lại
# stable. Chỉ tính trend khi có ≥4 run success để 2 nửa đều có dữ liệu.
_TREND_INCREASE = 1.2
_TREND_DECREASE = 0.8
_TREND_MIN_RUNS = 4


class PipelineMetricsService:
    """Aggregate metrics cho 4 cards trên Tab Overview Pipeline Detail.

    Không cache (volume nhỏ — 7d window ~ tối đa vài chục run/pipeline).
    Phase 3.9+ có thể wrap Redis nếu cardinality tăng."""

    def __init__(
        self,
        pipeline_repo: PipelineRepository,
        run_repo: PipelineRunRepository,
    ):
        self.pipeline_repo = pipeline_repo
        self.run_repo = run_repo

    @staticmethod
    def _parse_window(window: str) -> int:
        """Validate window param, raise ValidationException nếu không hợp lệ."""
        if window not in _WINDOW_DAYS:
            raise ValidationException(
                f"Invalid window '{window}'. Allowed: {sorted(_WINDOW_DAYS)}"
            )
        return _WINDOW_DAYS[window]

    @staticmethod
    def _compute_success_rate(runs: list[PipelineRun]) -> MetricsSuccessRate:
        # 'partial_success' (D-028) tính nửa-fail cho transparency, nhưng
        # MVP gộp vào failed bucket để operator biết có vấn đề. Có thể
        # tách bucket riêng ở Phase 3.9 nếu cần.
        # Chỉ terminal runs mới vào mẫu số reliability. Run đang pending/running
        # không phải bằng chứng pipeline không ổn định; nếu đưa vào mẫu số sẽ tạo
        # cảnh báo sai kiểu "0% · 0/1" cho pipeline chưa có kết quả thật.
        terminal_failed = {"failed", "canceled", "partial_success"}
        terminal_runs = [
            r for r in runs if r.status == "success" or r.status in terminal_failed
        ]
        total = len(terminal_runs)
        success = sum(1 for r in terminal_runs if r.status == "success")
        # Terminal status nào không phải success → tính failed cho reliability.
        failed = sum(1 for r in terminal_runs if r.status in terminal_failed)
        percent = round(success / total * 100) if total else 0
        return MetricsSuccessRate(
            total=total, success=success, failed=failed, percent=percent
        )

    @staticmethod
    def _last_success(runs: list[PipelineRun]) -> MetricsLastSuccess | None:
        # runs sort DESC theo started_at — successful run đầu tiên là gần nhất
        for r in runs:
            if r.status == "success":
                return MetricsLastSuccess(
                    run_id=r.id,
                    # Ưu tiên finished_at; fallback started_at để tránh None
                    # cho run cũ thiếu finished_at do migration data.
                    at=r.finished_at or r.started_at or r.created_at,
                    duration_seconds=r.duration_seconds,
                    rows=r.rows_written or 0,
                )
        return None

    @staticmethod
    def _avg_and_trend(runs: list[PipelineRun]) -> tuple[int, str]:
        """Tính avg duration + trend (stable/increasing/decreasing).

        Trend logic: chia successful runs (DESC) thành 2 nửa — nửa đầu
        (index 0..mid) = mới hơn, nửa sau (mid..) = cũ hơn. So sánh avg
        nửa mới với nửa cũ:
        - new > old × 1.2 → increasing (chạy chậm dần — cảnh báo)
        - new < old × 0.8 → decreasing (chạy nhanh dần)
        - else → stable
        """
        successes = [r for r in runs if r.status == "success" and r.duration_seconds]
        if not successes:
            return 0, "stable"

        durations = [r.duration_seconds for r in successes]
        avg = int(sum(durations) / len(durations))

        if len(successes) < _TREND_MIN_RUNS:
            return avg, "stable"

        mid = len(successes) // 2
        newer = successes[:mid]  # đầu list = DESC = mới hơn
        older = successes[mid:]
        avg_new = sum(r.duration_seconds for r in newer) / len(newer)
        avg_old = sum(r.duration_seconds for r in older) / len(older)
        if avg_old == 0:
            return avg, "stable"
        ratio = avg_new / avg_old
        if ratio > _TREND_INCREASE:
            trend = "increasing"
        elif ratio < _TREND_DECREASE:
            trend = "decreasing"
        else:
            trend = "stable"
        return avg, trend

    @staticmethod
    def _next_run(pipe: Pipeline) -> MetricsNextRun:
        """Build next_run từ pipeline schedule config.

        [2026-05-22] Cron family now compute exact `next_run_at` qua croniter
        trong APP_TIMEZONE — khớp với cron sensors interpret giờ VN. Trả về
        tz-aware datetime; FE convert sang local string. Cron parse fail
        (defensive) → next_run_at=None, FE fallback hiển thị cron text."""
        st = pipe.schedule_type or "manual"
        if st == "manual":
            return MetricsNextRun(type="manual", schedule_type="manual")
        if st == "event":
            return MetricsNextRun(type="event", schedule_type="event")
        # cron family — cron_expression có thể None (defensive)
        next_at: datetime | None = None
        if pipe.cron_expression:
            try:
                try:
                    base = datetime.now(ZoneInfo(settings.APP_TIMEZONE))
                except Exception:  # noqa: BLE001 — unknown TZ → fall back to UTC.
                    base = datetime.now(timezone.utc)
                next_at = croniter(pipe.cron_expression, base).get_next(datetime)
            except Exception as e:  # noqa: BLE001 — invalid cron → leave None.
                logger.warning(
                    "next_run_cron_parse_failed",
                    pipeline_id=str(pipe.id),
                    cron=pipe.cron_expression,
                    error=str(e),
                )
        return MetricsNextRun(
            type="scheduled",
            schedule_type=st,
            cron=pipe.cron_expression,
            next_run_at=next_at,
        )

    async def get_metrics(
        self, pipeline_id: UUID, window: str = "7d"
    ) -> PipelineMetricsResponse:
        """Compute 4-card metrics cho Tab Overview.

        Raises ValueError nếu window invalid (API layer convert → 400).
        Pipeline không tồn tại → PipelineRepository.get raise 404 custom
        exception (consistent với pattern hiện có).
        """
        days = self._parse_window(window)
        # Verify pipeline tồn tại — tận dụng custom exception nếu repo
        # raise; nếu không, dùng select trả None để raise rõ ràng.
        pipe = await self.pipeline_repo.get_by_id(pipeline_id)
        if pipe is None:
            raise NotFoundException(f"Pipeline {pipeline_id} không tồn tại")

        # Phase 3.8: compare timezone-aware (started_at là TIMESTAMPTZ)
        since = datetime.now(timezone.utc) - timedelta(days=days)
        runs = await self.run_repo.list_in_window(pipeline_id, since)

        success_rate = self._compute_success_rate(runs)
        last_success = self._last_success(runs)
        avg, trend = self._avg_and_trend(runs)
        next_run = self._next_run(pipe)

        logger.info(
            "pipeline_metrics_computed",
            pipeline_id=str(pipeline_id),
            window=window,
            total_runs=success_rate.total,
            success_pct=success_rate.percent,
            avg_duration=avg,
            trend=trend,
        )

        return PipelineMetricsResponse(
            window=window,
            success_rate=success_rate,
            last_success=last_success,
            avg_duration_seconds=avg,
            duration_trend=trend,
            next_run=next_run,
        )
