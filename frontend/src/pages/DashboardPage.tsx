import { useEffect, useState, type ReactNode } from 'react';
import { Link } from 'react-router-dom';
import { useTranslation } from 'react-i18next';
import {
  AlertOctagon,
  ArrowRight,
  CheckCircle2,
  ChevronRight,
  Loader2,
  Plus,
  RefreshCw,
  TriangleAlert,
  Workflow,
} from 'lucide-react';
import GuidanceLightbulb from '@/guidance/GuidanceLightbulb';
import { Button } from '@/components/ui/button';
import { Card } from '@/components/ui/card';
import { Skeleton } from '@/components/ui/skeleton';
import { buildServices } from '@/components/dashboard/ServiceHealthStrip';
import { useAuthStore } from '@/stores/authStore';
import { useSystemHealth } from '@/hooks/useMonitoring';
import {
  issueRunUrl,
  observationStale,
  useDashboardActivity,
  useDashboardIssues,
  type DashboardIssue,
} from '@/hooks/useDashboard';
import { usePipelinePortfolio, type PortfolioItem, type PortfolioState } from '@/hooks/usePipelinePortfolio';
import { formatAppTime, formatNumber, formatRelative } from '@/lib/formatters';
import { hasRole } from '@/lib/roles';
import { cn } from '@/lib/utils';
import { sourceLabel } from '@/pages/connections/sourceTypes';
import type { DbType } from '@/types/connection';

/** Tổng quan — một trang, đọc từ trên xuống trong vài giây:
 *  1. Một câu kết luận (ổn / đang chạy / có lỗi) kèm hành động tiếp theo.
 *  2. Bốn con số chính.
 *  3. Trạng thái từng pipeline và danh sách việc cần xử lý.
 * Phân tích sâu (theo hệ thống, theo bảng, lịch sử) nằm ở trang Giám sát. */

type Tone = 'success' | 'danger' | 'warning' | 'info' | 'neutral';

const TONE: Record<Tone, { box: string; icon: string; dot: string; text: string }> = {
  success: { box: 'border-success-border bg-success-bg', icon: 'bg-success text-white', dot: 'bg-success', text: 'text-success-fg' },
  danger: { box: 'border-danger-border bg-danger-bg', icon: 'bg-destructive text-white', dot: 'bg-destructive', text: 'text-danger-fg' },
  warning: { box: 'border-warning-border bg-warning-bg', icon: 'bg-warning text-white', dot: 'bg-warning', text: 'text-warning-fg' },
  info: { box: 'border-info-border bg-info-bg', icon: 'bg-info text-white', dot: 'bg-info', text: 'text-info-fg' },
  neutral: { box: 'border-border bg-muted/40', icon: 'bg-muted-foreground/70 text-white', dot: 'bg-gray-400', text: 'text-muted-foreground' },
};

const STATE: Record<PortfolioState, { label: string; tone: Tone }> = {
  success: { label: 'Thành công', tone: 'success' },
  failed: { label: 'Lỗi', tone: 'danger' },
  partial_success: { label: 'Một phần', tone: 'warning' },
  running: { label: 'Đang chạy', tone: 'info' },
  waiting: { label: 'Đang chờ', tone: 'info' },
  finalizing: { label: 'Đang hoàn tất', tone: 'info' },
  canceled: { label: 'Đã hủy', tone: 'neutral' },
  not_run: { label: 'Chưa chạy', tone: 'neutral' },
  no_activity: { label: 'Không hoạt động', tone: 'neutral' },
  unknown: { label: 'Chưa rõ', tone: 'neutral' },
  cdc_configured: { label: 'CDC', tone: 'neutral' },
};

const MODE: Record<string, string> = { full_load: 'Nạp toàn bộ', incremental: 'Nạp tăng dần' };

const scrollToIssues = () => {
  const el = document.getElementById('overview-issues');
  el?.scrollIntoView({ behavior: 'smooth', block: 'start' });
  el?.focus({ preventScroll: true });
};

export default function DashboardPage() {
  const { t } = useTranslation();
  const user = useAuthStore((s) => s.user);
  const canSeeRuns = hasRole(user, 'admin', 'de', 'da');
  const canSeeInfra = hasRole(user, 'admin', 'de');
  const canCreate = hasRole(user, 'admin', 'de');
  const canOpenPipelines = hasRole(user, 'admin', 'de');

  const [now, setNow] = useState(Date.now);
  useEffect(() => {
    const id = window.setInterval(() => setNow(Date.now()), 15_000);
    return () => window.clearInterval(id);
  }, []);

  const activity = useDashboardActivity(24, true);
  const issues = useDashboardIssues({ page: 1, search: '', kind: 'all' }, canSeeRuns, true);
  const portfolio = usePipelinePortfolio(
    { dimension: 'system', entity: 'pipeline', state: '', page: 1, hours: 0, system: '', db_type: '', pipeline_type: '', group: '' },
    true,
    canSeeRuns,
  );
  const health = useSystemHealth(30_000, canSeeInfra, true);

  const a = activity.data;
  const pipeTotals = portfolio.data?.totals.find((r) => r.entity_kind === 'pipeline');
  const openIssues = issues.data?.unfiltered_total ?? 0;
  const failedPipes = (pipeTotals?.failed ?? 0) + (pipeTotals?.partial_success ?? 0);
  const running = a?.batch_running ?? 0;
  const pipelineCount = canSeeRuns ? (pipeTotals?.total ?? a?.batch_enabled ?? 0) : (a?.batch_enabled ?? 0);
  const stale =
    observationStale(a?.observed_at, now, activity.isError) ||
    (canSeeRuns && observationStale(issues.data?.observed_at, now, issues.isError));
  const loading = activity.isLoading || (canSeeRuns && (issues.isLoading || portfolio.isLoading));
  const busy = activity.isFetching || issues.isFetching || portfolio.isFetching || health.isFetching;

  const refresh = () => {
    setNow(Date.now());
    void activity.refetch();
    if (canSeeRuns) { void issues.refetch(); void portfolio.refetch(); }
    if (canSeeInfra) void health.refetch();
  };

  const successRate = a?.completed ? (100 * a.outcomes.success) / a.completed : null;
  const runFailures = (a?.outcomes.failed ?? 0) + (a?.outcomes.partial_success ?? 0);

  // ── Câu kết luận ────────────────────────────────────────────────────────
  const firstIssue = issues.data?.items?.[0];
  let verdict: { tone: Tone; title: string; detail?: string; action?: ReactNode };
  if (loading) {
    verdict = { tone: 'neutral', title: 'Đang tải số liệu…' };
  } else if (openIssues > 0 || failedPipes > 0) {
    const n = openIssues || failedPipes;
    verdict = {
      tone: 'danger',
      title: `${formatNumber(n)} ${openIssues ? 'bảng' : 'pipeline'} đang lỗi, cần xử lý`,
      detail: firstIssue
        ? `Gần nhất: ${firstIssue.source_table ?? firstIssue.pipeline_name} — ${firstIssue.error_message ?? 'xem chi tiết'}`
        : undefined,
      action: canSeeRuns ? <Button variant="destructive" size="sm" onClick={scrollToIssues}>Xem lỗi<ArrowRight className="h-4 w-4" /></Button> : undefined,
    };
  } else if (activity.isError || stale) {
    verdict = {
      tone: 'warning',
      title: 'Chưa lấy được số liệu mới nhất',
      detail: 'Các con số bên dưới có thể đã cũ.',
      action: <Button variant="outline" size="sm" onClick={refresh}>Thử lại</Button>,
    };
  } else if (pipelineCount === 0) {
    verdict = {
      tone: 'neutral',
      title: 'Chưa có pipeline nào',
      detail: 'Tạo kết nối tới nguồn, rồi tạo pipeline để bắt đầu nạp dữ liệu.',
      action: canCreate ? <Button asChild size="sm"><Link to="/pipelines?new=1"><Plus className="h-4 w-4" />Tạo pipeline</Link></Button> : undefined,
    };
  } else if (running > 0) {
    verdict = {
      tone: 'info',
      title: `Đang nạp dữ liệu — ${formatNumber(running)} pipeline đang chạy`,
      detail: 'Chưa ghi nhận lỗi nào.',
    };
  } else {
    verdict = {
      tone: 'success',
      title: 'Mọi thứ đang ổn',
      // "No errors" must not contradict the run tile below: failures earlier
      // in the window that a later run fixed are still counted there.
      detail: !a?.completed
        ? 'Lần chạy gần nhất của mọi pipeline đều thành công.'
        : runFailures
          ? `Lần chạy gần nhất của mọi pipeline đều thành công. 24 giờ qua có ${formatNumber(a.completed)} lượt chạy, ${formatNumber(runFailures)} lượt lỗi trước đó đã được chạy lại.`
          : `${formatNumber(a.completed)} lượt chạy trong 24 giờ qua, không có lỗi.`,
    };
  }

  const VerdictIcon = verdict.tone === 'success' ? CheckCircle2 : verdict.tone === 'danger' ? AlertOctagon : verdict.tone === 'warning' ? TriangleAlert : verdict.tone === 'info' ? Loader2 : Workflow;

  return (
    <div className="mx-auto max-w-[1400px] space-y-5 pb-4" data-testid="overview-page">
      <header className="flex flex-wrap items-end justify-between gap-3">
        <div className="min-w-0">
          <div className="flex items-center gap-2">
            <h1 className="text-2xl font-semibold tracking-tight">{t('dashboardSections.title')}</h1>
            <GuidanceLightbulb />
          </div>
          <p className="mt-1 text-sm text-muted-foreground">Tình hình nạp dữ liệu</p>
        </div>
        <div className="flex items-center gap-2">
          {/* The page refreshes itself every 30 s; the status says so and a
              click still forces it — same control as the pipeline page. */}
          <button
            type="button"
            onClick={refresh}
            disabled={busy}
            title="Tự cập nhật mỗi 30 giây. Bấm để cập nhật ngay."
            className="inline-flex min-h-9 items-center gap-1.5 rounded-md px-2 text-xs text-muted-foreground hover:bg-muted hover:text-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring disabled:opacity-60"
          >
            <RefreshCw className={cn('h-3.5 w-3.5', busy && 'animate-spin')} aria-hidden />
            <span>Tự cập nhật{a?.observed_at ? <> · <span className="tabular-nums">{formatAppTime(a.observed_at)}</span></> : null}</span>
          </button>
          {canCreate && (
            <Button size="sm" asChild>
              <Link to="/pipelines?new=1"><Plus className="h-4 w-4" />Tạo pipeline</Link>
            </Button>
          )}
        </div>
      </header>

      {/* 1. Câu kết luận */}
      <section role="status" aria-live="polite" className={cn('flex flex-wrap items-center gap-4 rounded-xl border p-4 sm:p-5', TONE[verdict.tone].box)}>
        <span className={cn('flex h-11 w-11 shrink-0 items-center justify-center rounded-full', TONE[verdict.tone].icon)}>
          <VerdictIcon className={cn('h-6 w-6', verdict.tone === 'info' && 'animate-spin [animation-duration:2.5s]')} aria-hidden />
        </span>
        <div className="min-w-0 flex-1 basis-64">
          <p className="text-lg font-semibold leading-snug text-foreground">{verdict.title}</p>
          {verdict.detail && <p className="mt-0.5 line-clamp-2 break-words text-sm text-muted-foreground [overflow-wrap:anywhere]">{verdict.detail}</p>}
        </div>
        {verdict.action}
      </section>

      {/* 2. Bốn con số chính */}
      <section aria-label="Chỉ số chính" data-tour="dashboard-kpis" className={cn('grid grid-cols-2 gap-3 sm:gap-4', canSeeRuns ? 'lg:grid-cols-4' : 'lg:grid-cols-3')}>
        <Kpi
          label="Pipeline"
          value={formatNumber(pipelineCount)}
          sub={running > 0 ? `${formatNumber(running)} đang chạy` : 'Không có pipeline đang chạy'}
          loading={loading}
          to={canOpenPipelines ? '/pipelines' : undefined}
        />
        <Kpi
          label="Lượt chạy 24 giờ"
          value={formatNumber(a?.completed ?? 0)}
          sub={a?.completed ? `${formatNumber(a.outcomes.success)} thành công · ${formatNumber(runFailures)} lỗi` : 'Chưa có lượt chạy nào'}
          loading={activity.isLoading}
          bar={a?.completed ? [
            { tone: 'success', n: a.outcomes.success },
            { tone: 'warning', n: a.outcomes.partial_success },
            { tone: 'danger', n: a.outcomes.failed },
            { tone: 'neutral', n: a.outcomes.canceled },
          ] : undefined}
        />
        <Kpi
          label="Tỷ lệ thành công"
          value={successRate == null ? '—' : `${formatNumber(successRate, { maximumFractionDigits: 1 })}%`}
          sub="Trong 24 giờ qua"
          tone={successRate == null ? undefined : successRate >= 95 ? 'success' : successRate >= 80 ? 'warning' : 'danger'}
          loading={activity.isLoading}
        />
        {canSeeRuns && (
          <Kpi
            label="Bảng đang lỗi"
            value={formatNumber(openIssues)}
            sub={openIssues ? 'Bấm để xem danh sách' : 'Không có lỗi'}
            tone={openIssues ? 'danger' : 'success'}
            loading={issues.isLoading}
            onClick={openIssues ? scrollToIssues : undefined}
          />
        )}
      </section>

      {/* 3. Pipeline + việc cần xử lý */}
      {canSeeRuns && (
        <div className="grid items-start gap-4 lg:grid-cols-3">
          <Card className="overflow-hidden rounded-xl lg:col-span-2">
            <CardHead title="Pipeline" hint="Kết quả lần chạy gần nhất" link={canOpenPipelines ? { to: '/pipelines', label: 'Tất cả pipeline' } : undefined} />
            {portfolio.isLoading ? (
              <div className="space-y-2 p-4">{[0, 1, 2].map((i) => <Skeleton key={i} className="h-12" />)}</div>
            ) : (portfolio.data?.items.length ?? 0) === 0 ? (
              <Empty icon={<Workflow className="h-5 w-5" />} text="Chưa có pipeline nào." />
            ) : (
              <ul className="divide-y">
                {portfolio.data!.items.map((item) => <PipelineRow key={item.entity_id} item={item} linkable={canOpenPipelines} />)}
              </ul>
            )}
            {(portfolio.data?.detail_total ?? 0) > (portfolio.data?.items.length ?? 0) && canOpenPipelines && (
              <Link to="/pipelines" className="flex items-center justify-center gap-1 border-t px-4 py-2.5 text-sm font-medium text-primary hover:bg-muted/40">
                Xem thêm {formatNumber((portfolio.data?.detail_total ?? 0) - (portfolio.data?.items.length ?? 0))} pipeline<ChevronRight className="h-4 w-4" />
              </Link>
            )}
          </Card>

          <div className="space-y-4">
            <Card id="overview-issues" tabIndex={-1} className="overflow-hidden rounded-xl focus:outline-none">
              <CardHead title="Cần xử lý" count={openIssues} link={{ to: '/monitoring?tab=runs', label: 'Lịch sử chạy' }} />
              {issues.isLoading ? (
                <div className="space-y-2 p-4">{[0, 1].map((i) => <Skeleton key={i} className="h-14" />)}</div>
              ) : (issues.data?.items.length ?? 0) === 0 ? (
                <Empty icon={<CheckCircle2 className="h-5 w-5 text-success" />} text="Không có lỗi nào cần xử lý." />
              ) : (
                <ul className="divide-y">
                  {issues.data!.items.map((issue) => <IssueRow key={issue.id} issue={issue} linkable={canOpenPipelines} />)}
                </ul>
              )}
            </Card>
            {canSeeInfra && <ServicesCard metrics={health.data?.metrics} loading={health.isLoading} stale={!!health.data?.is_stale || observationStale(health.data?.collected_at ?? undefined, now, health.isError)} />}
          </div>
        </div>
      )}
    </div>
  );
}

function Kpi({
  label, value, sub, tone, loading, to, onClick, bar,
}: {
  label: string;
  value: string;
  sub: string;
  tone?: Tone;
  loading?: boolean;
  to?: string;
  onClick?: () => void;
  bar?: { tone: Tone; n: number }[];
}) {
  const body = (
    <>
      <p className="text-sm text-muted-foreground">{label}</p>
      {loading ? <Skeleton className="mt-2 h-9 w-20" /> : (
        <p className={cn('mt-1 text-3xl font-semibold tracking-tight tabular-nums', tone && tone !== 'neutral' ? TONE[tone].text : 'text-foreground')}>{value}</p>
      )}
      {bar && !loading && (
        <div className="mt-2 flex h-1.5 overflow-hidden rounded-full bg-muted" aria-hidden>
          {bar.filter((b) => b.n > 0).map((b) => <span key={b.tone} className={TONE[b.tone].dot} style={{ flexGrow: b.n }} />)}
        </div>
      )}
      <p className="mt-1.5 text-xs text-muted-foreground">{sub}</p>
    </>
  );
  const cls = 'flex h-full flex-col items-stretch justify-start rounded-xl border bg-card p-4 text-left transition-colors sm:p-5';
  if (to) return <Link to={to} className={cn(cls, 'hover:border-primary/50 hover:bg-muted/30')}>{body}</Link>;
  if (onClick) return <button type="button" onClick={onClick} className={cn(cls, 'hover:border-primary/50 hover:bg-muted/30 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring')}>{body}</button>;
  return <div className={cls}>{body}</div>;
}

function CardHead({ title, hint, count, link }: { title: string; hint?: string; count?: number; link?: { to: string; label: string } }) {
  return (
    <div className="flex items-center justify-between gap-3 border-b px-4 py-3">
      <div className="flex min-w-0 items-baseline gap-2">
        <h2 className="text-base font-semibold">{title}</h2>
        {count != null && count > 0 && <span className="rounded-full bg-destructive px-2 py-0.5 text-xs font-semibold text-white tabular-nums">{formatNumber(count)}</span>}
        {hint && <span className="hidden truncate text-xs text-muted-foreground sm:inline">{hint}</span>}
      </div>
      {link && (
        <Link to={link.to} className="inline-flex shrink-0 items-center gap-0.5 text-sm font-medium text-primary hover:underline">
          {link.label}<ChevronRight className="h-4 w-4" />
        </Link>
      )}
    </div>
  );
}

function Empty({ icon, text }: { icon: ReactNode; text: string }) {
  return <div className="flex items-center justify-center gap-2 px-4 py-8 text-sm text-muted-foreground">{icon}{text}</div>;
}

function StatePill({ state }: { state: PortfolioState }) {
  const s = STATE[state] ?? STATE.unknown;
  return (
    <span className={cn('inline-flex shrink-0 items-center gap-1.5 rounded-full border px-2 py-0.5 text-xs font-medium', TONE[s.tone].box, TONE[s.tone].text)}>
      <span className={cn('h-1.5 w-1.5 rounded-full', TONE[s.tone].dot, state === 'running' && 'animate-pulse')} aria-hidden />
      {s.label}
    </span>
  );
}

function PipelineRow({ item, linkable }: { item: PortfolioItem; linkable: boolean }) {
  const href = item.run_id && (item.state === 'failed' || item.state === 'partial_success')
    ? issueRunUrl({ pipeline_id: item.pipeline_id, pipeline_type: item.pipeline_type, run_id: item.run_id })
    : `/pipelines/${item.pipeline_id}`;
  const inner = (
    <>
      <div className="min-w-0 flex-1">
        <p className="truncate text-sm font-medium" title={item.pipeline_name}>{item.pipeline_name}</p>
        <p className="mt-0.5 truncate text-xs text-muted-foreground">
          {[
            item.connection,
            // "GOVDB Oracle · Oracle" says the type twice.
            item.connection?.toLowerCase().includes(sourceLabel(item.db_type as DbType).toLowerCase()) ? null : sourceLabel(item.db_type as DbType),
            MODE[item.sync_mode],
          ].filter(Boolean).join(' · ')}
        </p>
        {item.error_message && (item.state === 'failed' || item.state === 'partial_success') && (
          <p className="mt-1 line-clamp-1 break-all text-xs text-danger-fg" title={item.error_message}>{item.error_message}</p>
        )}
      </div>
      <div className="flex shrink-0 flex-col items-end gap-1">
        <StatePill state={item.state} />
        <span className="text-xs tabular-nums text-muted-foreground">{item.observed_at ? formatRelative(item.observed_at) : 'Chưa chạy'}</span>
      </div>
      {linkable && <ChevronRight className="h-4 w-4 shrink-0 text-muted-foreground" aria-hidden />}
    </>
  );
  return (
    <li>
      {linkable ? (
        <Link to={href} className="flex items-center gap-3 px-4 py-3 hover:bg-muted/40 focus-visible:bg-muted/40 focus-visible:outline-none">{inner}</Link>
      ) : (
        <div className="flex items-center gap-3 px-4 py-3">{inner}</div>
      )}
    </li>
  );
}

function IssueRow({ issue, linkable }: { issue: DashboardIssue; linkable: boolean }) {
  const name = issue.source_table ? [issue.source_schema, issue.source_table].filter(Boolean).join('.') : issue.pipeline_name;
  const inner = (
    <div className="min-w-0 flex-1">
      <p className="truncate text-sm font-medium" title={name}>{name}</p>
      {issue.error_message && <p className="mt-0.5 line-clamp-2 break-words text-xs text-danger-fg [overflow-wrap:anywhere]">{issue.error_message}</p>}
      <p className="mt-1 truncate text-xs text-muted-foreground">{issue.pipeline_name} · {formatRelative(issue.observed_at)}</p>
    </div>
  );
  return (
    <li>
      {linkable ? (
        <Link to={issueRunUrl(issue)} className="flex items-start gap-2 px-4 py-3 hover:bg-muted/40 focus-visible:bg-muted/40 focus-visible:outline-none">
          {inner}<ChevronRight className="mt-0.5 h-4 w-4 shrink-0 text-muted-foreground" aria-hidden />
        </Link>
      ) : <div className="px-4 py-3">{inner}</div>}
    </li>
  );
}

function ServicesCard({ metrics, loading, stale }: { metrics: Parameters<typeof buildServices>[0]; loading: boolean; stale: boolean }) {
  const { t } = useTranslation();
  const labels: Record<string, string> = {
    postgresql: t('dashboard.services.postgresql'),
    redis: t('dashboard.services.redis'),
    api: t('dashboard.services.api'),
    worker: t('dashboard.services.worker'),
    dagster_daemon: t('dashboard.services.dagsterDaemon'),
    dagster: t('dashboard.services.dagster'),
    seatunnel: t('dashboard.services.seatunnel'),
    starrocks: 'StarRocks',
    minio: 'MinIO',
  };
  const services = buildServices(metrics, labels);
  const bad = services.filter((s) => s.tone === 'down' || s.tone === 'degraded');
  const unknown = stale ? services : services.filter((s) => s.tone === 'unknown');
  const tone: Tone = bad.length ? 'danger' : unknown.length ? 'warning' : 'success';
  const summary = bad.length
    ? `${bad.length} dịch vụ có vấn đề`
    : unknown.length
      ? 'Chưa xác nhận được trạng thái dịch vụ'
      : `Cả ${services.length} dịch vụ hoạt động bình thường`;
  return (
    <Card className="overflow-hidden rounded-xl">
      <CardHead title="Nền tảng" link={{ to: '/monitoring?tab=system', label: 'Chi tiết' }} />
      <div className="px-4 py-3">
        {loading ? <Skeleton className="h-10" /> : (
          <>
            <p className={cn('flex items-center gap-2 text-sm font-medium', TONE[tone].text)}>
              <span className={cn('h-2 w-2 rounded-full', TONE[tone].dot)} aria-hidden />{summary}
            </p>
            <ul className="mt-2 flex flex-wrap gap-1.5">
              {services.map((s) => {
                const sTone: Tone = stale || s.tone === 'unknown' ? 'neutral' : s.tone === 'up' ? 'success' : s.tone === 'degraded' ? 'warning' : 'danger';
                return (
                  <li key={s.key} className="inline-flex items-center gap-1.5 rounded-md border px-2 py-0.5 text-xs" title={s.detail}>
                    <span className={cn('h-1.5 w-1.5 rounded-full', TONE[sTone].dot)} aria-hidden />{s.label}
                  </li>
                );
              })}
            </ul>
          </>
        )}
      </div>
    </Card>
  );
}
