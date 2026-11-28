import { Fragment, useState } from 'react';
import { useQueryClient } from '@tanstack/react-query';
import { AlertTriangle, Loader2, RefreshCw } from 'lucide-react';
import { toast } from 'sonner';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Tooltip, TooltipContent, TooltipProvider, TooltipTrigger } from '@/components/ui/tooltip';
import api from '@/lib/api';
import { extractApiError } from '@/lib/apiError';
import { formatAppDateTime } from '@/lib/formatters';
import { useAuthStore } from '@/stores/authStore';
import type { Pipeline, PipelineTable, SourceSetPreview } from '@/types/pipeline';
import { ConfirmDialog } from '@/components/ui/confirm-dialog';

// [OpenSpec 011] What each source-set target holds: its months (or last
// snapshot), whether a process outside the platform still writes it, and the
// schemas the source added since it was saved ("Đưa vào" takes one in from the
// next run). One row per target so a pipeline of 13 sets stays readable.

const STATUS: Record<string, { label: string; variant: 'default' | 'secondary' | 'outline' }> = {
  provisional: { label: 'Tạm', variant: 'outline' },
  refreshed: { label: 'Đã cập nhật', variant: 'secondary' },
  final: { label: 'Đã chốt', variant: 'default' },
};

const fmt = (n: number | null | undefined) => (n ?? 0).toLocaleString('vi-VN');
const periodLabel = (p: string) => (p.length === 6 ? `${p.slice(4)}/${p.slice(0, 4)}` : p);
const keyLabel = (k: string) => (k === '*' ? 'cả bảng' : k.replace('|', ' · '));

function Row({ pipe, tb, canEdit, isAdmin, showWatch }: {
  pipe: Pipeline; tb: PipelineTable; canEdit: boolean; isAdmin: boolean; showWatch: boolean;
}) {
  const qc = useQueryClient();
  const cfg = tb.source_set!;
  const state = tb.source_set_state ?? {};
  const [check, setCheck] = useState<SourceSetPreview | null>(null);
  const [busy, setBusy] = useState<string | null>(null);
  const periods = Object.entries(state.periods ?? {}).sort(([a], [b]) => b.localeCompare(a)).slice(0, 3);
  const loaded = periods.length > 0 || !!state.snapshot;
  const watch = state.watch;
  const compare = loaded ? watch?.trial_compare : undefined;
  const refresh = () => qc.invalidateQueries({ queryKey: ['pipelines', pipe.id] });

  const run = async (key: string, fn: () => Promise<void>) => {
    setBusy(key);
    try {
      await fn();
    } catch (e) {
      toast.error(extractApiError(e));
    } finally {
      setBusy(null);
    }
  };
  const runCheck = () => run('check', async () => {
    const { data } = await api.post<SourceSetPreview>('/pipelines/source-set/preview', {
      connection_id: pipe.source_connection_id,
      source_set: cfg,
      sink_table: tb.sink_table,
    });
    setCheck(data);
    if (!data.new.length && !data.missing.length && !data.blocked) toast.success(`${tb.sink_table}: nguồn khớp danh sách đã chọn`);
  });
  const setMember = (code: string, action: 'add' | 'exclude') => run(`${action}:${code}`, async () => {
    const { data } = await api.post<{ source_set?: { include?: string[]; exclude?: string[] } }>(
      `/pipelines/${pipe.id}/tables/${tb.id}/source-set/members`, { [action]: [code] },
    );
    const applied = action === 'add' ? data.source_set?.include : data.source_set?.exclude;
    if (!applied?.includes(code)) {
      // An API process older than this page ignores the field it does not know.
      toast.error(`Máy chủ chưa nhận thao tác với ${code} — cần khởi động lại API rồi thử lại`);
      return;
    }
    toast.success(action === 'add'
      ? `Đã đưa ${code} vào — áp dụng từ lượt chạy kế tiếp`
      : `Đã bỏ qua ${code} — không nạp và không cảnh báo nữa`);
    setCheck((c) => (c ? { ...c, new: c.new.filter((x) => x !== code) } : c));
    refresh();
  });
  const unblock = () => run('unblock', async () => {
    await api.post(`/pipelines/${pipe.id}/tables/${tb.id}/source-set/unblock`);
    toast.success('Đã mở khóa — lượt kế tiếp sẽ nạp lại');
    refresh();
  });

  // Unblocking reloads the scope and "Bỏ qua" permanently drops a source
  // schema — both ask first now (they ran on one click).
  const [pendingAction, setPendingAction] = useState<null | { kind: 'unblock' } | { kind: 'exclude'; code: string }>(null);

  const notes: React.ReactNode[] = [];
  if (state.blocked) {
    notes.push(
      <div key="blocked" className="flex flex-wrap items-start gap-2 text-destructive">
        <AlertTriangle className="mt-0.5 h-3.5 w-3.5 shrink-0" />
        <span className="min-w-0 flex-1">
          Đang khóa từ {formatAppDateTime(state.blocked.at)}: {state.blocked.message}. Kiểm tra bảng đích rồi mở khóa để nạp lại.
        </span>
        {isAdmin && (
          <Button type="button" size="sm" variant="outline" className="h-6 px-2 text-xs" disabled={!!busy} onClick={() => setPendingAction({ kind: 'unblock' })}>
            Đã kiểm tra, mở khóa
          </Button>
        )}
      </div>,
    );
  }
  if (compare && compare.keys > 0) {
    const diff = Object.entries(compare.different);
    notes.push(
      <div key="compare" className="text-muted-foreground">
        So với {cfg.trial_of}: {compare.equal}/{compare.keys} nhóm trùng số dòng
        {diff.length > 0 && ` · lệch ${diff.slice(0, 4).map(([k, [a, b]]) => `${keyLabel(k)}: ${fmt(a)} → ${fmt(b)}`).join('; ')}`}
      </div>,
    );
  }
  if (check && (check.new.length || check.missing.length || check.blocked)) {
    notes.push(
      <div key="check" className="flex flex-wrap items-center gap-1.5">
        {check.blocked && <span className="text-destructive">{check.blocked}</span>}
        {check.missing.length > 0 && <span>Nguồn chưa có bảng của: {check.missing.join(', ')}.</span>}
        {check.new.length > 0 && <span>Schema mới chưa nạp:</span>}
        {check.new.map((code) => (
          <span key={code} className="inline-flex items-center gap-1">
            <Button type="button" size="sm" variant="outline" className="h-6 px-2 font-mono text-[11px]" disabled={!!busy} onClick={() => setMember(code, 'add')}>
              {busy === `add:${code}` && <Loader2 className="mr-1 h-3 w-3 animate-spin" />}Đưa {code} vào
            </Button>
            <Button type="button" size="sm" variant="ghost" className="h-6 px-2 text-[11px]" disabled={!!busy} onClick={() => setPendingAction({ kind: 'exclude', code })}>
              {busy === `exclude:${code}` && <Loader2 className="mr-1 h-3 w-3 animate-spin" />}Bỏ qua
            </Button>
          </span>
        ))}
      </div>,
    );
  }

  return (
    <Fragment>
      <ConfirmDialog
        open={pendingAction !== null}
        onOpenChange={(o) => !o && setPendingAction(null)}
        tone="warning"
        title={pendingAction?.kind === 'exclude'
          ? `Bỏ qua ${pendingAction.code} khỏi ${tb.sink_table}?`
          : `Mở khóa ${tb.sink_table}?`}
        description={pendingAction?.kind === 'exclude'
          ? 'Schema này sẽ không được nạp và không còn cảnh báo. Muốn nạp lại phải đưa nó vào danh sách bằng tay.'
          : 'Lượt chạy kế tiếp sẽ nạp lại phạm vi của bảng này. Chỉ mở khóa khi đã kiểm tra bảng đích.'}
        confirmLabel={pendingAction?.kind === 'exclude' ? 'Bỏ qua' : 'Mở khóa'}
        onConfirm={async () => {
          const action = pendingAction;
          setPendingAction(null);
          if (action?.kind === 'exclude') await setMember(action.code, 'exclude');
          else if (action?.kind === 'unblock') await unblock();
        }}
      />
      <tr className={`border-t align-top ${state.blocked ? 'bg-destructive/5' : ''}`}>
        <td className="max-w-[22rem] py-2 pr-3">
          <div className="truncate font-mono font-medium" title={tb.sink_table}>{tb.sink_table}</div>
          <div className="truncate font-mono text-[11px] text-muted-foreground" title={tb.source_table}>
            {tb.source_table}{cfg.include?.length ? ` · ${cfg.include.length} bảng` : ''}
          </div>
        </td>
        <td className="py-2 pr-3">
          <div className="flex flex-wrap gap-1">
            <Badge variant="secondary" className="px-1.5 py-0 text-[10px]">{cfg.kind === 'periodic' ? 'Theo tháng' : 'Hiện trạng'}</Badge>
            {cfg.trial_of && <Badge variant="outline" className="px-1.5 py-0 text-[10px]">chạy thử</Badge>}
          </div>
        </td>
        <td className="py-2 pr-3">
          {cfg.kind === 'periodic' ? (
            periods.length ? (
              <div className="flex flex-wrap gap-1">
                {periods.map(([p, e]) => {
                  const s = STATUS[e.status] ?? STATUS.provisional;
                  return (
                    <span key={p} className="inline-flex items-center gap-1" title={`Nạp ${e.loads} lần · ${fmt(e.rows)} dòng · lần cuối ${formatAppDateTime(e.last_loaded_at)}`}>
                      <span className="font-mono">{periodLabel(p)}</span>
                      <Badge variant={s.variant} className="px-1 py-0 text-[10px]">{s.label}</Badge>
                    </span>
                  );
                })}
              </div>
            ) : (
              <span className="text-muted-foreground">Chưa nạp kỳ nào</span>
            )
          ) : state.snapshot ? (
            <span>{formatAppDateTime(state.snapshot.last_loaded_at)} · {fmt(state.snapshot.rows)} dòng</span>
          ) : (
            <span className="text-muted-foreground">Chưa chụp lần nào</span>
          )}
        </td>
        {showWatch && <td className="py-2 pr-3">
          {watch?.at ? (
            watch.external_write ? (
              <span className="inline-flex items-center gap-1 text-amber-700 dark:text-amber-400" title={`Kiểm lúc ${formatAppDateTime(watch.at)}`}>
                <AlertTriangle className="h-3.5 w-3.5" /> Còn ghi ({formatAppDateTime(watch.at)})
              </span>
            ) : (
              <span className="text-muted-foreground" title={`Kiểm lúc ${formatAppDateTime(watch.at)}`}>
                Không{watch.last_external_write_at ? ` · lần cuối ${formatAppDateTime(watch.last_external_write_at)}` : ''}
              </span>
            )
          ) : (
            <span className="text-muted-foreground">—</span>
          )}
        </td>}
        <td className="py-2 text-right">
          {canEdit && (
            <Tooltip>
              <TooltipTrigger asChild>
                <Button type="button" size="icon" variant="ghost" className="h-7 w-7" disabled={!!busy} onClick={runCheck} aria-label="Kiểm tra nguồn">
                  {busy === 'check' ? <Loader2 className="h-3.5 w-3.5 animate-spin" /> : <RefreshCw className="h-3.5 w-3.5" />}
                </Button>
              </TooltipTrigger>
              <TooltipContent side="left">Kiểm tra nguồn: schema mới / bảng còn thiếu</TooltipContent>
            </Tooltip>
          )}
        </td>
      </tr>
      {notes.length > 0 && (
        <tr>
          <td colSpan={showWatch ? 5 : 4} className="space-y-1 pb-2 pl-2">{notes}</td>
        </tr>
      )}
    </Fragment>
  );
}

export default function SourceSetStatus({ pipe }: { pipe: Pipeline }) {
  const user = useAuthStore((s) => s.user);
  const roles = user?.effective_roles ?? user?.roles ?? [];
  const isAdmin = roles.includes('admin');
  const canEdit = isAdmin || roles.includes('de');
  const sets = (pipe.tables ?? []).filter((tb) => tb.source_set);
  // Only where a process outside the platform is watched (the SingleStore
  // targets the old ETL wrote); the lake's tables have no such writer.
  const showWatch = sets.some((tb) => tb.source_set_state?.watch);
  if (sets.length === 0) return null;
  return (
    <section className="space-y-2">
      <h3 className="text-sm font-semibold">Bảng gộp nhiều nguồn ({sets.length})</h3>
      <TooltipProvider delayDuration={150}>
        <div className="overflow-x-auto rounded-md border px-3">
          <table className="w-full text-xs">
            <thead>
              <tr className="text-left text-[11px] text-muted-foreground">
                <th className="py-2 pr-3 font-medium">Bảng đích · nguồn</th>
                <th className="py-2 pr-3 font-medium">Cách nạp</th>
                <th className="py-2 pr-3 font-medium">Đã nạp</th>
                {showWatch && <th className="py-2 pr-3 font-medium">Ghi ngoài nền tảng</th>}
                <th className="py-2" />
              </tr>
            </thead>
            <tbody>
              {sets.map((tb) => (
                <Row key={tb.id} pipe={pipe} tb={tb} canEdit={canEdit} isAdmin={isAdmin} showWatch={showWatch} />
              ))}
            </tbody>
          </table>
        </div>
      </TooltipProvider>
    </section>
  );
}
