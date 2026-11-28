import { useMemo, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { Layers, Pencil, Plus, Search, Trash2 } from 'lucide-react';
import { toast } from 'sonner';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Input } from '@/components/ui/input';
import { ScrollArea } from '@/components/ui/scroll-area';
import {
  Tooltip,
  TooltipContent,
  TooltipProvider,
  TooltipTrigger,
} from '@/components/ui/tooltip';
import TablePicker, { type PickedTable } from '@/components/catalog/TablePicker';
import PatternModeEditor from '@/components/pipelines/wizard/PatternModeEditor';
import type { SourceSelector } from '@/types/pipeline';
import SourceSetDialog from './SourceSetDialog';

export type Step1Mode = 'explicit' | 'pattern';

interface Props {
  connectionId: string;
  mode: Step1Mode;
  selected: PickedTable[];
  setSelected: (next: PickedTable[]) => void;
  selector: SourceSelector;
  setSelector: React.Dispatch<React.SetStateAction<SourceSelector>>;
}

// [D-038] Step 1 — Tables. Default-NONE strict (no preselection). Explicit
// mode = TablePicker (server-paginated cache) + right "Selected" panel with
// Clear all. Validation lives in PipelineWizardV2 (Next disabled if 0 selected
// in explicit mode, or pattern fields incomplete).
// 15/10: the explicit/pattern toggle is gone — no pipeline on the lake or SS
// ever used pattern mode. A legacy pattern pipeline still opens in its
// PatternModeEditor so its selector stays editable.
// NOTE: Tree-view + react-window virtual scroll deferred to 3.7b — current
// server-side pagination + debounced search already meets <200ms at 10K rows
// (bench-catalog.py 2026-05-13). See D-038 § Migration path.
export default function Step1Tables({
  connectionId,
  mode,
  selected,
  setSelected,
  selector,
  setSelector,
}: Props) {
  const { t } = useTranslation();
  // [OpenSpec 011] A pipeline either copies tables one to one or merges
  // source sets; the backend refuses a mix, so the picker gives way to the
  // set list once the first set is added.
  const sets = selected.filter((r) => r.sourceSet);
  const plainCount = selected.length - sets.length;
  const [dialog, setDialog] = useState<{ open: boolean; editing: PickedTable | null }>({ open: false, editing: null });
  const saveSet = (row: PickedTable) => {
    const editing = dialog.editing;
    const others = selected.filter((r) => r !== editing);
    if (others.some((r) => r.sinkTable && r.sinkTable === row.sinkTable)) {
      toast.error(`Bảng đích ${row.sinkTable} đã có trong pipeline này`);
      return;
    }
    setSelected(editing ? selected.map((r) => (r === editing ? row : r)) : [...selected, row]);
  };

  return (
    <div className="space-y-4">
      <div className="flex flex-wrap items-start justify-between gap-2">
        <div>
          <h2 className="text-lg font-semibold">{t('pipelines.wizardV2.step1.title')}</h2>
          <p className="text-sm text-muted-foreground mt-0.5">
            {t('pipelines.wizardV2.step1.subtitle')}
          </p>
        </div>
        {mode === 'explicit' && (
          <TooltipProvider delayDuration={150}>
            <Tooltip>
              <TooltipTrigger asChild>
                <span>
                  <Button
                    type="button"
                    variant="outline"
                    size="sm"
                    disabled={!connectionId || plainCount > 0}
                    onClick={() => setDialog({ open: true, editing: null })}
                  >
                    <Layers className="mr-1.5 h-3.5 w-3.5" /> Gộp nhiều bảng vào 1 bảng đích
                  </Button>
                </span>
              </TooltipTrigger>
              <TooltipContent side="left" className="max-w-xs">
                {plainCount > 0
                  ? 'Pipeline gộp bảng không chứa bảng thường — bỏ chọn các bảng đang chọn trước.'
                  : 'Ví dụ 64 bảng tỉnh CCS_*.DANHBA_DDS_<tháng> nạp vào một bảng tổng hợp.'}
              </TooltipContent>
            </Tooltip>
          </TooltipProvider>
        )}
      </div>

      {mode === 'explicit' && sets.length > 0 ? (
        <SourceSetList
          sets={sets}
          onAdd={() => setDialog({ open: true, editing: null })}
          onEdit={(row) => setDialog({ open: true, editing: row })}
          onRemove={(row) => setSelected(selected.filter((r) => r !== row))}
        />
      ) : mode === 'explicit' ? (
        <div className="grid min-w-0 gap-4 md:grid-cols-[minmax(0,1fr)_280px]">
          <TablePicker
            connectionId={connectionId}
            selected={selected}
            onChange={setSelected}
          />
          <SelectedPanel
            selected={selected}
            onRemove={(row) =>
              setSelected(
                selected.filter(
                  (s) => !(s.schema === row.schema && s.table === row.table),
                ),
              )
            }
            onClear={() => setSelected([])}
          />
        </div>
      ) : (
        <div className="rounded-md border p-4">
          <PatternModeEditor
            connectionId={connectionId}
            selector={selector}
            setSelector={setSelector}
          />
        </div>
      )}
      {dialog.open && (
        <SourceSetDialog
          open={dialog.open}
          onOpenChange={(open) => setDialog((d) => ({ ...d, open }))}
          connectionId={connectionId}
          initial={dialog.editing}
          onAdd={saveSet}
        />
      )}
    </div>
  );
}

function SourceSetList({
  sets,
  onAdd,
  onEdit,
  onRemove,
}: {
  sets: PickedTable[];
  onAdd: () => void;
  onEdit: (row: PickedTable) => void;
  onRemove: (row: PickedTable) => void;
}) {
  return (
    <div className="space-y-2">
      {sets.map((row) => {
        const cfg = row.sourceSet!;
        return (
          <div key={row.sinkTable ?? row.table} className="flex min-w-0 items-center gap-3 rounded-md border px-3 py-2 text-xs">
            <Layers className="h-4 w-4 shrink-0 text-muted-foreground" />
            <div className="min-w-0 flex-1 space-y-0.5">
              <div className="flex min-w-0 flex-wrap items-center gap-1.5">
                <span className="truncate font-mono" title={row.table}>{row.table}</span>
                <span className="text-muted-foreground">→</span>
                <span className="truncate font-mono font-medium" title={row.sinkTable}>{row.sinkTable}</span>
              </div>
              <div className="flex flex-wrap gap-1.5 text-muted-foreground">
                <Badge variant="secondary" className="px-1.5 py-0 text-[10px]">
                  {cfg.kind === 'periodic' ? `Theo tháng · cột ${cfg.period_column ?? 'MO_KEY'}` : 'Hiện trạng · thay cả bảng'}
                </Badge>
                {row.memberCount != null && (
                  <Badge variant="outline" className="px-1.5 py-0 text-[10px]">{row.memberCount} bảng nguồn</Badge>
                )}
                {cfg.db_link && <Badge variant="outline" className="px-1.5 py-0 text-[10px]">qua @{cfg.db_link}</Badge>}
              </div>
            </div>
            <Button type="button" size="icon" variant="ghost" className="h-7 w-7" onClick={() => onEdit(row)} aria-label="Sửa">
              <Pencil className="h-3.5 w-3.5" />
            </Button>
            <Button
              type="button"
              size="icon"
              variant="ghost"
              className="h-7 w-7 text-muted-foreground hover:bg-destructive/10 hover:text-destructive"
              onClick={() => onRemove(row)}
              aria-label="Xóa"
            >
              <Trash2 className="h-3.5 w-3.5" />
            </Button>
          </div>
        );
      })}
      <Button type="button" variant="ghost" size="sm" className="text-xs" onClick={onAdd}>
        <Plus className="mr-1 h-3.5 w-3.5" /> Thêm bảng gộp khác
      </Button>
    </div>
  );
}

// [M4-M3 audit round 3] Cap visible list to 100 with search filter to prevent
// 1000+ table freeze. No react-window needed — search narrows the set first.
const SELECTED_VISIBLE_CAP = 100;

function SelectedPanel({
  selected,
  onRemove,
  onClear,
}: {
  selected: PickedTable[];
  onRemove: (row: PickedTable) => void;
  onClear: () => void;
}) {
  const { t } = useTranslation();
  const [filter, setFilter] = useState('');

  const filtered = useMemo(() => {
    if (!filter.trim()) return selected;
    const q = filter.toLowerCase();
    return selected.filter(
      (r) => r.table.toLowerCase().includes(q) || r.schema.toLowerCase().includes(q),
    );
  }, [selected, filter]);

  const visible = filtered.slice(0, SELECTED_VISIBLE_CAP);
  const hiddenCount = filtered.length - visible.length;

  return (
    <TooltipProvider delayDuration={150}>
      <div className="min-w-0 rounded-md border bg-muted/20 flex flex-col">
        <div className="flex items-center justify-between border-b px-3 py-2">
          <span className="text-xs font-semibold">
            {t('pipelines.wizardV2.step1.selectedCount', { count: selected.length })}
          </span>
          {selected.length > 0 && (
            <Button
              type="button"
              variant="ghost"
              size="sm"
              className="h-6 text-xs"
              onClick={onClear}
            >
              {t('pipelines.wizardV2.step1.clearAll')}
            </Button>
          )}
        </div>
        {selected.length > 20 && (
          <div className="px-2 pt-2">
            <div className="relative">
              <Search className="absolute left-2 top-1/2 -translate-y-1/2 h-3 w-3 text-muted-foreground" />
              <Input
                value={filter}
                onChange={(e) => setFilter(e.target.value)}
                placeholder={t('pipelines.wizardV2.step1.filterSelected', 'Lọc bảng đã chọn...')}
                className="h-7 text-xs pl-7"
              />
            </div>
          </div>
        )}
        {/* Radix's display: table wrapper otherwise grows to the full table name. */}
        <ScrollArea className="h-64 [&_[data-radix-scroll-area-viewport]>div]:!block">
          {selected.length === 0 ? (
            <div className="px-3 py-8 text-center text-xs text-muted-foreground">
              {t('pipelines.wizardV2.step1.selectedEmpty')}
            </div>
          ) : (
            <>
              <ul className="p-2 space-y-1">
                {visible.map((row) => (
                  <li
                    key={`${row.schema}.${row.table}`}
                    className="flex min-w-0 items-center gap-1.5 rounded px-2 py-1 text-xs hover:bg-accent/40"
                  >
                    <Badge variant="secondary" className="min-w-0 max-w-[40%] shrink-0 font-mono text-[10px] px-1.5 py-0" title={row.schema}>
                      <span className="truncate">{row.schema}</span>
                    </Badge>
                    <span className="min-w-0 flex-1 truncate font-mono" title={`${row.schema}.${row.table}`}>{row.table}</span>
                    <Tooltip>
                      <TooltipTrigger asChild>
                        <Button
                          type="button"
                          size="icon"
                          variant="ghost"
                          onClick={() => onRemove(row)}
                          className="h-6 w-6 shrink-0 text-muted-foreground hover:bg-destructive/10 hover:text-destructive"
                          aria-label={t(
                            'pipelines.wizardV2.step1.removeOne',
                            'Xóa bảng này',
                          )}
                        >
                          <Trash2 className="h-3.5 w-3.5" />
                        </Button>
                      </TooltipTrigger>
                      <TooltipContent side="left">
                        {t('pipelines.wizardV2.step1.removeOne', 'Xóa bảng này')}
                      </TooltipContent>
                    </Tooltip>
                  </li>
                ))}
              </ul>
              {hiddenCount > 0 && (
                <p className="px-3 pb-2 text-[10px] text-muted-foreground text-center">
                  {t('pipelines.wizardV2.step1.hiddenTables', {
                    count: hiddenCount,
                    defaultValue: `+${hiddenCount} bảng khác — dùng ô tìm kiếm`,
                  })}
                </p>
              )}
            </>
          )}
        </ScrollArea>
      </div>
    </TooltipProvider>
  );
}
