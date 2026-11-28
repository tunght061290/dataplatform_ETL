// W6 — Result chart tab for SQL Workspace.
// Auto-pick: first non-numeric column → X axis, first numeric → Y. User can
// override via dropdowns. Bar/Line toggle. Recharts (already a dep).
import { useEffect, useMemo, useState } from 'react';
import { useTranslation } from 'react-i18next';
import {
  Bar,
  BarChart,
  CartesianGrid,
  Legend,
  Line,
  LineChart,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from 'recharts';
import { BarChart3, LineChart as LineChartIcon } from 'lucide-react';
import { Button } from '@/components/ui/button';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import type { QueryColumn, QueryExecuteResponse } from '@/types/query';

interface Props {
  result: QueryExecuteResponse;
  rows: unknown[][];
}

type ChartKind = 'bar' | 'line';

function isNumericCol(c: QueryColumn): boolean {
  const ty = c.type.toLowerCase();
  return (
    ty.includes('int') ||
    ty.includes('decimal') ||
    ty.includes('float') ||
    ty.includes('double') ||
    ty.includes('numeric') ||
    ty.includes('real') ||
    ty.includes('bigint') ||
    ty.includes('smallint')
  );
}

export default function ResultChart({ result, rows }: Props) {
  const { t } = useTranslation();
  const numericCols = useMemo(
    () => result.columns.filter(isNumericCol),
    [result.columns],
  );
  const defaultX = useMemo(
    () =>
      result.columns.find((c) => !isNumericCol(c))?.name ??
      result.columns[0]?.name ??
      '',
    [result.columns],
  );
  const defaultY = numericCols[0]?.name ?? result.columns[1]?.name ?? '';

  const [xCol, setXCol] = useState(defaultX);
  const [yCol, setYCol] = useState(defaultY);
  const [kind, setKind] = useState<ChartKind>('bar');
  // A new result set brings new columns: keep the picks only if they still
  // exist (the old ones stayed selected and the chart went empty).
  const columnKey = result.columns.map((c) => c.name).join('\u0000');
  useEffect(() => {
    const names = new Set(result.columns.map((c) => c.name));
    if (!names.has(xCol)) setXCol(defaultX);
    if (!names.has(yCol)) setYCol(defaultY);
    // eslint-disable-next-line react-hooks/exhaustive-deps -- only on a new column set
  }, [columnKey]);

  const xIdx = result.columns.findIndex((c) => c.name === xCol);
  const yIdx = result.columns.findIndex((c) => c.name === yCol);

  const data = useMemo(() => {
    if (xIdx < 0 || yIdx < 0) return [];
    return rows.slice(0, 200).map((r, i) => {
      const xVal = r[xIdx];
      const yRaw = r[yIdx];
      const yNum = typeof yRaw === 'number' ? yRaw : Number(yRaw);
      return {
        x: xVal == null ? `(null #${i})` : String(xVal),
        // NULL / non-numeric is a gap, not a zero (0 drew a fake value).
        y: yRaw != null && Number.isFinite(yNum) ? yNum : null,
      };
    });
  }, [rows, xIdx, yIdx]);

  if (result.columns.length < 2) {
    return (
      <div className="flex h-full items-center justify-center text-sm text-muted-foreground p-4 text-center">
        {t('workspace.chart.needTwoColumns')}
      </div>
    );
  }

  return (
    <div className="flex h-full flex-col">
      <div className="flex items-center gap-2 border-b bg-muted/30 px-3 py-1.5 text-xs flex-wrap">
        <span className="text-muted-foreground">{t('workspace.chart.xAxis')}</span>
        <Select value={xCol} onValueChange={setXCol}>
          <SelectTrigger className="h-7 w-36 text-xs">
            <SelectValue />
          </SelectTrigger>
          <SelectContent>
            {result.columns.map((c) => (
              <SelectItem key={c.name} value={c.name} className="text-xs">
                {c.name}
              </SelectItem>
            ))}
          </SelectContent>
        </Select>

        <span className="text-muted-foreground">{t('workspace.chart.yAxis')}</span>
        <Select value={yCol} onValueChange={setYCol}>
          <SelectTrigger className="h-7 w-36 text-xs">
            <SelectValue />
          </SelectTrigger>
          <SelectContent>
            {result.columns.map((c) => (
              <SelectItem key={c.name} value={c.name} className="text-xs">
                {c.name} {isNumericCol(c) ? '' : t('workspace.chart.nonNumeric')}
              </SelectItem>
            ))}
          </SelectContent>
        </Select>

        <div className="ml-auto flex items-center gap-1">
          <Button
            size="sm"
            variant={kind === 'bar' ? 'default' : 'outline'}
            className="h-7"
            onClick={() => setKind('bar')}
          >
            <BarChart3 className="h-3.5 w-3.5" />
          </Button>
          <Button
            size="sm"
            variant={kind === 'line' ? 'default' : 'outline'}
            className="h-7"
            onClick={() => setKind('line')}
          >
            <LineChartIcon className="h-3.5 w-3.5" />
          </Button>
        </div>
      </div>

      <div className="flex-1 min-h-0 p-2">
        {data.length === 0 ? (
          <div className="flex h-full items-center justify-center text-sm text-muted-foreground">
            {t('workspace.chart.noData')}
          </div>
        ) : (
          <ResponsiveContainer width="100%" height="100%">
            {kind === 'bar' ? (
              <BarChart data={data}>
                <CartesianGrid strokeDasharray="3 3" />
                <XAxis dataKey="x" tick={{ fontSize: 10 }} />
                <YAxis tick={{ fontSize: 10 }} />
                <Tooltip />
                <Legend />
                <Bar dataKey="y" name={yCol} fill="hsl(var(--primary))" />
              </BarChart>
            ) : (
              <LineChart data={data}>
                <CartesianGrid strokeDasharray="3 3" />
                <XAxis dataKey="x" tick={{ fontSize: 10 }} />
                <YAxis tick={{ fontSize: 10 }} />
                <Tooltip />
                <Legend />
                <Line
                  type="monotone"
                  dataKey="y"
                  name={yCol}
                  stroke="hsl(var(--primary))"
                  dot={false}
                />
              </LineChart>
            )}
          </ResponsiveContainer>
        )}
      </div>

      {rows.length > 200 && (
        <div className="border-t px-3 py-1 text-[11px] text-muted-foreground">
          {t('workspace.chart.rowCap', { total: rows.length })}
        </div>
      )}
    </div>
  );
}
