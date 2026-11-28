import { useState } from 'react';
import GuidanceLightbulb from '@/guidance/GuidanceLightbulb';
import { useTranslation } from 'react-i18next';
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card';
import { Input } from '@/components/ui/input';
import { Tabs, TabsContent, TabsList, TabsTrigger } from '@/components/ui/tabs';
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@/components/ui/table';
import { Skeleton } from '@/components/ui/skeleton';
import { useComplianceReport } from '@/hooks/useAudit';
import { formatAppDateTime } from '@/lib/formatters';

type ReportKey = 'failed-logins' | 'data-exports' | 'permission-changes' | 'admin-activity';

const TAB_KEYS: ReportKey[] = ['failed-logins', 'data-exports', 'permission-changes', 'admin-activity'];

export default function ComplianceReportsPage() {
  const { t } = useTranslation();
  const today = new Date();
  const monthAgo = new Date(today.getTime() - 30 * 24 * 3600 * 1000);
  const [from, setFrom] = useState(monthAgo.toISOString().slice(0, 10));
  const [to, setTo] = useState(today.toISOString().slice(0, 10));

  const isoFrom = from ? `${from}T00:00:00Z` : undefined;
  const isoTo = to ? `${to}T23:59:59Z` : undefined;

  return (
    <div className="space-y-4">
      <h1 className="text-2xl font-semibold flex items-center gap-2">{t('admin.compliance.title')}<GuidanceLightbulb /></h1>

      <Card>
        <CardHeader>
          <CardTitle className="text-base">{t('admin.compliance.reportPeriod')}</CardTitle>
        </CardHeader>
        <CardContent>
          <div className="flex items-end gap-3">
            <div>
              <div className="text-xs text-muted-foreground mb-1">{t('admin.compliance.fromDate')}</div>
              <Input type="date" value={from} onChange={(e) => setFrom(e.target.value)} />
            </div>
            <div>
              <div className="text-xs text-muted-foreground mb-1">{t('admin.compliance.toDate')}</div>
              <Input type="date" value={to} onChange={(e) => setTo(e.target.value)} />
            </div>
          </div>
        </CardContent>
      </Card>

      <Tabs defaultValue="failed-logins">
        <TabsList>
          {TAB_KEYS.map((key) => (
            <TabsTrigger key={key} value={key}>{t(`admin.compliance.tabs.${key}`)}</TabsTrigger>
          ))}
        </TabsList>
        {TAB_KEYS.map((key) => (
          <TabsContent key={key} value={key}>
            <ReportSection reportKey={key} desc={t(`admin.compliance.descs.${key}`)} from={isoFrom} to={isoTo} />
          </TabsContent>
        ))}
      </Tabs>
    </div>
  );
}

function ReportSection({
  reportKey,
  desc,
  from,
  to,
}: {
  reportKey: ReportKey;
  desc: string;
  from?: string;
  to?: string;
}) {
  const { t } = useTranslation();
  const { data, isLoading } = useComplianceReport(reportKey, from, to);

  return (
    <Card>
      <CardHeader>
        <CardTitle className="text-base">{desc}</CardTitle>
      </CardHeader>
      <CardContent>
        {isLoading && (
          <div className="space-y-2">
            <Skeleton className="h-4 w-full" />
            <Skeleton className="h-4 w-3/4" />
            <Skeleton className="h-4 w-5/6" />
          </div>
        )}
        {!isLoading && data && data.rows.length === 0 && (
          <div className="text-sm text-muted-foreground">{t('admin.compliance.noData')}</div>
        )}
        {!isLoading && data && data.rows.length > 0 && (
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead>{t('admin.compliance.colSubject')}</TableHead>
                <TableHead>{t('admin.compliance.colValue')}</TableHead>
                <TableHead>{t('admin.compliance.colDetail')}</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {data.rows.map((r, i) => (
                <TableRow key={i}>
                  <TableCell className="font-mono text-xs">{r.label}</TableCell>
                  <TableCell className="text-xs">{String(r.value ?? '')}</TableCell>
                  <TableCell className="text-xs text-muted-foreground">
                    {r.detail ?? '—'}
                  </TableCell>
                </TableRow>
              ))}
            </TableBody>
          </Table>
        )}
        {data && (
          <div className="mt-3 text-xs text-muted-foreground">
            {t('admin.compliance.generatedAt')}: {formatAppDateTime(data.generated_at)}
          </div>
        )}
      </CardContent>
    </Card>
  );
}
