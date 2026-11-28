import { CheckCircle2, XCircle, Server, Terminal } from 'lucide-react';
import { useTranslation } from 'react-i18next';
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card';
import { Skeleton } from '@/components/ui/skeleton';
import { cn } from '@/lib/utils';
import HelpHint from './HelpHint';
import type {
  StarRocksHealth,
  StarRocksNode,
  OpenMetadataHealth,
  DagsterHealth,
} from '@/types/monitoring';

interface Props {
  starrocks: StarRocksHealth | null | undefined;
  openmetadata: OpenMetadataHealth | null | undefined;
  dagster: DagsterHealth | null | undefined;
  loading: boolean;
}

function StatusIcon({ ok }: { ok: boolean }) {
  return ok ? (
    <CheckCircle2 className="h-4 w-4 shrink-0 text-green-600" />
  ) : (
    <XCircle className="h-4 w-4 shrink-0 text-red-600" />
  );
}

function fmtTB(b: number): string {
  const tb = b / 1024 ** 4;
  if (tb >= 1) return `${tb.toFixed(1)}TB`;
  return `${(b / 1024 ** 3).toFixed(0)}GB`;
}

/** Resource per BE/CN node: disk/mem/cpu % + queries + tablets + DataCache lake. */
function NodeResource({ node, kind }: { node: StarRocksNode; kind: 'BE' | 'CN' }) {
  const parts: string[] = [];
  if (node.disk_used_pct != null) parts.push(`disk ${node.disk_used_pct.toFixed(0)}%`);
  if (node.mem_used_pct != null) parts.push(`mem ${node.mem_used_pct.toFixed(0)}%`);
  if (node.cpu_used_pct != null) parts.push(`cpu ${node.cpu_used_pct.toFixed(0)}%`);
  if (node.running_queries != null) parts.push(`q ${node.running_queries}`);
  if (node.tablet_num != null) parts.push(`${node.tablet_num.toLocaleString()} tab`);

  const dc = node.datacache;
  // DataCache = cache đĩa lakehouse local. Đầy ~100% là BÌNH THƯỜNG (LRU cache);
  // chỉ tô vàng để admin thấy cache đã bão hòa (cân nhắc tăng nếu hit-rate thấp).
  const cacheText =
    dc && dc.disk_used_pct != null
      ? `cache ${dc.disk_used_pct.toFixed(0)}%${dc.disk_total_bytes ? ` (${fmtTB(dc.disk_total_bytes)})` : ''}`
      : null;

  const diskHot = node.disk_used_pct != null && node.disk_used_pct >= 85;
  const cacheFull = dc?.disk_used_pct != null && dc.disk_used_pct >= 98;

  return (
    <div>
      <div className="flex items-center gap-2 border rounded p-2 text-sm">
        <StatusIcon ok={node.alive} />
        <span className="font-mono text-xs">{kind}</span>
        <span className="text-xs text-muted-foreground ml-auto truncate">{node.host}</span>
      </div>
      {node.alive && (parts.length > 0 || cacheText) && (
        <div
          className={cn(
            'text-[10px] font-mono px-2 pt-1 flex flex-wrap gap-x-2',
            diskHot ? 'text-amber-600 dark:text-amber-400' : 'text-muted-foreground',
          )}
        >
          {parts.map((p) => (
            <span key={p}>{p}</span>
          ))}
          {cacheText && (
            <span className={cn(cacheFull && 'text-amber-600 dark:text-amber-400')}>
              {cacheText}
            </span>
          )}
        </div>
      )}
    </div>
  );
}

function Hint({ lines }: { lines: string[] }) {
  const { t } = useTranslation();
  return (
    // Semantic danger tokens: the old red-950/red-300 pair was only legible
    // on a dark background (text vanished in light mode).
    <div className="mt-1.5 rounded border border-danger-border bg-danger-bg px-2.5 py-2 space-y-1">
      <div className="flex items-center gap-1.5 text-[11px] font-semibold text-danger-fg">
        <Terminal className="h-3 w-3" />
        {t('monitoring.serviceStatus.remediation')}
      </div>
      {lines.map((l, i) => (
        <code key={i} className="block text-[11px] text-danger-fg/90 font-mono leading-relaxed">
          {l}
        </code>
      ))}
    </div>
  );
}

// Compose service names as defined in docker-compose.company*.yml (the OM
// service is `openmetadata-server`, not `openmetadata`). Run from the deploy
// directory with `-f` pointing at this stack's compose file.
const HINTS: Record<string, string[]> = {
  'starrocks-fe': [
    'docker compose logs starrocks-fe --tail 50',
    'docker compose restart starrocks-fe',
    'Check port 9030 (MySQL) and 8030 (HTTP)',
  ],
  'starrocks-be': [
    'docker compose logs starrocks-be --tail 50',
    'docker compose restart starrocks-be',
    'Check port 8040 (heartbeat) — FE must see BE',
  ],
  openmetadata: [
    'docker compose -f <compose-file> logs openmetadata-server --tail 50',
    'docker compose -f <compose-file> restart openmetadata-server',
    'Check port 8585 — needs openmetadata_db ready',
  ],
  'dagster-webserver': [
    'docker compose -f <compose-file> logs dagster-webserver --tail 50',
    'docker compose -f <compose-file> restart dagster-webserver',
    'Check port 3000 — needs PG (DAGSTER_PG_*)',
  ],
  'dagster-daemon': [
    'docker compose -f <compose-file> logs dagster-daemon --tail 50',
    'docker compose -f <compose-file> restart dagster-daemon',
    'Daemon needs same PG + code location healthy',
  ],
};

export default function ServiceStatusCard({ starrocks, openmetadata, dagster, loading }: Props) {
  const { t } = useTranslation();
  return (
    <Card>
      <CardHeader className="pb-3">
        <CardTitle className="text-base flex items-center gap-2">
          <Server className="h-4 w-4" />
          {t('monitoring.serviceStatus.title')}
          <HelpHint section="serviceStatus" />
        </CardTitle>
      </CardHeader>
      <CardContent>
        {loading ? (
          <Skeleton className="h-40 w-full" />
        ) : (
          <div className="grid grid-cols-1 md:grid-cols-3 gap-4">
            {/* StarRocks */}
            <div className="space-y-1.5">
              <div className="text-xs font-semibold uppercase text-muted-foreground">
                StarRocks
              </div>
              {starrocks ? (
                <>
                  {starrocks.frontends.map((fe, i) => (
                    <div key={fe.name || i}>
                      <div className="flex items-center gap-2 border rounded p-2 text-sm">
                        <StatusIcon ok={fe.alive} />
                        <span className="font-mono text-xs">FE</span>
                        <span className="text-xs text-muted-foreground ml-auto">{fe.host}</span>
                      </div>
                      {!fe.alive && <Hint lines={HINTS['starrocks-fe']} />}
                    </div>
                  ))}
                  {starrocks.backends.map((be, i) => (
                    <div key={be.name || `be-${i}`}>
                      <NodeResource node={be} kind="BE" />
                      {!be.alive && <Hint lines={HINTS['starrocks-be']} />}
                    </div>
                  ))}
                  {/* [2026-06-09] StarRocks 4.0 shared-data: render CN nodes (resource). */}
                  {(starrocks.compute_nodes ?? []).map((cn, i) => (
                    <div key={cn.name || `cn-${i}`}>
                      <NodeResource node={cn} kind="CN" />
                      {!cn.alive && <Hint lines={HINTS['starrocks-be']} />}
                    </div>
                  ))}
                </>
              ) : (
                <div className="text-xs text-muted-foreground py-2">{t('monitoring.serviceStatus.notConnected')}</div>
              )}
            </div>

            {/* Catalog service */}
            <div className="space-y-1.5">
              <div className="text-xs font-semibold uppercase text-muted-foreground">
                Catalog Service
              </div>
              {openmetadata ? (
                <div>
                  <div className="flex items-center gap-2 border rounded p-2 text-sm">
                    <StatusIcon ok={openmetadata.status === 'up'} />
                    <span className="font-mono text-xs">Catalog Server</span>
                    {openmetadata.version && (
                      <span className="text-xs text-muted-foreground ml-auto">
                        v{openmetadata.version}
                      </span>
                    )}
                  </div>
                  {openmetadata.status !== 'up' && <Hint lines={HINTS.openmetadata} />}
                </div>
              ) : (
                <div className="text-xs text-muted-foreground py-2">{t('monitoring.serviceStatus.notConnected')}</div>
              )}
            </div>

            {/* Dagster */}
            <div className="space-y-1.5">
              <div className="text-xs font-semibold uppercase text-muted-foreground">
                Dagster
              </div>
              {dagster ? (
                <>
                  <div>
                    <div className="flex items-center gap-2 border rounded p-2 text-sm">
                      <StatusIcon ok={dagster.status === 'up'} />
                      <span className="font-mono text-xs">Dagster Webserver</span>
                    </div>
                    {dagster.status !== 'up' && <Hint lines={HINTS['dagster-webserver']} />}
                  </div>
                  {dagster.daemons.map((daemon) => (
                    <div key={daemon.type}>
                      <div className="flex items-center gap-2 border rounded p-2 text-sm">
                        <StatusIcon ok={daemon.healthy} />
                        <span className="font-mono text-xs">{daemon.type}</span>
                      </div>
                      {!daemon.healthy && <Hint lines={HINTS['dagster-daemon']} />}
                    </div>
                  ))}
                </>
              ) : (
                <div className="text-xs text-muted-foreground py-2">{t('monitoring.serviceStatus.notConnected')}</div>
              )}
            </div>
          </div>
        )}
      </CardContent>
    </Card>
  );
}
