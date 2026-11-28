import { useSearchParams } from 'react-router-dom';
import { useTranslation } from 'react-i18next';
import { useAlertIncidents } from '@/hooks/useMonitoring';
import { Tabs, TabsContent, TabsList, TabsTrigger } from '@/components/ui/tabs';
import GuidanceLightbulb from '@/guidance/GuidanceLightbulb';
import MonitoringOverviewPage from './MonitoringOverviewPage';
import PipelineMonitoringPage from './PipelineMonitoringPage';
import RecentRunsPage from './RecentRunsPage';
import AlertsListPage from './AlertsListPage';
import AlertRulesPage from './AlertRulesPage';
import SystemHealthPage from './SystemHealthPage';

// UX_EVALUATION fix #9 — consolidate Alerts + Alert rules into one tab with
// nested sub-tabs. Operator triage stays linear: Overview → Pipelines →
// Runs → Alerts(list+rules) → System → Storage.
const VALID_TABS = ['overview', 'pipelines', 'runs', 'alerts', 'system'] as const;
const VALID_ALERTS_SUB = ['list', 'rules'] as const;
type Tab = (typeof VALID_TABS)[number];
type AlertsSub = (typeof VALID_ALERTS_SUB)[number];

export default function MonitoringPage() {
  const { t } = useTranslation();
  const [searchParams, setSearchParams] = useSearchParams();
  const firingQ = useAlertIncidents({ unresolved_only: true, limit: 100 }, 30_000);
  const firingCount = firingQ.data?.length ?? 0;
  const raw = searchParams.get('tab');
  // Legacy URLs (?tab=rules) redirect into the merged Alerts tab.
  const legacyRules = raw === 'rules';
  const tab: Tab = legacyRules
    ? 'alerts'
    : (VALID_TABS as readonly string[]).includes(raw || '')
      ? (raw as Tab)
      : 'overview';

  const alertsSubRaw = searchParams.get('subtab') || (legacyRules ? 'rules' : 'list');
  const alertsSub: AlertsSub = (VALID_ALERTS_SUB as readonly string[]).includes(
    alertsSubRaw,
  )
    ? (alertsSubRaw as AlertsSub)
    : 'list';

  const setTab = (next: string) => {
    const params: Record<string, string> = { tab: next };
    if (next === 'alerts') params.subtab = alertsSub;
    setSearchParams(params, { replace: true });
  };

  const setAlertsSub = (next: string) => {
    setSearchParams({ tab: 'alerts', subtab: next }, { replace: true });
  };

  return (
    <div className="space-y-4">
      <Tabs value={tab} onValueChange={setTab}>
        <div className="flex min-w-0 items-center justify-between gap-2">
          <div className="-mx-1 min-w-0 flex-1 overflow-x-auto px-1">
            <TabsList className="w-max" data-tour="monitoring-tabs">
              <TabsTrigger value="overview">{t('monitoring.tabs.overview')}</TabsTrigger>
              <TabsTrigger value="pipelines">{t('monitoring.tabs.pipelines')}</TabsTrigger>
              <TabsTrigger value="runs">{t('monitoring.tabs.runs')}</TabsTrigger>
              <TabsTrigger value="alerts">
                {t('monitoring.tabs.alerts')}
                {/* Same query as the alerts list (deduped): a firing count on
                    the tab so an incident is visible from any other tab. */}
                {firingCount > 0 && (
                  <span className="ml-1.5 rounded-full bg-destructive px-1.5 text-[10px] font-semibold leading-4 text-destructive-foreground tabular-nums">
                    {firingCount}
                  </span>
                )}
              </TabsTrigger>
              <TabsTrigger value="system">{t('monitoring.tabs.system')}</TabsTrigger>
            </TabsList>
          </div>
          <GuidanceLightbulb />
        </div>
        <TabsContent value="overview" className="mt-4">
          <MonitoringOverviewPage />
        </TabsContent>
        <TabsContent value="pipelines" className="mt-4">
          <PipelineMonitoringPage />
        </TabsContent>
        <TabsContent value="runs" className="mt-4">
          <RecentRunsPage />
        </TabsContent>
        <TabsContent value="alerts" className="mt-4">
          <Tabs value={alertsSub} onValueChange={setAlertsSub} className="space-y-4">
            <TabsList>
              <TabsTrigger value="list">{t('monitoring.tabs.activeAlerts')}</TabsTrigger>
              <TabsTrigger value="rules">{t('monitoring.tabs.alertRules')}</TabsTrigger>
            </TabsList>
            <TabsContent value="list" className="mt-0">
              <AlertsListPage />
            </TabsContent>
            <TabsContent value="rules" className="mt-0">
              <AlertRulesPage />
            </TabsContent>
          </Tabs>
        </TabsContent>
        <TabsContent value="system" className="mt-4">
          <SystemHealthPage />
        </TabsContent>
      </Tabs>
    </div>
  );
}
