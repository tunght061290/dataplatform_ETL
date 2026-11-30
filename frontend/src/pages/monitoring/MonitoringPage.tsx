import { useSearchParams } from 'react-router-dom';
import { useTranslation } from 'react-i18next';
import { Tabs, TabsContent, TabsList, TabsTrigger } from '@/components/ui/tabs';
import GuidanceLightbulb from '@/guidance/GuidanceLightbulb';
import PipelineMonitoringPage from './PipelineMonitoringPage';
import RecentRunsPage from './RecentRunsPage';
import SystemHealthPage from './SystemHealthPage';

// Three questions, three tabs: what ran (runs), how it trends (trend), is the
// platform healthy (system). The overview moved to the home page; alert rules
// were PromQL against a Prometheus this stack does not run, so they never fired.
const VALID_TABS = ['runs', 'pipelines', 'system'] as const;
type Tab = (typeof VALID_TABS)[number];

export default function MonitoringPage() {
  const { t } = useTranslation();
  const [searchParams, setSearchParams] = useSearchParams();
  const raw = searchParams.get('tab');
  // Old links (?tab=overview|alerts|rules) land on the runs list.
  const tab: Tab = (VALID_TABS as readonly string[]).includes(raw || '') ? (raw as Tab) : 'runs';
  const setTab = (next: string) => setSearchParams({ tab: next }, { replace: true });

  return (
    <div className="space-y-4">
      <Tabs value={tab} onValueChange={setTab}>
        <div className="flex min-w-0 items-center justify-between gap-2">
          <div className="-mx-1 min-w-0 flex-1 overflow-x-auto px-1">
            <TabsList className="w-max" data-tour="monitoring-tabs">
              <TabsTrigger value="runs">{t('monitoring.tabs.runs')}</TabsTrigger>
              <TabsTrigger value="pipelines">{t('monitoring.tabs.trend', 'Xu hướng')}</TabsTrigger>
              <TabsTrigger value="system">{t('monitoring.tabs.system')}</TabsTrigger>
            </TabsList>
          </div>
          <GuidanceLightbulb />
        </div>
        <TabsContent value="runs" className="mt-4">
          <RecentRunsPage />
        </TabsContent>
        <TabsContent value="pipelines" className="mt-4">
          <PipelineMonitoringPage />
        </TabsContent>
        <TabsContent value="system" className="mt-4">
          <SystemHealthPage />
        </TabsContent>
      </Tabs>
    </div>
  );
}
