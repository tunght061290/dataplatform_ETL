import { useSearchParams } from 'react-router-dom';
import { useTranslation } from 'react-i18next';
import GuidanceLightbulb from '@/guidance/GuidanceLightbulb';
import { Tabs, TabsContent, TabsList, TabsTrigger } from '@/components/ui/tabs';
import IngestionList from '@/components/pipelines/IngestionList';
import ReconciliationListView from '@/components/pipelines/ReconciliationListView';

// Batch | Đối soát tabs. URL `?tab=batch|reconciliation` keeps the tab across
// reloads and shared links. Đối soát = the cross-pipeline reconciliation view.
const VALID_TABS = ['batch', 'reconciliation'] as const;
type PipeTab = (typeof VALID_TABS)[number];

export default function PipelinesPage() {
  const { t } = useTranslation();
  const [searchParams, setSearchParams] = useSearchParams();
  const raw = searchParams.get('tab');
  const tab: PipeTab = (VALID_TABS as readonly string[]).includes(raw || '')
    ? (raw as PipeTab)
    : 'batch';

  const setTab = (next: string) => {
    // `replace: true` để back-button không chứa từng lần click tab — pattern
    // khớp MonitoringPage.
    setSearchParams({ tab: next }, { replace: true });
  };

  return (
    <div className="space-y-4">
      <div>
        <div className="flex items-center gap-1.5">
          <h1 className="text-2xl font-semibold">{t('pipelines.title')}</h1>
          <GuidanceLightbulb />
        </div>
        <p className="text-sm text-muted-foreground">{t('pipelines.subtitle')}</p>
      </div>

      <Tabs value={tab} onValueChange={setTab}>
        <TabsList data-tour="pipeline-tabs">
          <TabsTrigger value="batch">{t('pipelines.tabBatch')}</TabsTrigger>
          <TabsTrigger value="reconciliation">{t('pipelines.tabReconciliation')}</TabsTrigger>
        </TabsList>
        <TabsContent value="batch" className="mt-4">
          <IngestionList />
        </TabsContent>
        <TabsContent value="reconciliation" className="mt-4">
          <ReconciliationListView />
        </TabsContent>
      </Tabs>
    </div>
  );
}
