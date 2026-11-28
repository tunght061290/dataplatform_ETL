// T1.1 — Query Profile Dialog. Calls /queries/profile/capture with the current
// SQL and renders the parsed operator tree as a ReactFlow DAG (pan/zoom,
// multi-branch readable). The graph renderer lives in ProfilePlanGraph.tsx;
// this file keeps fetch + dialog shell + tabs only.
import { useEffect, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { Activity, Loader2 } from 'lucide-react';
import api from '@/lib/api';
import { Button } from '@/components/ui/button';
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';
import { ScrollArea } from '@/components/ui/scroll-area';
import { Tabs, TabsContent, TabsList, TabsTrigger } from '@/components/ui/tabs';
import { Skeleton } from '@/components/ui/skeleton';
import { toast } from 'sonner';
import { extractApiError } from '@/lib/apiError';
import { PlanGraph, type PlanNode } from './ProfilePlanGraph';

interface ProfileResponse {
  query_id: string;
  plan_text: string | null;
  profile_json: {
    nodes: PlanNode[];
    root_id: string | null;
    total_time_ms?: number | null;
  } | null;
  bytes_scanned: number | null;
  rows_in: number | null;
  rows_out: number | null;
  created_at: string;
}

interface Props {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  sql: string;
}

export function ProfileDialog({ open, onOpenChange, sql }: Props) {
  const { t } = useTranslation();
  const [loading, setLoading] = useState(false);
  const [profile, setProfile] = useState<ProfileResponse | null>(null);
  const [error, setError] = useState<string | null>(null);

  const capture = async () => {
    if (!sql.trim()) {
      toast.error(t('workspace.profile.noSql'));
      return;
    }
    setLoading(true);
    setError(null);
    setProfile(null);
    try {
      const { data } = await api.post<ProfileResponse>('/queries/profile/capture', { sql });
      setProfile(data);
    } catch (e: unknown) {
      setError(extractApiError(e, t('workspace.profile.captureFailed')));
    } finally {
      setLoading(false);
    }
  };

  // Capture whenever the dialog is OPENED BY THE PARENT. Radix calls
  // onOpenChange only for its own transitions (Esc, ×), never for a
  // controlled `open=true`, so the capture never ran and the dialog was blank.
  useEffect(() => {
    if (open) void capture();
    else {
      setProfile(null);
      setError(null);
    }
    // eslint-disable-next-line react-hooks/exhaustive-deps -- run per open, with the SQL of that moment
  }, [open]);
  const handleOpenChange = (next: boolean) => onOpenChange(next);

  return (
    <Dialog open={open} onOpenChange={handleOpenChange}>
      {/* [AUDIT 2026-07-14] Dialog cần rộng + cao để chứa tree nhiều Fragment.
          `max-w-4xl` (896px) + h auto quá chật → nodes tràn ra ngoài. Đổi sang
          `max-w-6xl` (1152px), chiếm ~85vh, và chuyển sang flex-column để
          Tabs/graph co giãn theo chiều dọc. */}
      <DialogContent className="flex h-[85vh] w-[92vw] max-w-6xl flex-col gap-3 p-0">
        <DialogHeader className="border-b px-5 pb-3 pt-4">
          <DialogTitle className="flex items-center gap-2">
            <Activity className="h-4 w-4" /> Query Profile
          </DialogTitle>
          <DialogDescription>
            EXPLAIN ANALYZE — StarRocks operator tree + per-node stats.
          </DialogDescription>
        </DialogHeader>

        <div className="flex flex-1 flex-col gap-3 overflow-hidden px-5">
          {loading && (
            <div className="space-y-2 py-6">
              <div className="flex items-center gap-2 text-sm text-muted-foreground">
                <Loader2 className="h-4 w-4 animate-spin" /> {t('workspace.profile.capturing')}
              </div>
              <Skeleton className="h-4 w-full" />
              <Skeleton className="h-4 w-2/3" />
              <Skeleton className="h-4 w-5/6" />
            </div>
          )}

          {error && (
            <div className="rounded-md border border-danger-border bg-danger-bg p-3 text-sm text-danger-fg">
              {error}
            </div>
          )}

          {!loading && !error && !profile && (
            <div className="py-6 text-center text-sm text-muted-foreground">
              <Button size="sm" variant="outline" onClick={() => void capture()}>
                {t('workspace.profile.capture', 'Đo kế hoạch thực thi')}
              </Button>
            </div>
          )}

          {profile && (
            <Tabs defaultValue="tree" className="flex w-full flex-1 flex-col overflow-hidden">
              <TabsList className="shrink-0 self-start">
                <TabsTrigger value="tree">Operator tree</TabsTrigger>
                <TabsTrigger value="raw">Raw plan</TabsTrigger>
              </TabsList>
              <TabsContent value="tree" className="flex-1 overflow-hidden data-[state=inactive]:hidden">
                {profile.profile_json?.root_id && profile.profile_json.nodes.length > 0 ? (
                  <div className="h-full w-full">
                    <PlanGraph
                      nodes={profile.profile_json.nodes}
                      rootId={profile.profile_json.root_id}
                    />
                  </div>
                ) : (
                  <div className="h-full rounded-md border p-3 text-sm text-muted-foreground">
                    {t('workspace.profile.treeParseFailed')}
                  </div>
                )}
              </TabsContent>
              <TabsContent value="raw" className="flex-1 overflow-hidden data-[state=inactive]:hidden">
                <ScrollArea className="h-full rounded-md border bg-muted p-3">
                  <pre className="whitespace-pre-wrap font-mono text-xs">
                    {profile.plan_text || '— empty —'}
                  </pre>
                </ScrollArea>
              </TabsContent>
            </Tabs>
          )}
        </div>

        <div className="flex shrink-0 justify-end gap-2 border-t px-5 py-3">
          <Button variant="outline" onClick={capture} disabled={loading}>
            {t('workspace.profile.recapture')}
          </Button>
          <Button variant="outline" onClick={() => onOpenChange(false)}>
            {t('workspace.profile.close')}
          </Button>
        </div>
      </DialogContent>
    </Dialog>
  );
}
