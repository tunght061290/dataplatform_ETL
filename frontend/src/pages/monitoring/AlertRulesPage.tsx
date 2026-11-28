import { useState } from 'react';
import { useTranslation } from 'react-i18next';
import { toast } from 'sonner';
import { Copy, MoreHorizontal, Pencil, Plus, Trash2, Loader2 } from 'lucide-react';
import { Button } from '@/components/ui/button';
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card';
import { Switch } from '@/components/ui/switch';
import { Skeleton } from '@/components/ui/skeleton';
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@/components/ui/table';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import {
  AlertDialog,
  AlertDialogAction,
  AlertDialogCancel,
  AlertDialogContent,
  AlertDialogDescription,
  AlertDialogFooter,
  AlertDialogHeader,
  AlertDialogTitle,
} from '@/components/ui/alert-dialog';
import { SeverityBadge, StateBadge } from '@/components/monitoring/SeverityBadge';
import {
  useAlertRules,
  useDeleteAlertRule,
  useUpdateAlertRule,
} from '@/hooks/useMonitoring';
import type { AlertRule } from '@/types/monitoring';
import AlertRuleForm from './AlertRuleForm';

export default function AlertRulesPage() {
  const { t } = useTranslation();
  const { data: rules, isLoading } = useAlertRules();
  const updateMut = useUpdateAlertRule();
  const deleteMut = useDeleteAlertRule();

  const [formOpen, setFormOpen] = useState(false);
  const [editing, setEditing] = useState<AlertRule | null>(null);
  const [toDelete, setToDelete] = useState<AlertRule | null>(null);

  const onToggle = async (rule: AlertRule, enabled: boolean) => {
    try {
      await updateMut.mutateAsync({ id: rule.id, payload: { enabled } });
      toast.success(enabled ? t('monitoring.ruleEnabled') : t('monitoring.ruleDisabled'));
    } catch {
      toast.error(t('monitoring.updateFailed'));
    }
  };

  const onConfirmDelete = async () => {
    if (!toDelete) return;
    try {
      await deleteMut.mutateAsync(toDelete.id);
      toast.success(t('monitoring.ruleDeleted'));
      setToDelete(null);
    } catch {
      toast.error(t('monitoring.deleteFailed'));
    }
  };

  return (
    <div className="space-y-6">
      <div className="flex items-center justify-between">
        <div>
          <h1 className="text-2xl font-semibold">{t('monitoring.alertRulesTitle')}</h1>
          <p className="text-sm text-muted-foreground">
            {t('monitoring.alertRulesSubtitle')}
          </p>
        </div>
        <Button
          onClick={() => {
            setEditing(null);
            setFormOpen(true);
          }}
        >
          <Plus className="h-4 w-4 mr-1" /> {t('monitoring.createRule')}
        </Button>
      </div>

      <Card>
        <CardHeader>
          <CardTitle className="text-base">{t('monitoring.rulesList')}</CardTitle>
        </CardHeader>
        <CardContent>
          {isLoading ? (
            <Skeleton className="h-40 w-full" />
          ) : (rules?.length ?? 0) === 0 ? (
            <div className="py-8 text-center text-sm text-muted-foreground">
              {t('monitoring.noRules')}
            </div>
          ) : (
            <Table>
              <TableHeader>
                <TableRow>
                  <TableHead className="w-12">{t('monitoring.colEnabled')}</TableHead>
                  <TableHead>{t('monitoring.colName')}</TableHead>
                  <TableHead>{t('monitoring.colType')}</TableHead>
                  <TableHead>{t('monitoring.colSeverity')}</TableHead>
                  <TableHead>{t('monitoring.colState')}</TableHead>
                  <TableHead>{t('monitoring.colThreshold')}</TableHead>
                  <TableHead className="w-24"></TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {rules!.map((r) => (
                  <TableRow key={r.id}>
                    <TableCell>
                      <Switch
                        checked={r.enabled}
                        disabled={updateMut.isPending && updateMut.variables?.id === r.id}
                        onCheckedChange={(c) => onToggle(r, c)}
                      />
                    </TableCell>
                    <TableCell>
                      <div className="font-medium">{r.display_name ?? r.name}</div>
                      <div className="text-xs text-muted-foreground font-mono">
                        {r.name}
                      </div>
                    </TableCell>
                    <TableCell className="text-sm">{r.alert_type}</TableCell>
                    <TableCell>
                      <SeverityBadge severity={r.severity} />
                    </TableCell>
                    <TableCell>
                      <StateBadge state={r.current_state} />
                    </TableCell>
                    <TableCell className="text-sm font-mono">
                      {r.comparison_op} {Number(r.threshold)}
                    </TableCell>
                    {/* [M8-M1 audit round 3] Clone + Edit + Delete via dropdown */}
                    <TableCell className="text-right">
                      <DropdownMenu>
                        <DropdownMenuTrigger asChild>
                          <Button variant="ghost" size="icon" className="h-8 w-8" aria-label={t('common.moreActions', 'Thao tác khác')}>
                            <MoreHorizontal className="h-3.5 w-3.5" />
                          </Button>
                        </DropdownMenuTrigger>
                        <DropdownMenuContent align="end">
                          <DropdownMenuItem
                            onClick={() => {
                              setEditing(r);
                              setFormOpen(true);
                            }}
                          >
                            <Pencil className="mr-2 h-3.5 w-3.5" />
                            {t('monitoring.edit')}
                          </DropdownMenuItem>
                          <DropdownMenuItem
                            onClick={() => {
                              // Clone: open form pre-filled with existing data, name suffixed " (copy)"
                              setEditing({
                                ...r,
                                id: '',
                                name: `${r.name}_copy`,
                                display_name: r.display_name
                                  ? `${r.display_name} (copy)`
                                  : `${r.name} (copy)`,
                              } as unknown as AlertRule);
                              setFormOpen(true);
                            }}
                          >
                            <Copy className="mr-2 h-3.5 w-3.5" />
                            {t('monitoring.clone')}
                          </DropdownMenuItem>
                          <DropdownMenuSeparator />
                          <DropdownMenuItem
                            className="text-red-600 focus:text-red-600"
                            onClick={() => setToDelete(r)}
                          >
                            <Trash2 className="mr-2 h-3.5 w-3.5" />
                            {t('monitoring.delete')}
                          </DropdownMenuItem>
                        </DropdownMenuContent>
                      </DropdownMenu>
                    </TableCell>
                  </TableRow>
                ))}
              </TableBody>
            </Table>
          )}
        </CardContent>
      </Card>

      <AlertRuleForm
        open={formOpen}
        onClose={() => {
          setFormOpen(false);
          setEditing(null);
        }}
        rule={editing}
      />

      <AlertDialog open={!!toDelete} onOpenChange={(o) => !o && setToDelete(null)}>
        <AlertDialogContent>
          <AlertDialogHeader>
            <AlertDialogTitle>{t('monitoring.deleteRuleTitle', { name: toDelete?.name })}</AlertDialogTitle>
            <AlertDialogDescription>
              {t('monitoring.deleteRuleDesc')}
            </AlertDialogDescription>
          </AlertDialogHeader>
          <AlertDialogFooter>
            <AlertDialogCancel>{t('common.cancel')}</AlertDialogCancel>
            <AlertDialogAction
              onClick={(e) => {
                e.preventDefault();
                void onConfirmDelete();
              }}
              disabled={deleteMut.isPending}
              className="bg-destructive text-destructive-foreground hover:bg-destructive/90"
            >
              {deleteMut.isPending && <Loader2 className="mr-2 h-4 w-4 animate-spin" />}
              {t('common.delete')}
            </AlertDialogAction>
          </AlertDialogFooter>
        </AlertDialogContent>
      </AlertDialog>
    </div>
  );
}
