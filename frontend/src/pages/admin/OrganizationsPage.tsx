// ABAC Wave 1.6 — Organization admin page.
// Lives under /settings?tab=organizations. Admin-only.
// Simple table view with parent_code resolved + edit/delete actions.
// Defer: visual tree, drag-drop reparent (see fixes/06_policy_engine_pitfalls).

import { useMemo, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { toast } from 'sonner';
import { toastApiError } from '@/lib/apiError';
import { MoreHorizontal, Pencil, Plus, Trash2 } from 'lucide-react';
import { Button } from '@/components/ui/button';
import { Badge } from '@/components/ui/badge';
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card';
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
import { ConfirmDialog } from '@/components/ui/confirm-dialog';
import { TableSkeleton } from '@/components/ui/table-skeleton';
import {
  useDeleteOrganization,
  useOrganizationsFlat,
  type OrgNode,
} from '@/hooks/useOrganizations';
import OrgFormDialog from './OrgFormDialog';

export default function OrganizationsPage() {
  const { t } = useTranslation();
  const { data, isLoading } = useOrganizationsFlat();
  const deleteMut = useDeleteOrganization();
  const [editTarget, setEditTarget] = useState<OrgNode | null>(null);
  const [dialogOpen, setDialogOpen] = useState(false);
  const [deleteTarget, setDeleteTarget] = useState<OrgNode | null>(null);

  // Lookup parent code by id for the "Parent" column.
  const byId = useMemo(() => {
    const m = new Map<string, OrgNode>();
    (data || []).forEach((o) => m.set(o.id, o));
    return m;
  }, [data]);

  const openCreate = () => {
    setEditTarget(null);
    setDialogOpen(true);
  };

  const openEdit = (org: OrgNode) => {
    setEditTarget(org);
    setDialogOpen(true);
  };

  const confirmDelete = async () => {
    if (!deleteTarget) return;
    try {
      await deleteMut.mutateAsync(deleteTarget.id);
      toast.success(t('admin.orgs.deleted', 'Đã xóa tổ chức'));
    } catch (e: unknown) {
      toastApiError(e, t('admin.orgs.deleteFailed', 'Xóa tổ chức thất bại'));
      throw e;
    }
  };

  // Sort: HO first, then by code A-Z. Keeps the tree implicit but stable.
  const rows = useMemo(() => {
    const list = [...(data || [])];
    list.sort((a, b) => {
      const order: Record<string, number> = { HO: 0, REGION: 1, BRANCH: 2, DEPT: 3 };
      if (order[a.type] !== order[b.type]) return order[a.type] - order[b.type];
      return a.code.localeCompare(b.code);
    });
    return list;
  }, [data]);

  return (
    <div className="space-y-4">
      <div className="flex items-center justify-between">
        <div>
          <h2 className="text-xl font-semibold">
            {t('admin.orgs.title', 'Tổ chức')}
          </h2>
          <p className="text-sm text-muted-foreground">
            {t(
              'admin.orgs.subtitle',
              'Cây tổ chức HO → REGION → BRANCH → DEPT. Dùng để chấm scope cho persona ABAC.',
            )}
          </p>
        </div>
        <Button onClick={openCreate}>
          <Plus className="mr-2 h-4 w-4" />
          {t('admin.orgs.create', 'Tạo tổ chức mới')}
        </Button>
      </div>

      <Card>
        <CardHeader>
          <CardTitle className="text-base">
            {data
              ? t('admin.orgs.totalCount', {
                  count: data.length,
                  defaultValue: '{{count}} tổ chức',
                })
              : t('common.loading')}
          </CardTitle>
        </CardHeader>
        <CardContent>
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead className="w-[140px]">{t('admin.orgs.code', 'Mã')}</TableHead>
                <TableHead>{t('admin.orgs.name', 'Tên')}</TableHead>
                <TableHead className="w-[100px]">{t('admin.orgs.type', 'Loại')}</TableHead>
                <TableHead className="w-[180px]">
                  {t('admin.orgs.parent', 'Tổ chức cha')}
                </TableHead>
                <TableHead className="sticky right-0 z-10 bg-background text-right w-[60px]">
                  {t('admin.users.actions')}
                </TableHead>
              </TableRow>
            </TableHeader>
            {isLoading && <TableSkeleton rows={5} cols={5} />}
            <TableBody>
              {!isLoading && rows.length === 0 && (
                <TableRow>
                  <TableCell
                    colSpan={5}
                    className="text-center text-muted-foreground py-8"
                  >
                    {t('dashboard.noData')}
                  </TableCell>
                </TableRow>
              )}
              {rows.map((o) => {
                const parent = o.parent_id ? byId.get(o.parent_id) : null;
                return (
                  <TableRow key={o.id} className="group">
                    <TableCell className="font-medium">{o.code}</TableCell>
                    <TableCell>{o.name}</TableCell>
                    <TableCell>
                      <Badge variant="secondary" className="uppercase text-[10px]">
                        {o.type}
                      </Badge>
                    </TableCell>
                    <TableCell className="text-muted-foreground">
                      {parent ? `${parent.code} (${parent.type})` : '—'}
                    </TableCell>
                    <TableCell className="sticky right-0 bg-background group-hover:bg-muted/50 text-right">
                      <div className="flex justify-end">
                        <DropdownMenu>
                          <DropdownMenuTrigger asChild>
                            <Button
                              size="icon"
                              variant="ghost"
                              aria-label={t('admin.users.moreActions')}
                            >
                              <MoreHorizontal className="h-4 w-4" />
                            </Button>
                          </DropdownMenuTrigger>
                          <DropdownMenuContent align="end" className="w-48">
                            <DropdownMenuItem onClick={() => openEdit(o)}>
                              <Pencil className="mr-2 h-4 w-4" />
                              {t('common.edit')}
                            </DropdownMenuItem>
                            <DropdownMenuSeparator />
                            <DropdownMenuItem
                              disabled={o.type === 'HO'}
                              onClick={() => setDeleteTarget(o)}
                              className="text-destructive focus:text-destructive focus:bg-destructive/10"
                            >
                              <Trash2 className="mr-2 h-4 w-4" />
                              {t('common.delete')}
                            </DropdownMenuItem>
                          </DropdownMenuContent>
                        </DropdownMenu>
                      </div>
                    </TableCell>
                  </TableRow>
                );
              })}
            </TableBody>
          </Table>
        </CardContent>
      </Card>

      <OrgFormDialog
        open={dialogOpen}
        onOpenChange={setDialogOpen}
        org={editTarget}
      />

      <ConfirmDialog
        open={!!deleteTarget}
        onOpenChange={(o) => !o && setDeleteTarget(null)}
        tone="danger"
        title={t('admin.orgs.deleteConfirmTitle', 'Xóa tổ chức?')}
        description={t('admin.orgs.deleteConfirmDesc', {
          code: deleteTarget?.code,
          defaultValue:
            'Tổ chức "{{code}}" sẽ bị xóa. User đang gán tổ chức này sẽ mất scope. Không xóa được nếu còn tổ chức con hoặc user trực thuộc.',
        })}
        confirmLabel={t('common.delete')}
        onConfirm={confirmDelete}
      />
    </div>
  );
}
