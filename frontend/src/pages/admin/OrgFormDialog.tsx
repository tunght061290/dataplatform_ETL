// ABAC Wave 1.6 — Organization create/edit dialog.
// Edit mode: only `name` + `manager_user_id` editable (per backend OrgUpdate
// schema). Parent change is a separate "Move" action → use OrgMoveDialog (TBD;
// not in MVP). For now, parent_id is set only at creation.

import { useEffect } from 'react';
import { useForm } from 'react-hook-form';
import { zodResolver } from '@hookform/resolvers/zod';
import { z } from 'zod';
import { useTranslation } from 'react-i18next';
import { toast } from 'sonner';
import { toastApiError } from '@/lib/apiError';
import { Loader2 } from 'lucide-react';
import { Button } from '@/components/ui/button';
import { Input } from '@/components/ui/input';
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';
import {
  Form,
  FormControl,
  FormField,
  FormItem,
  FormLabel,
  FormMessage,
} from '@/components/ui/form';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import {
  useCreateOrganization,
  useOrganizationsFlat,
  useUpdateOrganization,
  type OrgNode,
  type OrgType,
} from '@/hooks/useOrganizations';

const ORG_TYPES: OrgType[] = ['HO', 'REGION', 'BRANCH', 'DEPT'];

const formSchema = z.object({
  code: z
    .string()
    .min(1, 'admin.orgs.errors.required')
    .max(32, 'admin.orgs.errors.codeTooLong')
    .regex(/^[A-Za-z0-9._-]+$/, 'admin.orgs.errors.invalidCode'),
  name: z.string().min(1, 'admin.orgs.errors.required').max(200, 'admin.orgs.errors.nameTooLong'),
  type: z.enum(['HO', 'REGION', 'BRANCH', 'DEPT']),
  parent_id: z.string().nullable().optional(),
  manager_user_id: z.string().nullable().optional(),
});

type FormValues = z.infer<typeof formSchema>;

interface Props {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  org: OrgNode | null;
}

export default function OrgFormDialog({ open, onOpenChange, org }: Props) {
  const { t } = useTranslation();
  const isEdit = !!org;
  const createMut = useCreateOrganization();
  const updateMut = useUpdateOrganization();
  const { data: orgsFlat } = useOrganizationsFlat();

  const form = useForm<FormValues>({
    resolver: zodResolver(formSchema),
    defaultValues: {
      code: '',
      name: '',
      type: 'BRANCH',
      parent_id: null,
      manager_user_id: null,
    },
  });

  useEffect(() => {
    if (org) {
      form.reset({
        code: org.code,
        name: org.name,
        type: org.type,
        parent_id: org.parent_id,
        manager_user_id: org.manager_user_id,
      });
    } else {
      form.reset({
        code: '',
        name: '',
        type: 'BRANCH',
        parent_id: null,
        manager_user_id: null,
      });
    }
  }, [org, open, form]);

  const onSubmit = async (values: FormValues) => {
    try {
      if (isEdit && org) {
        await updateMut.mutateAsync({
          id: org.id,
          payload: {
            name: values.name,
            manager_user_id: values.manager_user_id || null,
          },
        });
        toast.success(t('admin.orgs.updated', 'Đã cập nhật tổ chức'));
      } else {
        await createMut.mutateAsync({
          code: values.code,
          name: values.name,
          type: values.type,
          parent_id: values.parent_id || null,
          manager_user_id: values.manager_user_id || null,
        });
        toast.success(t('admin.orgs.created', 'Đã tạo tổ chức'));
      }
      onOpenChange(false);
    } catch (e: unknown) {
      toastApiError(
        e,
        isEdit
          ? t('admin.orgs.updateFailed', 'Cập nhật tổ chức thất bại')
          : t('admin.orgs.createFailed', 'Tạo tổ chức thất bại'),
      );
    }
  };

  const submitting = createMut.isPending || updateMut.isPending;
  const selectedType = form.watch('type');
  // HO has no parent; everything else needs one.
  const parentOptions = (orgsFlat || []).filter((o) => {
    if (selectedType === 'HO') return false;
    if (selectedType === 'REGION') return o.type === 'HO';
    if (selectedType === 'BRANCH') return o.type === 'REGION' || o.type === 'HO';
    if (selectedType === 'DEPT') return o.type === 'BRANCH';
    return true;
  });

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="sm:max-w-md">
        <DialogHeader>
          <DialogTitle>
            {isEdit
              ? t('admin.orgs.edit', 'Sửa tổ chức')
              : t('admin.orgs.create', 'Tạo tổ chức mới')}
          </DialogTitle>
          <DialogDescription>
            {isEdit
              ? t('admin.orgs.editHint', 'Mã và loại không đổi được. Chuyển cha dùng chức năng riêng.')
              : t('admin.orgs.createHint', 'HO là gốc, dưới đó là REGION → BRANCH → DEPT.')}
          </DialogDescription>
        </DialogHeader>

        <Form {...form}>
          <form onSubmit={form.handleSubmit(onSubmit)} className="space-y-3">
            <FormField
              control={form.control}
              name="code"
              render={({ field }) => (
                <FormItem>
                  <FormLabel>{t('admin.orgs.code', 'Mã tổ chức')}</FormLabel>
                  <FormControl>
                    <Input
                      placeholder="HCM-Q1"
                      autoComplete="off"
                      disabled={isEdit}
                      {...field}
                    />
                  </FormControl>
                  <FormMessage />
                </FormItem>
              )}
            />

            <FormField
              control={form.control}
              name="name"
              render={({ field }) => (
                <FormItem>
                  <FormLabel>{t('admin.orgs.name', 'Tên tổ chức')}</FormLabel>
                  <FormControl>
                    <Input
                      placeholder={t('admin.orgs.namePlaceholder', 'Chi nhánh Quận 1')}
                      autoComplete="off"
                      {...field}
                    />
                  </FormControl>
                  <FormMessage />
                </FormItem>
              )}
            />

            <FormField
              control={form.control}
              name="type"
              render={({ field }) => (
                <FormItem>
                  <FormLabel>{t('admin.orgs.type', 'Loại')}</FormLabel>
                  <Select
                    onValueChange={field.onChange}
                    value={field.value}
                    disabled={isEdit}
                  >
                    <FormControl>
                      <SelectTrigger>
                        <SelectValue />
                      </SelectTrigger>
                    </FormControl>
                    <SelectContent>
                      {ORG_TYPES.map((tp) => (
                        <SelectItem key={tp} value={tp}>
                          {tp}
                        </SelectItem>
                      ))}
                    </SelectContent>
                  </Select>
                  <FormMessage />
                </FormItem>
              )}
            />

            {selectedType !== 'HO' && !isEdit && (
              <FormField
                control={form.control}
                name="parent_id"
                render={({ field }) => (
                  <FormItem>
                    <FormLabel>{t('admin.orgs.parent', 'Tổ chức cha')}</FormLabel>
                    <Select
                      onValueChange={field.onChange}
                      value={field.value ?? undefined}
                    >
                      <FormControl>
                        <SelectTrigger>
                          <SelectValue
                            placeholder={t('admin.orgs.selectParent', 'Chọn tổ chức cha')}
                          />
                        </SelectTrigger>
                      </FormControl>
                      <SelectContent>
                        {parentOptions.map((o) => (
                          <SelectItem key={o.id} value={o.id}>
                            {o.code} — {o.name} ({o.type})
                          </SelectItem>
                        ))}
                      </SelectContent>
                    </Select>
                    <FormMessage />
                  </FormItem>
                )}
              />
            )}

            <DialogFooter>
              <Button
                type="button"
                variant="ghost"
                onClick={() => onOpenChange(false)}
                disabled={submitting}
              >
                {t('common.cancel')}
              </Button>
              <Button type="submit" disabled={submitting}>
                {submitting && <Loader2 className="mr-2 h-4 w-4 animate-spin" />}
                {isEdit ? t('common.save') : t('common.create')}
              </Button>
            </DialogFooter>
          </form>
        </Form>
      </DialogContent>
    </Dialog>
  );
}
