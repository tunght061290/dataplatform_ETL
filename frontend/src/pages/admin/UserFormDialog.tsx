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
import { Checkbox } from '@/components/ui/checkbox';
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
import type { User } from '@/types/user';
import { useCreateUser, useUpdateUser } from '@/hooks/useUsers';
import { useRoleAccessConfig } from '@/hooks/useRoleAccess';

const FALLBACK_ROLES = [
  'admin',
  'de',
  'da',
  'business',
  'viewer',
  // Governance roles (Data Gov — vòng đời chuẩn hóa metadata)
  'system_owner',
  'business_steward',
  'data_steward',
  'data_owner',
] as const;

// Nhãn hiển thị gọn cho role có gạch dưới (governance). Role khác hiện uppercase.
const ROLE_LABELS: Record<string, string> = {
  system_owner: 'System Owner',
  business_steward: 'Biz Steward',
  data_steward: 'Data Steward',
  data_owner: 'Data Owner',
};

const createSchema = z.object({
  username: z.string().min(3).max(32),
  email: z.string().email(),
  full_name: z.string().min(1).max(100),
  password: z.string().min(8).max(128),
  roles: z.array(z.string().min(1)).min(1),
  note: z.string().max(200).optional().or(z.literal('')),
});

const editSchema = createSchema.omit({ username: true, password: true });

type CreateFormData = z.infer<typeof createSchema>;
type EditFormData = z.infer<typeof editSchema>;

interface Props {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  user?: User | null;
}

export default function UserFormDialog({ open, onOpenChange, user }: Props) {
  const { t } = useTranslation();
  const isEdit = !!user;
  const createMut = useCreateUser();
  const updateMut = useUpdateUser();
  const roleConfigQ = useRoleAccessConfig(open);
  const roleDefinitions = roleConfigQ.data?.roles ?? FALLBACK_ROLES.map((key) => ({
    key,
    label: ROLE_LABELS[key] ?? key.toUpperCase(),
  }));

  const form = useForm<CreateFormData>({
    resolver: zodResolver(isEdit ? (editSchema as never) : createSchema),
    defaultValues: {
      username: '',
      email: '',
      full_name: '',
      password: '',
      roles: ['da'],
      note: '',
    },
  });

  useEffect(() => {
    if (open) {
      form.reset(
        user
          ? {
              username: user.username,
              email: user.email,
              full_name: user.full_name,
              password: '',
              roles: user.roles.length > 0 ? user.roles : ['da'],
              note: user.note ?? '',
            }
          : { username: '', email: '', full_name: '', password: '', roles: ['da'], note: '' },
      );
    }
  }, [open, user, form]);

  const onSubmit = async (data: CreateFormData) => {
    try {
      if (isEdit && user) {
        const payload: EditFormData = {
          email: data.email,
          full_name: data.full_name,
          roles: data.roles,
          note: data.note || undefined,
        };
        await updateMut.mutateAsync({ id: user.id, payload });
        toast.success(t('admin.users.updated'));
      } else {
        await createMut.mutateAsync({
          username: data.username,
          email: data.email,
          full_name: data.full_name,
          password: data.password,
          roles: data.roles,
          note: data.note || undefined,
        });
        toast.success(t('admin.users.created'));
      }
      onOpenChange(false);
    } catch (e: unknown) {
      toastApiError(
        e,
        isEdit
          ? t('admin.users.updateFailed', 'Cập nhật user thất bại')
          : t('admin.users.createFailed', 'Tạo user thất bại'),
      );
    }
  };

  const submitting = createMut.isPending || updateMut.isPending;

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent dismissOnOutsideClick={false} className="sm:max-w-md">
        <DialogHeader>
          <DialogTitle>
            {isEdit ? t('admin.users.editTitle') : t('admin.users.createTitle')}
          </DialogTitle>
          <DialogDescription>
            {isEdit ? t('admin.users.editDesc') : t('admin.users.createDesc')}
          </DialogDescription>
        </DialogHeader>

        <Form {...form}>
          <form onSubmit={form.handleSubmit(onSubmit)} className="space-y-3">
            <FormField
              control={form.control}
              name="username"
              render={({ field }) => (
                <FormItem>
                  <FormLabel>{t('auth.username')}</FormLabel>
                  <FormControl>
                    <Input {...field} disabled={isEdit} autoComplete="off" />
                  </FormControl>
                  <FormMessage />
                </FormItem>
              )}
            />

            <FormField
              control={form.control}
              name="email"
              render={({ field }) => (
                <FormItem>
                  <FormLabel>Email</FormLabel>
                  <FormControl>
                    <Input {...field} type="email" autoComplete="off" />
                  </FormControl>
                  <FormMessage />
                </FormItem>
              )}
            />

            <FormField
              control={form.control}
              name="full_name"
              render={({ field }) => (
                <FormItem>
                  <FormLabel>{t('admin.users.fullName')}</FormLabel>
                  <FormControl>
                    <Input {...field} />
                  </FormControl>
                  <FormMessage />
                </FormItem>
              )}
            />

            {!isEdit && (
              <FormField
                control={form.control}
                name="password"
                render={({ field }) => (
                  <FormItem>
                    <FormLabel>{t('auth.password')}</FormLabel>
                    <FormControl>
                      <Input
                        {...field}
                        type="password"
                        autoComplete="new-password"
                        placeholder={t('admin.users.passwordMinHint', '≥ 8 ký tự')}
                      />
                    </FormControl>
                    <FormMessage />
                  </FormItem>
                )}
              />
            )}

            <FormField
              control={form.control}
              name="roles"
              render={({ field }) => (
                <FormItem>
                  <FormLabel>{t('admin.users.roles')}</FormLabel>
                  <div className="flex flex-wrap gap-3 pt-1">
                    {roleDefinitions.map(({ key: r, label }) => {
                      const checked = field.value?.includes(r);
                      // [M10-C2 pre-tag round 3] Hint for admin role grant.
                      // BE gate: only SUPER_ADMIN_USERNAMES can grant admin.
                      // FE doesn't know the list, so show warning when granting
                      // admin to a user who didn't already have it.
                      const isGrantingAdmin =
                        r === 'admin' &&
                        isEdit &&
                        user &&
                        !user.roles.includes('admin');
                      return (
                        <label
                          key={r}
                          className="flex items-center gap-2 text-sm cursor-pointer"
                          title={
                            isGrantingAdmin
                              ? t(
                                  'admin.users.superAdminHint',
                                  'Cấp quyền admin yêu cầu tài khoản Super Admin',
                                )
                              : undefined
                          }
                        >
                          <Checkbox
                            checked={checked}
                            onCheckedChange={(v) => {
                              const next = v
                                ? [...(field.value ?? []), r]
                                : (field.value ?? []).filter((x) => x !== r);
                              field.onChange(next);
                            }}
                          />
                          <span>{label}</span>
                        </label>
                      );
                    })}
                  </div>
                  <FormMessage />
                </FormItem>
              )}
            />

            <FormField
              control={form.control}
              name="note"
              render={({ field }) => (
                <FormItem>
                  <FormLabel>{t('admin.users.note')}</FormLabel>
                  <FormControl>
                    <Input {...field} maxLength={200} />
                  </FormControl>
                  <FormMessage />
                </FormItem>
              )}
            />


            <DialogFooter className="pt-2">
              <Button type="button" variant="outline" onClick={() => onOpenChange(false)}>
                {t('common.cancel')}
              </Button>
              <Button type="submit" disabled={submitting}>
                {submitting && <Loader2 className="mr-2 h-4 w-4 animate-spin" />}
                {t('common.save')}
              </Button>
            </DialogFooter>
          </form>
        </Form>
      </DialogContent>
    </Dialog>
  );
}
