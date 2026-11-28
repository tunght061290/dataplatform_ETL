import { useEffect, useMemo, useState } from 'react';
import {
  Check,
  Info,
  Loader2,
  Lock,
  Pencil,
  Plus,
  RotateCcw,
  ShieldCheck,
  Trash2,
} from 'lucide-react';
import { useTranslation } from 'react-i18next';
import { toast } from 'sonner';
import { toastApiError } from '@/lib/apiError';
import { cn } from '@/lib/utils';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card';
import { Checkbox } from '@/components/ui/checkbox';
import { ConfirmDialog } from '@/components/ui/confirm-dialog';
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';
import { Input } from '@/components/ui/input';
import { Label } from '@/components/ui/label';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import { Skeleton } from '@/components/ui/skeleton';
import { Textarea } from '@/components/ui/textarea';
import {
  type AppModule,
  useCreateCustomRole,
  useDeleteCustomRole,
  useRoleAccessConfig,
  useUpdateCustomRole,
  useUpdateRoleAccess,
} from '@/hooks/useRoleAccess';

const KEY_PATTERN = /^[a-z][a-z0-9_]{1,31}$/;

interface IdentityForm {
  key: string;
  label: string;
  description: string;
  base_role: string;
}

const EMPTY_IDENTITY: IdentityForm = {
  key: '',
  label: '',
  description: '',
  base_role: 'de',
};

export default function RoleAccessTab() {
  const { t, i18n } = useTranslation();
  const configQ = useRoleAccessConfig();
  const update = useUpdateRoleAccess();
  const createRole = useCreateCustomRole();
  const updateRole = useUpdateCustomRole();
  const deleteRole = useDeleteCustomRole();

  const [selectedRole, setSelectedRole] = useState('de');
  const [matrix, setMatrix] = useState<Record<string, AppModule[]>>({});
  const [customModules, setCustomModules] = useState<Record<string, AppModule[]>>({});

  const [dialogOpen, setDialogOpen] = useState(false);
  const [editingKey, setEditingKey] = useState<string | null>(null);
  const [identity, setIdentity] = useState<IdentityForm>(EMPTY_IDENTITY);
  const [pendingDelete, setPendingDelete] = useState<string | null>(null);
  // Switching role with unsaved edits silently lost them (the next save of
  // another role refetched the config over them) — ask first.
  const [pendingSwitch, setPendingSwitch] = useState<string | null>(null);

  useEffect(() => {
    if (!configQ.data) return;
    setMatrix(configQ.data.matrix);
    setCustomModules(
      Object.fromEntries((configQ.data.custom_roles ?? []).map((r) => [r.key, r.modules])),
    );
  }, [configQ.data]);

  const config = configQ.data;
  const customRole = config?.custom_roles?.find((r) => r.key === selectedRole);
  const isCustom = Boolean(customRole);

  const dirty = useMemo(() => {
    if (!config) return false;
    if (customRole) {
      return (
        JSON.stringify(customModules[customRole.key] ?? []) !==
        JSON.stringify(customRole.modules)
      );
    }
    return JSON.stringify(matrix) !== JSON.stringify(config.matrix);
  }, [config, customRole, customModules, matrix]);

  if (configQ.isLoading) {
    return (
      <div className="space-y-4">
        <Skeleton className="h-8 w-64" />
        <Skeleton className="h-20 w-full" />
        <Skeleton className="h-80 w-full" />
      </div>
    );
  }

  if (!config) {
    return (
      <Card>
        <CardContent className="py-8 text-sm text-muted-foreground">
          {t('settings.roleAccess.loadFailed', 'Không tải được cấu hình vai trò.')}
        </CardContent>
      </Card>
    );
  }

  const selectedDefinition = config.roles.find((role) => role.key === selectedRole);
  const current = new Set(
    (customRole ? customModules[customRole.key] : matrix[selectedRole]) ?? [],
  );
  // A custom role can only reach what its base role's API already serves.
  const compatibilityRole = customRole?.base_role ?? selectedRole;
  const saving = update.isPending || updateRole.isPending;

  const toggle = (module: AppModule, checked: boolean) => {
    const next = new Set(current);
    if (checked) next.add(module);
    else next.delete(module);
    if (customRole) {
      setCustomModules((prev) => ({ ...prev, [customRole.key]: [...next] }));
    } else {
      setMatrix((prev) => ({ ...prev, [selectedRole]: [...next] }));
    }
  };

  const resetRole = () => {
    if (customRole) {
      setCustomModules((prev) => ({ ...prev, [customRole.key]: customRole.modules }));
      return;
    }
    setMatrix((prev) => ({
      ...prev,
      [selectedRole]: [...(config.defaults[selectedRole] ?? [])],
    }));
  };

  const save = async () => {
    try {
      if (customRole) {
        await updateRole.mutateAsync({
          key: customRole.key,
          label: customRole.label,
          description: customRole.description ?? undefined,
          base_role: customRole.base_role,
          modules: customModules[customRole.key] ?? [],
        });
      } else {
        await update.mutateAsync(matrix);
      }
      toast.success(
        t('settings.roleAccess.saved', 'Đã lưu quyền hiển thị module theo vai trò.'),
      );
    } catch (error: unknown) {
      toastApiError(error, t('settings.roleAccess.saveFailed', 'Lưu cấu hình vai trò thất bại'));
    }
  };

  const openCreate = () => {
    setEditingKey(null);
    setIdentity(EMPTY_IDENTITY);
    setDialogOpen(true);
  };

  const openEdit = () => {
    if (!customRole) return;
    setEditingKey(customRole.key);
    setIdentity({
      key: customRole.key,
      label: customRole.label,
      description: customRole.description ?? '',
      base_role: customRole.base_role,
    });
    setDialogOpen(true);
  };

  const submitIdentity = async () => {
    const payload = {
      label: identity.label.trim(),
      description: identity.description.trim() || undefined,
      base_role: identity.base_role,
    };
    try {
      if (editingKey) {
        // Changing the base role can strip menus its API cannot serve; send
        // the current selection and let the server drop what is now invalid.
        const allowed = new Set(
          config.modules
            .filter((m) => m.compatible_roles.includes(identity.base_role))
            .map((m) => m.key),
        );
        await updateRole.mutateAsync({
          ...payload,
          key: editingKey,
          modules: (customModules[editingKey] ?? []).filter((m) => allowed.has(m)),
        });
        toast.success(t('settings.roleAccess.roleUpdated', 'Đã cập nhật vai trò.'));
      } else {
        const key = identity.key.trim().toLowerCase();
        await createRole.mutateAsync({ ...payload, key, modules: [] });
        setSelectedRole(key);
        toast.success(
          t(
            'settings.roleAccess.roleCreated',
            'Đã tạo vai trò. Giờ tick các menu bên dưới rồi bấm Lưu.',
          ),
        );
      }
      setDialogOpen(false);
    } catch (error: unknown) {
      toastApiError(error, t('settings.roleAccess.roleSaveFailed', 'Lưu vai trò thất bại'));
    }
  };

  const confirmDelete = async () => {
    if (!pendingDelete) return;
    try {
      await deleteRole.mutateAsync(pendingDelete);
      setSelectedRole('de');
      setPendingDelete(null);
      toast.success(t('settings.roleAccess.roleDeleted', 'Đã xóa vai trò.'));
    } catch (error: unknown) {
      toastApiError(error, t('settings.roleAccess.roleDeleteFailed', 'Xóa vai trò thất bại'));
    }
  };

  const canSubmitIdentity =
    identity.label.trim().length > 0 &&
    (editingKey !== null || KEY_PATTERN.test(identity.key.trim().toLowerCase()));

  const builtinRoles = config.roles.filter((r) => r.is_builtin !== false);
  const customRoles = config.roles.filter((r) => r.is_builtin === false);

  const renderChip = (role: { key: string; label: string }, custom: boolean) => (
    <button
      key={role.key}
      type="button"
      role="tab"
      aria-selected={selectedRole === role.key}
      onClick={() => {
        if (role.key === selectedRole) return;
        if (dirty) setPendingSwitch(role.key);
        else setSelectedRole(role.key);
      }}
      className={cn(
        'rounded-md border px-3 py-2 text-sm transition-colors',
        custom && 'border-dashed',
        selectedRole === role.key
          ? 'border-primary bg-primary text-primary-foreground'
          : 'bg-card hover:bg-accent',
      )}
    >
      {role.label}
      <span className="ml-1.5 text-[10px] opacity-75">{role.key}</span>
    </button>
  );

  return (
    <div className="space-y-5">
      <div className="flex flex-wrap items-start justify-between gap-3">
        <div>
          <h2 className="text-xl font-semibold">
            {t('settings.roleAccess.title', 'Vai trò & truy cập module')}
          </h2>
          <p className="mt-1 text-sm text-muted-foreground">
            {t(
              'settings.roleAccess.description',
              'Chọn các module xuất hiện trên menu và được mở từ giao diện cho từng vai trò.',
            )}
          </p>
        </div>
        <Button type="button" onClick={openCreate}>
          <Plus className="mr-2 h-4 w-4" />
          {t('settings.roleAccess.createRole', 'Tạo vai trò')}
        </Button>
      </div>

      <div className="flex gap-2 rounded-lg border border-info-border bg-info-bg/40 p-3 text-sm">
        <Info className="mt-0.5 h-4 w-4 shrink-0 text-info-fg" />
        <div className="space-y-1">
          <p>
            {t(
              'settings.roleAccess.composable',
              'Vai trò có thể kết hợp trên cùng một user; quyền menu hiệu lực là hợp của tất cả vai trò đã gán.',
            )}
          </p>
          <p className="text-xs text-muted-foreground">
            {t(
              'settings.roleAccess.securityBoundary',
              'Đây là quyền vào module. Quyền đọc/ghi từng bảng vẫn cấu hình riêng tại “Phân quyền dữ liệu”. Các module không tương thích API sẽ bị khóa để tránh giao diện mở được nhưng thao tác trả 403.',
            )}
          </p>
        </div>
      </div>

      <div className="space-y-3">
        <div
          className="flex flex-wrap gap-2"
          role="tablist"
          aria-label={t('settings.roleAccess.roles', 'Vai trò')}
        >
          {builtinRoles.map((role) => renderChip(role, false))}
        </div>
        {customRoles.length > 0 && (
          <div className="space-y-1.5">
            <p className="text-xs font-medium text-muted-foreground">
              {t('settings.roleAccess.customGroup', 'Vai trò tùy chỉnh')}
            </p>
            <div className="flex flex-wrap gap-2" role="tablist">
              {customRoles.map((role) => renderChip(role, true))}
            </div>
          </div>
        )}
      </div>

      <Card>
        <CardHeader className="pb-3">
          <div className="flex flex-wrap items-center justify-between gap-3">
            <div className="min-w-0">
              <div className="flex flex-wrap items-center gap-2">
                <CardTitle className="text-base">
                  {selectedDefinition?.label ?? selectedRole}
                </CardTitle>
                {isCustom ? (
                  <Badge variant="outline" className="font-normal">
                    {t('settings.roleAccess.inheritsFrom', 'Kế thừa')}:{' '}
                    {config.roles.find((r) => r.key === customRole?.base_role)?.label ??
                      customRole?.base_role}
                  </Badge>
                ) : (
                  <Badge variant="secondary" className="gap-1 font-normal">
                    <Lock className="h-3 w-3" />
                    {t('settings.roleAccess.builtin', 'Dựng sẵn')}
                  </Badge>
                )}
              </div>
              <p className="mt-1 text-xs text-muted-foreground">
                {selectedRole === 'admin'
                  ? t(
                      'settings.roleAccess.adminFixed',
                      'Administrator luôn thấy toàn bộ module để tránh tự khóa hệ thống.',
                    )
                  : isCustom
                    ? t(
                        'settings.roleAccess.customHint',
                        'Vai trò này gọi được đúng các API của vai trò nền; danh sách menu bên dưới thu hẹp phạm vi hiển thị.',
                      )
                    : t(
                        'settings.roleAccess.selectHint',
                        'Bỏ chọn module không cần thiết để giao diện đúng với công việc của vai trò này.',
                      )}
              </p>
              {customRole?.description && (
                <p className="mt-1 text-xs text-muted-foreground">
                  {customRole.description}
                </p>
              )}
            </div>
            <div className="flex items-center gap-2">
              {isCustom && (
                <>
                  <Button type="button" variant="outline" size="sm" onClick={openEdit}>
                    <Pencil className="mr-2 h-3.5 w-3.5" />
                    {t('settings.roleAccess.editRole', 'Sửa thông tin')}
                  </Button>
                  <Button
                    type="button"
                    variant="ghost"
                    size="icon"
                    onClick={() => setPendingDelete(selectedRole)}
                    aria-label={t('common.delete', 'Xóa')}
                  >
                    <Trash2 className="h-4 w-4 text-destructive" />
                  </Button>
                </>
              )}
              <Badge variant="secondary">
                {current.size}/{config.modules.length}{' '}
                {t('settings.roleAccess.modules', 'module')}
              </Badge>
            </div>
          </div>
        </CardHeader>
        <CardContent>
          <div className="grid gap-3 sm:grid-cols-2">
            {config.modules.map((module) => {
              const compatible = module.compatible_roles.includes(compatibilityRole);
              const checked = current.has(module.key);
              const disabled =
                selectedRole === 'admin' || module.required || !compatible || saving;
              const label = i18n.language === 'en' ? module.label_en : module.label_vi;
              return (
                <label
                  key={module.key}
                  className={cn(
                    'flex min-h-16 items-start gap-3 rounded-md border p-3 transition-colors',
                    !disabled && 'cursor-pointer hover:bg-accent/60',
                    checked && 'border-primary/40 bg-primary/5',
                    !compatible && 'opacity-55',
                  )}
                >
                  <Checkbox
                    className="mt-0.5"
                    checked={checked}
                    disabled={disabled}
                    onCheckedChange={(value) => toggle(module.key, value === true)}
                    aria-label={`${label} — ${selectedDefinition?.label ?? selectedRole}`}
                  />
                  <span className="min-w-0 flex-1">
                    <span className="flex items-center gap-2 text-sm font-medium">
                      {label}
                      {checked && <Check className="h-3.5 w-3.5 text-primary" />}
                    </span>
                    <code className="mt-1 block truncate text-[11px] text-muted-foreground">
                      {module.route}
                    </code>
                    {!compatible && (
                      <span className="mt-1 block text-[11px] text-muted-foreground">
                        {isCustom
                          ? t(
                              'settings.roleAccess.incompatibleForBase',
                              'Vai trò nền không có API cho module này.',
                            )
                          : t(
                              'settings.roleAccess.assignAnotherRole',
                              'Gán thêm vai trò nghiệp vụ tương thích để sử dụng module này.',
                            )}
                      </span>
                    )}
                    {module.required && selectedRole !== 'admin' && (
                      <span className="mt-1 block text-[11px] text-muted-foreground">
                        {t(
                          'settings.roleAccess.requiredModule',
                          'Module nền tảng bắt buộc để đăng nhập và quản lý tài khoản.',
                        )}
                      </span>
                    )}
                  </span>
                </label>
              );
            })}
          </div>
        </CardContent>
      </Card>

      <div className="flex flex-wrap justify-end gap-2">
        <Button
          type="button"
          variant="outline"
          onClick={resetRole}
          disabled={selectedRole === 'admin' || saving}
        >
          <RotateCcw className="mr-2 h-4 w-4" />
          {t('settings.roleAccess.resetRole', 'Khôi phục vai trò này')}
        </Button>
        <Button type="button" onClick={() => void save()} disabled={!dirty || saving}>
          {saving ? (
            <Loader2 className="mr-2 h-4 w-4 animate-spin" />
          ) : (
            <ShieldCheck className="mr-2 h-4 w-4" />
          )}
          {t('common.save')}
        </Button>
      </div>

      <Dialog open={dialogOpen} onOpenChange={setDialogOpen}>
        <DialogContent className="sm:max-w-lg">
          <DialogHeader>
            <DialogTitle>
              {editingKey
                ? t('settings.roleAccess.editRoleTitle', 'Sửa thông tin vai trò')
                : t('settings.roleAccess.createRoleTitle', 'Tạo vai trò mới')}
            </DialogTitle>
            <DialogDescription>
              {t(
                'settings.roleAccess.roleFormHint',
                'Vai trò mới kế thừa quyền gọi API từ một vai trò nền. Sau khi tạo, tick các menu ở màn hình chính rồi bấm Lưu.',
              )}
            </DialogDescription>
          </DialogHeader>

          <div className="space-y-4">
            <div className="grid gap-4 sm:grid-cols-2">
              <div className="space-y-2">
                <Label htmlFor="role-key">
                  {t('settings.roleAccess.roleKey', 'Mã vai trò')}
                </Label>
                <Input
                  id="role-key"
                  value={identity.key}
                  disabled={editingKey !== null}
                  placeholder="de_1"
                  onChange={(e) => setIdentity((p) => ({ ...p, key: e.target.value }))}
                />
                <p className="text-[11px] text-muted-foreground">
                  {editingKey
                    ? t('settings.roleAccess.keyLocked', 'Mã không đổi được sau khi tạo.')
                    : t(
                        'settings.roleAccess.keyHint',
                        'Chữ thường, số và gạch dưới. Ví dụ: de_1, truc_ca.',
                      )}
                </p>
              </div>
              <div className="space-y-2">
                <Label htmlFor="role-label">
                  {t('settings.roleAccess.roleLabel', 'Tên hiển thị')}
                </Label>
                <Input
                  id="role-label"
                  value={identity.label}
                  placeholder={t('settings.roleAccess.labelPlaceholder', 'DE hạn chế')}
                  onChange={(e) => setIdentity((p) => ({ ...p, label: e.target.value }))}
                />
              </div>
            </div>

            <div className="space-y-2">
              <Label htmlFor="role-base">
                {t('settings.roleAccess.baseRole', 'Vai trò nền')}
              </Label>
              <Select
                value={identity.base_role}
                onValueChange={(v) => setIdentity((p) => ({ ...p, base_role: v }))}
              >
                <SelectTrigger id="role-base">
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  {(config.inheritable_roles ?? []).map((role) => (
                    <SelectItem key={role.key} value={role.key}>
                      {role.label}
                    </SelectItem>
                  ))}
                </SelectContent>
              </Select>
              <p className="text-[11px] text-muted-foreground">
                {t(
                  'settings.roleAccess.baseRoleHint',
                  'Cần vai trò nền vì các API kiểm quyền theo tên vai trò dựng sẵn; không kế thừa thì vai trò mới vào được menu nhưng mọi thao tác trả 403. Không chọn được Administrator.',
                )}
              </p>
            </div>

            <div className="space-y-2">
              <Label htmlFor="role-description">
                {t('settings.roleAccess.roleDescription', 'Mô tả')}
              </Label>
              <Textarea
                id="role-description"
                rows={2}
                value={identity.description}
                onChange={(e) =>
                  setIdentity((p) => ({ ...p, description: e.target.value }))
                }
              />
            </div>
          </div>

          <DialogFooter>
            <Button type="button" variant="outline" onClick={() => setDialogOpen(false)}>
              {t('common.cancel', 'Hủy')}
            </Button>
            <Button
              type="button"
              onClick={() => void submitIdentity()}
              disabled={!canSubmitIdentity || createRole.isPending || updateRole.isPending}
            >
              {(createRole.isPending || updateRole.isPending) && (
                <Loader2 className="mr-2 h-4 w-4 animate-spin" />
              )}
              {t('common.save', 'Lưu')}
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>

      <ConfirmDialog
        open={pendingSwitch !== null}
        onOpenChange={(open) => !open && setPendingSwitch(null)}
        tone="warning"
        title={t('settings.roleAccess.switchUnsavedTitle', 'Bỏ thay đổi chưa lưu?')}
        description={t('settings.roleAccess.switchUnsavedDesc', 'Quyền module của vai trò đang chọn có thay đổi chưa lưu. Chuyển vai trò sẽ bỏ các thay đổi này.')}
        confirmLabel={t('settings.roleAccess.switchDiscard', 'Bỏ thay đổi')}
        onConfirm={() => {
          // Restore the server state, then switch.
          setMatrix(config.matrix);
          setCustomModules(Object.fromEntries((config.custom_roles ?? []).map((r) => [r.key, r.modules])));
          if (pendingSwitch) setSelectedRole(pendingSwitch);
          setPendingSwitch(null);
        }}
      />
      <ConfirmDialog
        open={pendingDelete !== null}
        onOpenChange={(v) => !v && setPendingDelete(null)}
        tone="danger"
        title={t('settings.roleAccess.deleteRoleTitle', 'Xóa vai trò này?')}
        description={t(
          'settings.roleAccess.deleteRoleDescription',
          'Vai trò đang gán cho tài khoản nào thì không xóa được — gỡ gán trước.',
        )}
        confirmLabel={t('common.delete', 'Xóa')}
        onConfirm={confirmDelete}
      />
    </div>
  );
}
