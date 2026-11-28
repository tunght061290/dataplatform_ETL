import { useEffect, useState } from 'react';
import { toastApiError } from '@/lib/apiError';
import { useForm } from 'react-hook-form';
import { zodResolver } from '@hookform/resolvers/zod';
import { z } from 'zod';
import { useTranslation } from 'react-i18next';
import i18n from '@/i18n';
import { toast } from 'sonner';
import { CheckCircle2, ChevronDown, ChevronRight, Eye, EyeOff, Loader2, XCircle, Zap } from 'lucide-react';
import { Button } from '@/components/ui/button';
import { CopyButton } from '@/components/ui/copy-button';
import { Input } from '@/components/ui/input';
import { Textarea } from '@/components/ui/textarea';
import { Checkbox } from '@/components/ui/checkbox';
import { Switch } from '@/components/ui/switch';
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
  FormDescription,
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
  useCreateConnection,
  useTestConnectionById,
  useTestConnectionInline,
  useUpdateConnection,
} from '@/hooks/useConnections';
import { useUpdateCrawlFilter } from '@/hooks/useCatalog';
import { ConnectionTemplateGallery } from './ConnectionTemplates';
import { ConnectionExtraFields } from './ConnectionExtraFields';
import type { UseFormReturn } from 'react-hook-form';
import {
  CONN_ROLES,
  DB_TYPES,
  EMPTY_CRAWL_FILTER,
  TESTABLE_DB_TYPES,
  type Connection,
  type ConnectionTestResult,
  type DbType,
} from '@/types/connection';
import { hasNonAscii, isValidSlug, slugify } from '@/lib/naming';

const DEFAULT_PORTS: Record<DbType, number> = {
  postgresql: 5432,
  mysql: 3306,
  starrocks: 9030,
  singlestore: 3306,
  sqlserver: 1433,
  oracle: 1521,
  mongodb: 27017,
  s3: 443,
  rest_api: 443,
  file: 0,
  snapshot_folder: 22,
};

// [2026-05-22] Localized error messages — Zod default English ("String must
// contain at least 1 character(s)") không phù hợp. Resolved via the i18n
// singleton because the schema is module-scope (built once at the locale
// active on load); covers the common set-language-then-reload flow.
const REQUIRED_MSG = i18n.t('connections.requiredField', {
  defaultValue: 'Bắt buộc nhập trường này',
});

// [081 / 2026-06-10] db_type ∈ {file, rest_api}: host/port/username/password
// có thể trống (BE Pydantic enforce theo `extra.kind`). Field optional ở
// schema layer, validation per-type qua superRefine ở dưới.
const baseSchema = z.object({
  name: z.string().min(1, REQUIRED_MSG).max(100),
  slug: z.string().max(30),
  sink_table_prefix: z.string().max(30),
  db_type: z.enum(DB_TYPES),
  host: z.string().max(255).optional().or(z.literal('')),
  // port=0 cho file (không applicable); zod cần allow.
  port: z.coerce.number().int().min(0).max(65535).optional(),
  database_name: z.string().max(255),
  username: z.string().max(64).optional().or(z.literal('')),
  password: z.string().max(256).optional().or(z.literal('')),
  ssl_enabled: z.boolean(),
  ca_certificate: z.string().max(16_384).optional().or(z.literal('')).refine(
    (v) => !v || v.includes('-----BEGIN CERTIFICATE-----'),
    {
      message: i18n.t('connections.caPemInvalid', {
        defaultValue: 'PEM không hợp lệ — phải bắt đầu bằng -----BEGIN CERTIFICATE-----',
      }),
    },
  ),
  conn_timeout: z.coerce.number().int().min(1).max(300),
  max_pool_size: z.coerce.number().int().min(1).max(100),
  roles: z.array(z.enum(CONN_ROLES)).min(1),
  description: z.string().max(500).optional().or(z.literal('')),
  // [081] Type-specific config; FileExtra | RestApiExtra union ở BE.
  // Validate per-type ở submit handler (KHÔNG superRefine để giữ .extend() cho create mode).
  extra: z.record(z.unknown()).optional(),
});

type FormData = z.infer<typeof baseSchema>;

// File/REST_API defaults — gen sẵn khi user đổi db_type sang file/rest_api.
const FILE_EXTRA_DEFAULT = {
  kind: 'file',
  storage: 'local',
  path: '',
  format: 'csv',
  encoding: 'utf-8',
  delimiter: ',',
  has_header: true,
  quote_char: '"',
  json_root_path: '',
} as const;
const REST_EXTRA_DEFAULT = {
  kind: 'rest_api',
  base_url: '',
  method: 'GET',
  auth_kind: 'none',
  api_key_header: 'X-API-Key',
  extra_headers: {},
  response_path: '',
  // [081 P2] page-number pagination (SeaTunnel pageing). total_pages ≥1 khi bật.
  pagination_kind: 'none',
  page_param: 'page',
  page_size: 100,
  page_size_param: 'size',
  total_pages: 1,
  timeout_seconds: 30,
  verify_ssl: true,
} as const;

const SNAPSHOT_EXTRA_DEFAULT = {
  kind: 'snapshot_folder',
  remote_base_path: 'F:\\FTP\\HRM',
  ssh_fingerprint: '',
} as const;

const IS_HOSTLESS = (dt: string) => dt === 'file' || dt === 'rest_api';

interface Props {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  connection?: Connection | null;
}

export default function ConnectionFormDialog({ open, onOpenChange, connection }: Props) {
  const { t } = useTranslation();
  const isEdit = !!connection;
  const createMut = useCreateConnection();
  const updateMut = useUpdateConnection();
  const testMut = useTestConnectionInline();
  // [P1-1 2026-05-19] After create-success, if inline test was successful, fire
  // test_by_id on the new connection so `last_test_status` persists. Without
  // this, row shows "Untested" until user clicks Zap — confusing & inflates
  // KPI Untested count.
  const testByIdMut = useTestConnectionById();

  const [showPwd, setShowPwd] = useState(false);
  const [testResult, setTestResult] = useState<ConnectionTestResult | null>(null);
  // [C1 2026-05-18] Track whether user manually edited slug — if not, we
  // auto-derive from `name` on every keystroke. Once user touches slug
  // field, stop auto-deriving (preserve their intent).
  const [slugTouched, setSlugTouched] = useState(false);
  const [sinkPrefixTouched, setSinkPrefixTouched] = useState(false);
  // Default ON for a new connection so "connect a source → see it in
  // Catalog" works without a second edit trip. An existing connection
  // hydrates from whatever it had persisted, in the reset-form effect below.
  const [syncToOm, setSyncToOm] = useState(true);
  // [D-127] Oracle only: crawl views too. Off by default — a source can hold
  // thousands of (often INVALID) views.
  const [includeViews, setIncludeViews] = useState(false);
  const updateCrawlFilterMut = useUpdateCrawlFilter();

  const form = useForm<FormData>({
    resolver: zodResolver(
      // Password requirement is type-dependent and enforced in onSubmit.
      baseSchema,
    ),
    defaultValues: {
      name: '',
      slug: '',
      sink_table_prefix: '',
      db_type: 'postgresql',
      host: '',
      port: 5432,
      database_name: '',
      username: '',
      password: '',
      ssl_enabled: false,
      ca_certificate: '',
      conn_timeout: 30,
      max_pool_size: 10,
      roles: ['source'],
      description: '',
      extra: undefined,
    },
  });

  // [P1-5 2026-05-19] Collapsible "SSL nâng cao" — only relevant when
  // ssl_enabled. Default-open in edit mode if existing connection already
  // stores a CA cert (so it's discoverable). Hidden block when ssl=false.
  const [sslAdvancedOpen, setSslAdvancedOpen] = useState(false);
  // Set once "Lưu & Kiểm tra" created the connection in this dialog session.
  // If its test failed the dialog stays open; the next Save must UPDATE that
  // row — it used to create a second connection.
  const [createdId, setCreatedId] = useState<string | null>(null);

  useEffect(() => {
    // [M3-M3 audit round 3] Clear testResult on both open AND close to
    // prevent stale result flash during Dialog exit animation or reopen.
    if (!open) {
      setTestResult(null);
      return;
    }
    if (open) {
      setTestResult(null);
      setShowPwd(false);
      setCreatedId(null);
      // Edit mode: slug already exists → mark touched so we don't auto-derive.
      setSlugTouched(!!connection);
      setSinkPrefixTouched(!!connection);
      form.reset(
        connection
          ? {
              name: connection.name,
              slug: connection.slug,
              sink_table_prefix: connection.sink_table_prefix || connection.slug,
              db_type: connection.db_type,
              host: connection.host ?? '',
              port: connection.port ?? 0,
              database_name: connection.database_name,
              username: connection.username ?? '',
              password: '',
              ssl_enabled: connection.ssl_enabled,
              ca_certificate: connection.ca_certificate ?? '',
              conn_timeout: connection.conn_timeout,
              max_pool_size: connection.max_pool_size,
              roles: connection.roles,
              description: connection.description ?? '',
              extra: connection.extra && Object.keys(connection.extra).length > 0
                ? connection.extra
                : undefined,
            }
          : {
              name: '',
              slug: '',
              sink_table_prefix: '',
              db_type: 'postgresql',
              host: '',
              port: 5432,
              database_name: '',
              username: '',
              password: '',
              ssl_enabled: false,
              ca_certificate: '',
              conn_timeout: 30,
              max_pool_size: 10,
              roles: ['source'],
              description: '',
              extra: undefined,
            },
      );
      // Auto-expand CA cert block if existing connection already has one stored.
      setSslAdvancedOpen(!!connection?.ca_certificate);
      setSyncToOm(connection ? !!connection.crawl_filter?.sync_to_om : true);
      setIncludeViews(!!connection?.crawl_filter?.include_views);
    }
  }, [open, connection, form]);

  // [C1 2026-05-18] Auto-derive slug from name while user hasn't touched
  // slug field. Once they edit slug manually, lock it.
  const nameWatch = form.watch('name');
  useEffect(() => {
    if (isEdit) return;
    if (slugTouched) return;
    const next = slugify(nameWatch || '');
    form.setValue('slug', next === 'c_unnamed' ? '' : next, {
      shouldValidate: false,
    });
    if (!sinkPrefixTouched) {
      form.setValue('sink_table_prefix', next === 'c_unnamed' ? '' : next, {
        shouldValidate: false,
      });
    }
  }, [nameWatch, slugTouched, sinkPrefixTouched, isEdit, form]);

  const slugValue = form.watch('slug');
  const sinkPrefixValue = form.watch('sink_table_prefix');
  // Slug là định danh vận hành duy nhất. Source-only vẫn auto-derive từ name
  // nhưng ẩn khỏi UI để giảm noise; sink_table_prefix bên dưới mới là phần
  // người dùng cần kiểm soát cho naming bảng SS.
  const rolesValue = form.watch('roles') ?? [];
  const slugInvalidForCreate =
    !connection && (!slugValue || !isValidSlug(slugValue) || hasNonAscii(slugValue));
  // An invalid slug must be fixable: when it would block Save, show the field
  // even for source-only connections (it used to stay hidden while Save sat
  // disabled with no explanation).
  const showSlugField = rolesValue.includes('sink') || slugInvalidForCreate;
  const slugHasUnicode = hasNonAscii(slugValue || '');
  const slugFormatOk = !slugValue || isValidSlug(slugValue);
  const slugError = slugHasUnicode
    ? t('connections.slugUnicodeError', 'Slug không được chứa dấu tiếng Việt')
    : !slugFormatOk
      ? t(
          'connections.slugFormatError',
          'Slug không hợp lệ — chỉ a-z, 0-9, _; bắt đầu bằng chữ thường',
        )
      : null;
  const sinkPrefixHasUnicode = hasNonAscii(sinkPrefixValue || '');
  const sinkPrefixFormatOk = !sinkPrefixValue || isValidSlug(sinkPrefixValue);
  const sinkPrefixError = sinkPrefixHasUnicode
    ? t('connections.sinkPrefixUnicodeError', 'Prefix không được chứa dấu tiếng Việt')
    : !sinkPrefixFormatOk
      ? t(
          'connections.sinkPrefixFormatError',
          'Prefix không hợp lệ — chỉ a-z, 0-9, _; bắt đầu bằng chữ thường',
        )
      : null;
  const sinkPrefixLocked = isEdit && (connection?.pipelines_count ?? 0) > 0;

  // [M3-M2 audit round 3] Clear ghost CA cert when SSL toggled off
  const sslEnabled = form.watch('ssl_enabled');
  useEffect(() => {
    if (!sslEnabled) {
      form.setValue('ca_certificate', '', { shouldValidate: false });
    }
  }, [sslEnabled, form]);

  const dbType = form.watch('db_type');
  const isTestable = TESTABLE_DB_TYPES.includes(dbType);

  // [081] Khi user đổi db_type sang file/rest_api, set extra defaults nếu chưa có.
  // Khi chuyển NGƯỢC lại (vd rest_api → mysql), clear extra để không gửi rác lên BE.
  useEffect(() => {
    const currentExtra = form.getValues('extra');
    if (dbType === 'file' && currentExtra?.kind !== 'file') {
      form.setValue('extra', { ...FILE_EXTRA_DEFAULT }, { shouldValidate: false });
    } else if (dbType === 'rest_api' && currentExtra?.kind !== 'rest_api') {
      form.setValue('extra', { ...REST_EXTRA_DEFAULT }, { shouldValidate: false });
    } else if (dbType === 'snapshot_folder' && currentExtra?.kind !== 'snapshot_folder') {
      form.setValue('extra', { ...SNAPSHOT_EXTRA_DEFAULT }, { shouldValidate: false });
      form.setValue('port', 22);
      form.setValue('database_name', '');
      form.setValue('roles', ['source']);
    } else if (!IS_HOSTLESS(dbType) && dbType !== 'snapshot_folder' && currentExtra?.kind) {
      form.setValue('extra', undefined, { shouldValidate: false });
    }
  }, [dbType, form]);

  const onTest = async () => {
    setTestResult(null);
    const pwdInForm = form.getValues('password');
    const useStoredPwd = isEdit && !!connection?.secret_configured && !pwdInForm;
    if (useStoredPwd && form.formState.isDirty) {
      toast.info('Bạn đang có thay đổi chưa lưu. Hãy bấm “Lưu và kiểm tra” để test đúng cấu hình mới.');
      return;
    }
    const v = form.getValues();
    // [081] File/REST_API: validate khác — host/port/username KHÔNG bắt buộc.
    // File không có secret; rest_api có thể auth_kind=none.
    const isHostless = IS_HOSTLESS(v.db_type);
    const isSnapshot = v.db_type === 'snapshot_folder';
    let fields: Parameters<typeof form.trigger>[0];
    if (isHostless) {
      fields = useStoredPwd ? ['db_type'] : ['db_type', 'password'];
    } else if (isSnapshot) {
      fields = useStoredPwd
        ? ['db_type', 'host', 'port', 'username']
        : ['db_type', 'host', 'port', 'username', 'password'];
    } else {
      fields = useStoredPwd
        ? ['db_type', 'host', 'port', 'database_name', 'username']
        : ['db_type', 'host', 'port', 'database_name', 'username', 'password'];
    }
    const ok = await form.trigger(fields);
    if (!ok) return;
    // Manual per-type validation
    if (v.db_type === 'file') {
      const ex = (v.extra ?? {}) as Record<string, unknown>;
      if (!ex.path) {
        toast.error(t('connections.extra.pathRequired', 'Đường dẫn file bắt buộc.'));
        return;
      }
    } else if (v.db_type === 'rest_api') {
      const ex = (v.extra ?? {}) as Record<string, unknown>;
      if (!ex.base_url) {
        toast.error(t('connections.extra.urlRequired', 'Base URL bắt buộc.'));
        return;
      }
      if (ex.auth_kind && ex.auth_kind !== 'none' && !v.password && !useStoredPwd) {
        toast.error(t('connections.passwordRequired'));
        return;
      }
    } else if (v.db_type === 'snapshot_folder') {
      const ex = (v.extra ?? {}) as Record<string, unknown>;
      if (!v.host || !v.port || !v.username || !ex.remote_base_path || !ex.ssh_fingerprint || (!v.password && !useStoredPwd)) {
        toast.error('Cần host, port, tài khoản, mật khẩu, thư mục gốc và SSH fingerprint.');
        return;
      }
    } else if (!isEdit && !pwdInForm) {
      toast.error(t('connections.passwordRequired'));
      return;
    }
    try {
      const res = useStoredPwd
        ? await testByIdMut.mutateAsync(connection!.id)
        : await testMut.mutateAsync({
            db_type: v.db_type,
            host: isHostless ? undefined : v.host,
            port: isHostless ? undefined : v.port,
            database_name: isHostless || isSnapshot ? undefined : v.database_name,
            username: isHostless ? undefined : v.username,
            password: v.password || undefined,
            ssl_enabled: v.ssl_enabled,
            ca_certificate: v.ssl_enabled && v.ca_certificate ? v.ca_certificate : null,
            conn_timeout: Math.min(v.conn_timeout, 60),
            extra: isHostless || isSnapshot ? v.extra : undefined,
          });
      setTestResult(res);
    } catch (e: unknown) {
      toastApiError(e, t('connections.testFailed', 'Test kết nối thất bại'));
    }
  };

  const onSubmit = async (data: FormData) => {
    // [C1 2026-05-18] Hard-block invalid slug on create. Edit mode skips
    // (slug disabled + immutable). Defensive — Submit button is already
    // disabled but a race or programmatic submit could slip through.
    if (!isEdit) {
      if (!isValidSlug(data.slug) || hasNonAscii(data.slug)) {
        toast.error(
          t(
            'connections.slugFormatError',
            'Slug không hợp lệ — chỉ a-z, 0-9, _; bắt đầu bằng chữ thường',
          ),
        );
        return;
      }
    }
    if (
      !isValidSlug(data.sink_table_prefix) ||
      hasNonAscii(data.sink_table_prefix)
    ) {
      toast.error(
        t(
          'connections.sinkPrefixFormatError',
          'Prefix không hợp lệ — chỉ a-z, 0-9, _; bắt đầu bằng chữ thường',
        ),
      );
      return;
    }
    const hostless = IS_HOSTLESS(data.db_type);
    const snapshot = data.db_type === 'snapshot_folder';
    const extra = (data.extra ?? {}) as Record<string, unknown>;
    if (!hostless && !data.password && (!isEdit || !connection?.secret_configured)) {
      toast.error(t('connections.passwordRequired'));
      return;
    }
    if (
      data.db_type === 'rest_api' &&
      extra.auth_kind && extra.auth_kind !== 'none' &&
      !data.password && (!isEdit || !connection?.secret_configured)
    ) {
      toast.error(t('connections.passwordRequired'));
      return;
    }
    if (data.db_type === 'file' && !extra.path) {
      toast.error(t('connections.extra.pathRequired', 'Đường dẫn file bắt buộc.'));
      return;
    }
    if (snapshot && (!data.host || !data.port || !data.username || !extra.remote_base_path || !extra.ssh_fingerprint || (!data.password && (!isEdit || !connection?.secret_configured)))) {
      toast.error('Cần host, port, tài khoản, mật khẩu, thư mục gốc và SSH fingerprint.');
      return;
    }
    try {
      // [P0-3 2026-05-19] db_type intentionally omitted from update payload —
      // BE schema now rejects it; keep FE in lockstep.
      // ca_certificate sent as null when ssl disabled to clear stale value.
      const sslCert = data.ssl_enabled && data.ca_certificate ? data.ca_certificate : null;
      const isHostless = IS_HOSTLESS(data.db_type);
      // [081] File/REST_API: omit host/port/database/user; gửi extra.
      let savedId: string;
      if (isEdit && connection) {
        const payload: Record<string, unknown> = {
          name: data.name,
          sink_table_prefix: data.sink_table_prefix,
          ssl_enabled: data.ssl_enabled,
          ca_certificate: sslCert,
          conn_timeout: data.conn_timeout,
          max_pool_size: data.max_pool_size,
          roles: data.roles,
          description: data.description || null,
        };
        if (!isHostless) {
          payload.host = data.host;
          payload.port = data.port;
          payload.database_name = data.database_name;
          payload.username = data.username;
        }
        if (data.extra) payload.extra = data.extra;
        if (data.password) payload.password = data.password;
        const updated = await updateMut.mutateAsync({ id: connection.id, payload });
        savedId = updated.id;
        // Only when it actually changed, and merged into the existing filter
        // so schema_includes and friends are not wiped.
        const prevSync = !!connection.crawl_filter?.sync_to_om;
        const prevViews = !!connection.crawl_filter?.include_views;
        const views = connection.db_type === 'oracle' && includeViews;
        if (syncToOm !== prevSync || views !== prevViews) {
          await updateCrawlFilterMut.mutateAsync({
            connectionId: connection.id,
            filter: { ...connection.crawl_filter, sync_to_om: syncToOm, include_views: views },
          });
        }
      } else if (createdId) {
        const payload: Record<string, unknown> = {
          name: data.name,
          sink_table_prefix: data.sink_table_prefix,
          ssl_enabled: data.ssl_enabled,
          ca_certificate: sslCert,
          conn_timeout: data.conn_timeout,
          max_pool_size: data.max_pool_size,
          roles: data.roles,
          description: data.description || null,
        };
        if (!isHostless) {
          payload.host = data.host;
          payload.port = data.port;
          payload.database_name = snapshot ? '' : data.database_name;
          payload.username = data.username;
        }
        if (data.extra) payload.extra = data.extra;
        if (data.password) payload.password = data.password;
        const updated = await updateMut.mutateAsync({ id: createdId, payload });
        savedId = updated.id;
      } else {
        const created = await createMut.mutateAsync({
          name: data.name,
          slug: data.slug,
          sink_table_prefix: data.sink_table_prefix,
          db_type: data.db_type,
          // RDBMS-only fields — undefined cho file/rest_api để BE bỏ qua.
          host: isHostless ? undefined : data.host,
          port: isHostless ? undefined : data.port,
          database_name: isHostless || snapshot ? '' : data.database_name,
          username: isHostless ? undefined : data.username,
          password: data.password || undefined,
          ssl_enabled: data.ssl_enabled,
          ca_certificate: sslCert,
          conn_timeout: data.conn_timeout,
          max_pool_size: data.max_pool_size,
          roles: data.roles,
          description: data.description || null,
          extra: data.extra,
        });
        savedId = created.id;
        setCreatedId(created.id);
        // Persist the flag on the freshly-created row. RDBMS sources only —
        // a hostless source has no schema to mirror. Non-fatal: the operator
        // can flip it later from the edit dialog. Only `sync_to_om` is sent;
        // the crawl_filter defaults are applied server-side.
        const views = data.db_type === 'oracle' && includeViews;
        if ((syncToOm || views) && !isHostless && data.roles.includes('source')) {
          updateCrawlFilterMut.mutate({
            connectionId: created.id,
            filter: { ...EMPTY_CRAWL_FILTER, sync_to_om: syncToOm, include_views: views },
          });
        }
      }

      if (isTestable) {
        const checked = await testByIdMut.mutateAsync(savedId);
        setTestResult(checked);
        if (!checked.success) {
          toast.error('Đã lưu nhưng kết nối chưa đạt', {
            description: checked.message,
          });
          // Giữ dialog mở để operator sửa ngay; trạng thái failed đã được BE lưu.
          return;
        }
        toast.success(isEdit ? 'Đã lưu và kiểm tra thành công' : 'Đã tạo và kiểm tra thành công');
      } else {
        toast.success(isEdit ? t('connections.updated') : t('connections.created'));
      }
      onOpenChange(false);
    } catch (e: unknown) {
      toastApiError(
        e,
        isEdit
          ? t('connections.updateFailed', 'Cập nhật kết nối thất bại')
          : t('connections.createFailed', 'Tạo kết nối thất bại'),
      );
    }
  };

  // [C1 2026-05-18] Disable submit if create-mode slug is invalid. Edit
  // bypasses this gate since slug field is read-only.
  const slugBlocksSubmit =
    !isEdit && (!slugValue || !isValidSlug(slugValue) || hasNonAscii(slugValue));
  // Only a field the user can see may block Save: the prefix input exists
  // only for source connections that are not Snapshot SSH.
  const sinkPrefixVisible = rolesValue.includes('source') && dbType !== 'snapshot_folder';
  const sinkPrefixBlocksSubmit =
    sinkPrefixVisible &&
    (!sinkPrefixValue || !isValidSlug(sinkPrefixValue) || hasNonAscii(sinkPrefixValue));

  const submitting = createMut.isPending || updateMut.isPending || testByIdMut.isPending;

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent dismissOnOutsideClick={false} className="sm:max-w-2xl max-h-[90vh] overflow-y-auto">
        <DialogHeader>
          <DialogTitle>
            {isEdit ? t('connections.editTitle') : t('connections.createTitle')}
          </DialogTitle>
          <DialogDescription>
            {isEdit ? t('connections.editDesc') : t('connections.createDesc')}
          </DialogDescription>
        </DialogHeader>

        <Form {...form}>
          <form onSubmit={form.handleSubmit(onSubmit)} className="space-y-3">
            {/* UX_EVALUATION fix #3 — sticky test result at top of form so the
                user doesn't need to scroll back down after clicking Test. The
                duplicate block at the bottom is removed below. */}
            {testResult && (
              <div
                className={`sticky top-0 z-10 -mx-1 mb-2 rounded-md border px-3 py-2 text-sm flex items-start gap-2 backdrop-blur ${
                  testResult.success
                    ? 'border-success/40 bg-success/10 text-success'
                    : 'border-destructive/40 bg-destructive/10 text-destructive'
                }`}
              >
                {testResult.success ? (
                  <CheckCircle2 className="h-4 w-4 mt-0.5" />
                ) : (
                  <XCircle className="h-4 w-4 mt-0.5" />
                )}
                <div className="flex-1">
                  <div className="font-medium">
                    {testResult.success ? t('connections.testOk') : t('connections.testFailed')}
                  </div>
                  <div className="text-xs mt-0.5 break-all">
                    {testResult.message}
                    {testResult.success && testResult.latency_ms != null && (
                      <span className="ml-1">· {testResult.latency_ms}ms</span>
                    )}
                  </div>
                  {testResult.success && form.formState.isDirty && (
                    <div className="mt-1 text-xs font-medium">
                      Đây là kết quả test thử; thay đổi trên form chưa được lưu.
                    </div>
                  )}
                </div>
              </div>
            )}
            {/* C4 — Template gallery (create mode only). Edit keeps the form
                clean since db_type rarely changes once provisioned. */}
            {!isEdit && (
              <ConnectionTemplateGallery
                selectedDbType={dbType}
                onSelect={(tpl) => {
                  form.setValue('db_type', tpl.db_type, { shouldValidate: true });
                  if (tpl.port > 0) form.setValue('port', tpl.port);
                  // Only override roles if user hasn't already customised — the
                  // initial default is `['source']`, so apply template roles
                  // unconditionally on first pick (it's a fresh form).
                  form.setValue('roles', tpl.roles);
                }}
              />
            )}

            <div className="grid grid-cols-1 md:grid-cols-2 gap-3">
              <FormField
                control={form.control}
                name="name"
                render={({ field }) => (
                  <FormItem>
                    <FormLabel>
                      {t('connections.nameDisplay', 'Display name')}
                    </FormLabel>
                    <FormControl>
                      <Input
                        {...field}
                        placeholder={t('connections.namePlaceholder', 'Kế toán PROD')}
                        autoComplete="off"
                      />
                    </FormControl>
                    <FormMessage />
                  </FormItem>
                )}
              />

              <FormField
                control={form.control}
                name="db_type"
                render={({ field }) => (
                  <FormItem>
                    <FormLabel>
                      {dbType === 'snapshot_folder' ? 'Loại kết nối' : t('connections.dbType')}
                    </FormLabel>
                    {/* [P0-3 2026-05-19] db_type immutable in edit mode —
                        SeaTunnel codegen + partition mapping + collision check
                        all depend on it. BE schema also rejects mutation. */}
                    <Select
                      value={field.value}
                      onValueChange={(v) => {
                        field.onChange(v);
                        const next = DEFAULT_PORTS[v as DbType];
                        if (next > 0) form.setValue('port', next);
                      }}
                      disabled={isEdit}
                    >
                      <FormControl>
                        <SelectTrigger>
                          <SelectValue />
                        </SelectTrigger>
                      </FormControl>
                      <SelectContent>
                        {DB_TYPES.map((dbt) => (
                          <SelectItem key={dbt} value={dbt}>
                            {dbt === 'snapshot_folder' ? 'Snapshot SSH' : dbt}
                          </SelectItem>
                        ))}
                      </SelectContent>
                    </Select>
                    {isEdit && (
                      <FormDescription className="text-xs">
                        {t(
                          'connections.dbTypeImmutableHint',
                          dbType === 'snapshot_folder'
                            ? 'Loại kết nối bất biến sau khi tạo.'
                            : 'Loại DB bất biến sau khi tạo (ảnh hưởng SeaTunnel codegen).',
                        )}
                      </FormDescription>
                    )}
                    <FormMessage />
                  </FormItem>
                )}
              />
            </div>

            {/* [C1 2026-05-18] Slug — operational key, immutable in edit mode.
                [P1-7 2026-05-19] In edit mode render as code chip + Copy button
                instead of disabled Input — disabled Input looks like an empty
                editable field and confuses users.
                Chỉ hiển thị lúc tạo nếu roles có 'sink'; source-only được
                auto-derive. Trong edit mode luôn hiển thị để tra cứu. */}
            {(showSlugField || (isEdit && dbType !== 'snapshot_folder')) && (
            <FormField
              control={form.control}
              name="slug"
              render={({ field }) => (
                <FormItem>
                  <FormLabel>
                    {t('connections.slugLabel', 'Slug (technical key)')}
                  </FormLabel>
                  {isEdit ? (
                    <div className="flex items-center gap-2">
                      <code className="inline-block font-mono text-sm bg-muted px-2 py-1 rounded border">
                        {field.value || '—'}
                      </code>
                      {field.value && (
                        <CopyButton
                          value={field.value}
                          label={t('common.copy', 'Copy')}
                        />
                      )}
                    </div>
                  ) : (
                    <FormControl>
                      <Input
                        {...field}
                        placeholder="ke_toan_prod"
                        autoComplete="off"
                        onChange={(e) => {
                          setSlugTouched(true);
                          field.onChange(e.target.value);
                        }}
                        aria-invalid={!!slugError}
                      />
                    </FormControl>
                  )}
                  <FormDescription className="text-xs">
                    {isEdit
                      ? t(
                          'connections.slugImmutableHint',
                          'Slug bất biến sau khi tạo — không đổi được.',
                        )
                      : t(
                          'connections.slugHelpText',
                          'Định danh kỹ thuật duy nhất cho connector/topic. Không dùng làm prefix bảng SS.',
                        )}
                  </FormDescription>
                  {slugError && (
                    <p className="text-xs text-destructive mt-1">{slugError}</p>
                  )}
                  {!isEdit && slugValue && slugFormatOk && !slugHasUnicode && (
                    <p className="text-[11px] text-muted-foreground mt-1">
                      {t(
                        'connections.slugPreview',
                        'Định danh vận hành:',
                      )}{' '}
                      <code className="font-mono">
                        {slugValue}
                      </code>
                    </p>
                  )}
                  <FormMessage />
                </FormItem>
              )}
            />
            )}

            {rolesValue.includes('source') && dbType !== 'snapshot_folder' && (
              <FormField
                control={form.control}
                name="sink_table_prefix"
                render={({ field }) => (
                  <FormItem>
                    <FormLabel>
                      {t('connections.sinkPrefixLabel', 'Prefix tên bảng SS')}
                    </FormLabel>
                    {sinkPrefixLocked ? (
                      <div className="flex items-center gap-2">
                        <code className="inline-block font-mono text-sm uppercase bg-muted px-2 py-1 rounded border">
                          {field.value || '—'}
                        </code>
                        {field.value && (
                          <CopyButton
                            value={field.value}
                            label={t('common.copy', 'Copy')}
                          />
                        )}
                      </div>
                    ) : (
                      <FormControl>
                        <Input
                          {...field}
                          placeholder="tts"
                          autoComplete="off"
                          onChange={(e) => {
                            setSinkPrefixTouched(true);
                            field.onChange(e.target.value);
                          }}
                          aria-invalid={!!sinkPrefixError}
                        />
                      </FormControl>
                    )}
                    <FormDescription className="text-xs">
                      {sinkPrefixLocked
                        ? t(
                            'connections.sinkPrefixImmutableHint',
                            'Không thể đổi vì connection đã có pipeline.',
                          )
                        : t(
                            'connections.sinkPrefixHelpText',
                            'Có thể dùng chung cho nhiều connection cùng hệ thống. Slug vẫn dùng để phân biệt vận hành.',
                          )}
                    </FormDescription>
                    {sinkPrefixError && (
                      <p className="text-xs text-destructive mt-1">{sinkPrefixError}</p>
                    )}
                    {sinkPrefixValue && sinkPrefixFormatOk && !sinkPrefixHasUnicode && (
                      <p className="text-[11px] text-muted-foreground mt-1">
                        {t('connections.sinkPrefixPreview', 'Bảng SS sẽ có dạng:')}{' '}
                        <code className="font-mono uppercase">
                          {sinkPrefixValue}_&lt;schema&gt;_&lt;table&gt;
                        </code>
                      </p>
                    )}
                    <p className="text-[11px] text-amber-600 dark:text-amber-400">
                      {t(
                        'connections.sinkPrefixCollisionHint',
                        'Nếu hai nguồn có cùng schema và tên bảng, hệ thống sẽ chặn pipeline thứ hai để tránh ghi đè.',
                      )}
                    </p>
                    <FormMessage />
                  </FormItem>
                )}
              />
            )}

            {!isTestable && (
              <p className="rounded-md border border-warning/40 bg-warning/10 px-3 py-2 text-xs text-warning">
                {t('connections.driverNotTestable', { db_type: dbType })}
              </p>
            )}

            {/* [081] File/REST_API: ẩn host/port/database/user — KHÔNG áp dụng.
                Render khối extra-config riêng. Password vẫn dùng cho rest_api
                token (auth_kind != none) → giữ visible bên dưới. */}
            {IS_HOSTLESS(dbType) ? (
              <ConnectionExtraFields
                form={form as unknown as UseFormReturn<Record<string, unknown>>}
                dbType={dbType}
              />
            ) : (
              <>
                <div className="grid grid-cols-1 md:grid-cols-3 gap-3">
                  <FormField
                    control={form.control}
                    name="host"
                    render={({ field }) => (
                      <FormItem className="md:col-span-2">
                        <FormLabel>{t('connections.host')}</FormLabel>
                        <FormControl>
                          <Input {...field} placeholder={dbType === 'snapshot_folder' ? 'fileserver.internal' : 'db.internal'} />
                        </FormControl>
                        <FormMessage />
                      </FormItem>
                    )}
                  />
                  <FormField
                    control={form.control}
                    name="port"
                    render={({ field }) => (
                      <FormItem>
                        <FormLabel>{t('connections.port')}</FormLabel>
                        <FormControl>
                          <Input {...field} type="number" min={1} max={65535} />
                        </FormControl>
                        <FormMessage />
                      </FormItem>
                    )}
                  />
                </div>

                <div className="grid grid-cols-1 md:grid-cols-2 gap-3">
                  {dbType !== 'snapshot_folder' && (
                  <FormField
                    control={form.control}
                    name="database_name"
                    render={({ field }) => (
                      <FormItem>
                        <FormLabel>
                          {t('connections.database')}{' '}
                          <span className="text-xs text-muted-foreground font-normal">
                            ({t('common.optional', 'tùy chọn')})
                          </span>
                        </FormLabel>
                        <FormControl>
                          <Input
                            {...field}
                            placeholder={t(
                              'connections.databasePlaceholder',
                              'tùy chọn — Oracle service_name / SS database / PG database',
                            )}
                          />
                        </FormControl>
                        <FormMessage />
                      </FormItem>
                    )}
                  />
                  )}
                  <FormField
                    control={form.control}
                    name="username"
                    render={({ field }) => (
                      <FormItem>
                        <FormLabel>{t('connections.username')}</FormLabel>
                        <FormControl>
                          <Input {...field} autoComplete="off" />
                        </FormControl>
                        <FormMessage />
                      </FormItem>
                    )}
                  />
                </div>
              </>
            )}

            {dbType === 'snapshot_folder' && (
              <ConnectionExtraFields
                form={form as unknown as UseFormReturn<Record<string, unknown>>}
                dbType={dbType}
              />
            )}

            {dbType !== 'file' && (
            <FormField
              control={form.control}
              name="password"
              render={({ field }) => (
                <FormItem>
                  <FormLabel>
                    {t('connections.password')}
                    {isEdit && connection?.secret_configured && (
                      <span className="ml-2 text-xs text-muted-foreground">
                        {t('connections.passwordEditHint')}
                      </span>
                    )}
                    {isEdit && !connection?.secret_configured && (
                      <span className="ml-2 text-xs font-normal text-destructive">
                        {t('connections.passwordRequiredNotSaved', '(bắt buộc — chưa lưu mật khẩu)')}
                      </span>
                    )}
                  </FormLabel>
                  <FormControl>
                    <div className="relative">
                      <Input
                        {...field}
                        type={showPwd ? 'text' : 'password'}
                        autoComplete="new-password"
                        // [M3-M4 audit round 3] Explicit label hint instead of ambiguous dots
                        placeholder={isEdit && connection?.secret_configured
                          ? t('connections.passwordKeepHint', 'Để trống = giữ mật khẩu hiện tại')
                          : dbType === 'snapshot_folder'
                            ? t('connections.passwordPlaceholderSsh', 'Nhập mật khẩu SSH')
                            : t('connections.passwordPlaceholder', 'Nhập mật khẩu')}
                      />
                      <button
                        type="button"
                        className="absolute right-2 top-1/2 -translate-y-1/2 text-muted-foreground"
                        onClick={() => setShowPwd((s) => !s)}
                        aria-label={
                          showPwd ? t('auth.hidePassword') : t('auth.showPassword')
                        }
                      >
                        {showPwd ? <EyeOff className="h-4 w-4" /> : <Eye className="h-4 w-4" />}
                      </button>
                    </div>
                  </FormControl>
                  <FormMessage />
                </FormItem>
              )}
            />
            )}

            {dbType !== 'snapshot_folder' && (
            <div className="grid grid-cols-1 md:grid-cols-3 gap-3">
              <FormField
                control={form.control}
                name="conn_timeout"
                render={({ field }) => (
                  <FormItem>
                    <FormLabel>{t('connections.timeout')}</FormLabel>
                    <FormControl>
                      <Input {...field} type="number" min={1} max={300} />
                    </FormControl>
                    <FormDescription className="text-xs">
                      {t(
                        'connections.timeoutTestCapHint',
                        'Khi bấm Test, tối đa 10s (chống DoS). Pipeline khi chạy thật áp dụng đầy đủ giá trị này.',
                      )}
                    </FormDescription>
                    <FormMessage />
                  </FormItem>
                )}
              />
              <FormField
                control={form.control}
                name="max_pool_size"
                render={({ field }) => (
                  <FormItem>
                    <FormLabel>{t('connections.poolSize')}</FormLabel>
                    <FormControl>
                      <Input {...field} type="number" min={1} max={100} />
                    </FormControl>
                    <FormMessage />
                  </FormItem>
                )}
              />
              <FormField
                control={form.control}
                name="ssl_enabled"
                render={({ field }) => (
                  <FormItem className="flex flex-col">
                    <FormLabel>{t('connections.ssl')}</FormLabel>
                    <div className="flex items-center gap-2 pt-2">
                      <Switch checked={field.value} onCheckedChange={field.onChange} />
                      <span className="text-sm text-muted-foreground">
                        {field.value ? t('common.yes') : t('common.no')}
                      </span>
                    </div>
                  </FormItem>
                )}
              />
            </div>
            )}

            {/* [P1-5 2026-05-19] SSL advanced — CA certificate textarea.
                Hidden when SSL off; collapsible when on so default case stays
                clean for the 90% who don't ship a custom CA. */}
            {dbType !== 'snapshot_folder' && form.watch('ssl_enabled') && (
              <div className="rounded-md border bg-muted/20">
                <button
                  type="button"
                  className="flex w-full items-center gap-2 px-3 py-2 text-left text-xs font-medium text-muted-foreground hover:bg-muted/40"
                  onClick={() => setSslAdvancedOpen((o) => !o)}
                  aria-expanded={sslAdvancedOpen}
                >
                  {sslAdvancedOpen ? (
                    <ChevronDown className="h-3.5 w-3.5" />
                  ) : (
                    <ChevronRight className="h-3.5 w-3.5" />
                  )}
                  <span className="uppercase tracking-wide">
                    {t('connections.sslAdvanced', 'SSL nâng cao')}
                  </span>
                </button>
                {sslAdvancedOpen && (
                  <div className="px-3 pb-3">
                    {/* [M3-M1 audit round 3] Use onBlur sync instead of controlled
                        field — 16KB cert textarea re-renders every keystroke via
                        form.watch, causing jank. Uncontrolled + onBlur = smooth. */}
                    <FormField
                      control={form.control}
                      name="ca_certificate"
                      render={({ field }) => (
                        <FormItem>
                          <FormLabel>
                            {t('connections.caCertificate', 'CA certificate (PEM)')}
                          </FormLabel>
                          <FormControl>
                            <Textarea
                              defaultValue={field.value}
                              onBlur={(e) => field.onChange(e.target.value)}
                              rows={6}
                              placeholder="-----BEGIN CERTIFICATE-----&#10;...&#10;-----END CERTIFICATE-----"
                              className="font-mono text-xs"
                            />
                          </FormControl>
                          <FormDescription className="text-xs">
                            {t(
                              'connections.caCertificateHint',
                              'Dán nội dung CA cert (PEM) khi dùng self-signed cert nội bộ.',
                            )}
                          </FormDescription>
                          <FormMessage />
                        </FormItem>
                      )}
                    />
                  </div>
                )}
              </div>
            )}

            {dbType !== 'snapshot_folder' && (
            <FormField
              control={form.control}
              name="roles"
              render={({ field }) => (
                <FormItem>
                  <FormLabel>{t('connections.role')}</FormLabel>
                  <div className="flex flex-wrap gap-3 pt-1">
                    {CONN_ROLES.map((r) => {
                      const checked = field.value?.includes(r);
                      return (
                        <label
                          key={r}
                          className="flex items-center gap-2 text-sm cursor-pointer"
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
                          <span className="uppercase">{r}</span>
                        </label>
                      );
                    })}
                  </div>
                  <FormMessage />
                </FormItem>
              )}
            />
            )}

            {/* Shown on create AND edit for RDBMS sources. It used to be
                edit-only, which left operators asking why a connection they
                just created never appeared in Catalog. Hostless sources
                (file / REST API) have no schema to mirror. */}
            {!IS_HOSTLESS(dbType) && rolesValue.includes('source') && (
              <div className="rounded-md border bg-muted/30 p-3">
                <label className="flex items-start gap-2 text-sm cursor-pointer">
                  <Checkbox
                    checked={syncToOm}
                    onCheckedChange={(v) => setSyncToOm(v === true)}
                    data-testid="sync-to-om-toggle"
                  />
                  <span className="flex-1">
                    <span className="font-medium">
                      {t('connections.syncToOm', 'Đồng bộ metadata sang Catalog')}
                    </span>
                    <span className="block text-xs text-muted-foreground mt-1">
                      {t(
                        'connections.syncToOmHint',
                        'Sau mỗi lần crawl thành công, đẩy schema/bảng/cột lên Catalog để tra cứu. Bảng nguồn hiển thị nhãn "Nguồn đọc" — chỉnh sửa cấu trúc phải làm ở hệ thống nguồn.',
                      )}
                    </span>
                  </span>
                </label>
              </div>
            )}

            {dbType === 'oracle' && rolesValue.includes('source') && (
              <div className="rounded-md border bg-muted/30 p-3">
                <label className="flex items-start gap-2 text-sm cursor-pointer">
                  <Checkbox
                    checked={includeViews}
                    onCheckedChange={(v) => setIncludeViews(v === true)}
                    data-testid="include-views-toggle"
                  />
                  <span className="flex-1">
                    <span className="font-medium">{t('catalog.filter.include_views')}</span>
                    <span className="block text-xs text-muted-foreground mt-1">
                      {t('catalog.filter.include_views_hint')}
                    </span>
                  </span>
                </label>
              </div>
            )}

            <FormField
              control={form.control}
              name="description"
              render={({ field }) => (
                <FormItem>
                  <FormLabel>{t('connections.description')}</FormLabel>
                  <FormControl>
                    <Input {...field} maxLength={500} />
                  </FormControl>
                  <FormMessage />
                </FormItem>
              )}
            />

            {/* CatalogStatusWidget removed 2026-05-18 — source-table cache
                refresh chỉ cần ở Pipeline Wizard Step 0 (nơi user pick bảng
                nguồn). Connection edit dialog không phải nơi nghiệp vụ phải
                refresh metadata; giữ ở đây gây nhầm với "refresh OM catalog"
                + pending-forever spinner khi Dagster chưa sẵn sàng. */}

            {/* Pinned: on a long form the Save/Test buttons scrolled out of
                view with no hint that more content was below. */}
            <DialogFooter className="sticky bottom-0 z-10 -mx-6 -mb-6 mt-2 gap-2 border-t bg-background px-6 py-3 sm:gap-2">
              <Button
                type="button"
                variant="outline"
                onClick={onTest}
                disabled={testMut.isPending || testByIdMut.isPending || submitting}
              >
                {testMut.isPending || testByIdMut.isPending ? (
                  <Loader2 className="mr-2 h-4 w-4 animate-spin" />
                ) : (
                  <Zap className="mr-2 h-4 w-4" />
                )}
                {t('connections.test')}
              </Button>
              <div className="flex-1" />
              <Button type="button" variant="ghost" onClick={() => onOpenChange(false)}>
                {t('common.cancel')}
              </Button>
              <Button
                type="submit"
                disabled={submitting || slugBlocksSubmit || sinkPrefixBlocksSubmit}
              >
                {submitting && <Loader2 className="mr-2 h-4 w-4 animate-spin" />}
                {isTestable ? 'Lưu và kiểm tra' : t('common.save')}
              </Button>
            </DialogFooter>
          </form>
        </Form>
      </DialogContent>
    </Dialog>
  );
}
