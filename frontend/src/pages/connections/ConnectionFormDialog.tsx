import { useEffect, useMemo, useRef, useState, type ReactNode } from 'react';
import { useForm } from 'react-hook-form';
import { zodResolver } from '@hookform/resolvers/zod';
import { z } from 'zod';
import { toast } from 'sonner';
import {
  CheckCircle2,
  ChevronDown,
  Eye,
  EyeOff,
  Info,
  Loader2,
  Lock,
  XCircle,
  Zap,
} from 'lucide-react';
import { toastApiError } from '@/lib/apiError';
import { Button } from '@/components/ui/button';
import { CopyButton } from '@/components/ui/copy-button';
import { Input } from '@/components/ui/input';
import { Textarea } from '@/components/ui/textarea';
import { Switch } from '@/components/ui/switch';
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';
import {
  useCreateConnection,
  useTestConnectionById,
  useTestConnectionInline,
  useUpdateConnection,
} from '@/hooks/useConnections';
import { useUpdateCrawlFilter } from '@/hooks/useCatalog';
import {
  DB_TYPES,
  EMPTY_CRAWL_FILTER,
  type Connection,
  type ConnectionTestResult,
  type DbType,
} from '@/types/connection';
import { hasNonAscii, isValidSlug, slugify } from '@/lib/naming';
import { cn } from '@/lib/utils';
import {
  Field,
  FileFields,
  REST_AUTH_OPTIONS,
  RestEndpointFields,
  Segmented,
  SnapshotFields,
  restSecretLabel,
} from './ConnectionExtraFields';
import {
  MODE_LABEL,
  SOURCE_TYPES,
  sourceLabel,
  sourceSpec,
  type SourceKind,
  type SourceTypeSpec,
} from './sourceTypes';

const schema = z.object({
  name: z.string().max(100),
  slug: z.string().max(30),
  sink_table_prefix: z.string().max(30),
  db_type: z.enum(DB_TYPES),
  host: z.string().max(255),
  port: z.coerce.number().int().min(0).max(65535),
  database_name: z.string().max(255),
  username: z.string().max(64),
  password: z.string().max(256),
  ssl_enabled: z.boolean(),
  ca_certificate: z.string().max(16_384),
  conn_timeout: z.coerce.number().int().min(1).max(300),
  max_pool_size: z.coerce.number().int().min(1).max(100),
  description: z.string().max(500),
  extra: z.record(z.unknown()).optional(),
});
type FormData = z.infer<typeof schema>;
type Extra = Record<string, unknown>;

const FILE_EXTRA_DEFAULT: Extra = {
  kind: 'file', storage: 'local', path: '', format: 'csv', encoding: 'utf-8',
  delimiter: ',', has_header: true, quote_char: '"', json_root_path: '',
};
const REST_EXTRA_DEFAULT: Extra = {
  kind: 'rest_api', base_url: '', method: 'GET', auth_kind: 'none', api_key_header: 'X-API-Key',
  extra_headers: {}, response_path: '', pagination_kind: 'none', page_param: 'page', page_size: 100,
  page_size_param: 'size', total_pages: 0, timeout_seconds: 30, verify_ssl: true,
};
const SNAPSHOT_EXTRA_DEFAULT: Extra = { kind: 'snapshot_folder', remote_base_path: '', ssh_fingerprint: '' };

function extraDefaults(kind: SourceKind): Extra | undefined {
  if (kind === 'file') return { ...FILE_EXTRA_DEFAULT };
  if (kind === 'rest_api') return { ...REST_EXTRA_DEFAULT };
  if (kind === 'snapshot') return { ...SNAPSHOT_EXTRA_DEFAULT };
  return undefined;
}

// Kết nối cũ thuộc loại không còn tạo mới (starrocks, singlestore…) vẫn sửa
// được tên/ghi chú/thông tin máy chủ — dùng nhãn chung.
function fallbackSpec(dbType: DbType): SourceTypeSpec {
  return {
    ...SOURCE_TYPES[1],
    dbType,
    label: sourceLabel(dbType),
    tagline: 'Loại kết nối cũ — không còn hỗ trợ tạo pipeline mới',
    databaseLabel: 'Database',
    databasePlaceholder: '',
    databaseHint: undefined,
    databaseRequired: false,
    prerequisites: [],
    modes: [],
    preview: undefined,
  };
}

const EMPTY: FormData = {
  name: '', slug: '', sink_table_prefix: '', db_type: 'oracle', host: '', port: 1521,
  database_name: '', username: '', password: '', ssl_enabled: false, ca_certificate: '',
  conn_timeout: 30, max_pool_size: 10, description: '', extra: undefined,
};

const SSH_FP_RE = /^SHA256:[A-Za-z0-9+/]+={0,2}$/;

interface Props {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  connection?: Connection | null;
}

export default function ConnectionFormDialog({ open, onOpenChange, connection }: Props) {
  const isEdit = !!connection;
  const createMut = useCreateConnection();
  const updateMut = useUpdateConnection();
  const testInlineMut = useTestConnectionInline();
  const testByIdMut = useTestConnectionById();
  const updateCrawlFilterMut = useUpdateCrawlFilter();

  const [showPwd, setShowPwd] = useState(false);
  const [testResult, setTestResult] = useState<ConnectionTestResult | null>(null);
  const [testedDirty, setTestedDirty] = useState(false);
  const [slugTouched, setSlugTouched] = useState(false);
  const [prefixTouched, setPrefixTouched] = useState(false);
  const [advancedOpen, setAdvancedOpen] = useState(false);
  const [extraErrors, setExtraErrors] = useState<Record<string, string | undefined>>({});
  const [includeViews, setIncludeViews] = useState(false);
  const [schemaScope, setSchemaScope] = useState('');
  // Set once "Lưu và kiểm tra" created the row in this dialog session: if the
  // test then failed the dialog stays open, and the next save must UPDATE that
  // row instead of creating a second one.
  const [createdId, setCreatedId] = useState<string | null>(null);
  const bodyRef = useRef<HTMLDivElement>(null);

  const form = useForm<FormData>({ resolver: zodResolver(schema), defaultValues: EMPTY });

  useEffect(() => {
    setTestResult(null);
    if (!open) return;
    setShowPwd(false);
    setCreatedId(null);
    setExtraErrors({});
    setSlugTouched(!!connection);
    setPrefixTouched(!!connection);
    setIncludeViews(!!connection?.crawl_filter?.include_views);
    setSchemaScope((connection?.crawl_filter?.schema_includes ?? []).join(', '));
    setAdvancedOpen(false);
    form.reset(
      connection
        ? {
            name: connection.name,
            slug: connection.slug,
            sink_table_prefix: connection.sink_table_prefix || connection.slug,
            db_type: connection.db_type,
            host: connection.host ?? '',
            port: connection.port ?? 0,
            database_name: connection.database_name ?? '',
            username: connection.username ?? '',
            password: '',
            ssl_enabled: connection.ssl_enabled,
            ca_certificate: connection.ca_certificate ?? '',
            conn_timeout: connection.conn_timeout,
            max_pool_size: connection.max_pool_size,
            description: connection.description ?? '',
            extra: connection.extra && Object.keys(connection.extra).length > 0 ? connection.extra : undefined,
          }
        : EMPTY,
    );
  }, [open, connection, form]);

  const values = form.watch();
  const dbType = values.db_type;
  const spec = sourceSpec(dbType) ?? fallbackSpec(dbType);
  const kind = spec.kind;
  const extra = (values.extra ?? {}) as Extra;
  const secretStored = isEdit && !!connection?.secret_configured;
  const authKind = String(extra.auth_kind ?? 'none');
  const needsSecret = kind === 'database' || kind === 'snapshot' || (kind === 'rest_api' && authKind !== 'none');
  const showPrefix = kind !== 'snapshot';
  const prefixLocked = isEdit && (connection?.pipelines_count ?? 0) > 0;

  // Slug + tiền tố tự sinh từ tên cho tới khi người dùng tự sửa.
  useEffect(() => {
    if (isEdit) return;
    const next = slugify(values.name || '');
    const derived = next === 'c_unnamed' ? '' : next;
    if (!slugTouched) form.setValue('slug', derived);
    if (!prefixTouched) form.setValue('sink_table_prefix', derived);
  }, [values.name, slugTouched, prefixTouched, isEdit, form]);

  const selectType = (s: SourceTypeSpec) => {
    if (s.dbType === dbType) return;
    form.setValue('db_type', s.dbType);
    form.setValue('port', s.defaultPort);
    form.setValue('extra', extraDefaults(s.kind));
    form.setValue('database_name', '');
    form.clearErrors();
    setExtraErrors({});
    setTestResult(null);
    bodyRef.current?.scrollTo({ top: 0 });
  };

  const setExtra = (patch: Extra) => {
    form.setValue('extra', { ...extra, ...patch }, { shouldDirty: true });
    setExtraErrors((prev) => {
      const next = { ...prev };
      Object.keys(patch).forEach((k) => delete next[k]);
      return next;
    });
  };

  const slugError = !values.slug
    ? 'Cần mã kỹ thuật'
    : hasNonAscii(values.slug)
      ? 'Không dùng dấu tiếng Việt'
      : !isValidSlug(values.slug)
        ? 'Chỉ a-z, 0-9, _; bắt đầu bằng chữ thường; 2–30 ký tự'
        : null;
  const prefixError = !showPrefix
    ? null
    : !values.sink_table_prefix
      ? 'Cần tiền tố tên bảng'
      : hasNonAscii(values.sink_table_prefix)
        ? 'Không dùng dấu tiếng Việt'
        : !isValidSlug(values.sink_table_prefix)
          ? 'Chỉ a-z, 0-9, _; bắt đầu bằng chữ thường; 2–30 ký tự'
          : null;

  /** Kiểm tra theo từng loại; gắn lỗi vào đúng ô và cuộn tới ô đầu tiên. */
  const validate = (full: boolean): boolean => {
    form.clearErrors();
    const v = form.getValues();
    const ex = (v.extra ?? {}) as Extra;
    const fieldErr: [keyof FormData, string][] = [];
    const exErr: Record<string, string> = {};
    if (kind === 'database' || kind === 'snapshot') {
      if (!v.host.trim()) fieldErr.push(['host', 'Cần địa chỉ máy chủ']);
      if (!v.port || v.port < 1) fieldErr.push(['port', 'Cổng 1–65535']);
      if (kind === 'database' && spec.databaseRequired && !v.database_name.trim()) {
        fieldErr.push(['database_name', `Cần ${spec.databaseLabel ?? 'database'}`]);
      }
      if (!v.username.trim()) fieldErr.push(['username', 'Cần tài khoản']);
    }
    if (needsSecret && !v.password && !secretStored) {
      fieldErr.push(['password', kind === 'rest_api' ? 'Cần thông tin xác thực' : 'Cần mật khẩu']);
    }
    if (kind === 'file' && !String(ex.path ?? '').trim()) exErr.path = 'Cần đường dẫn tệp hoặc thư mục';
    if (kind === 'rest_api') {
      const url = String(ex.base_url ?? '').trim();
      if (!url) exErr.base_url = 'Cần URL endpoint';
      else if (!/^https?:\/\/[^\s/]+/i.test(url)) exErr.base_url = 'URL phải bắt đầu bằng http:// hoặc https://';
    }
    if (kind === 'snapshot') {
      if (!String(ex.remote_base_path ?? '').trim()) exErr.remote_base_path = 'Cần thư mục gốc';
      const fp = String(ex.ssh_fingerprint ?? '');
      if (!fp) exErr.ssh_fingerprint = 'Cần SSH fingerprint';
      else if (!SSH_FP_RE.test(fp)) exErr.ssh_fingerprint = 'Dạng SHA256:… (kết quả của ssh-keygen -lf)';
    }
    if (full) {
      if (!v.name.trim()) fieldErr.push(['name', 'Cần tên hiển thị']);
      if (!isEdit && slugError) {
        setAdvancedOpen(true);
        fieldErr.push(['slug', slugError]);
      }
      if (prefixError && !prefixLocked) fieldErr.push(['sink_table_prefix', prefixError]);
    }
    fieldErr.forEach(([name, message]) => form.setError(name, { message }));
    setExtraErrors(exErr);
    const EXTRA_INPUT_ID: Record<string, string> = {
      path: 'extra-path', base_url: 'extra-url', remote_base_path: 'extra-base', ssh_fingerprint: 'extra-fp',
    };
    const firstExtra = Object.keys(exErr)[0];
    const id = fieldErr[0] ? `conn-${String(fieldErr[0][0])}` : firstExtra ? EXTRA_INPUT_ID[firstExtra] : null;
    if (id) {
      window.setTimeout(() => {
        const el = document.getElementById(id);
        el?.scrollIntoView({ block: 'center', behavior: 'smooth' });
        el?.focus({ preventScroll: true });
      }, 0);
      return false;
    }
    return true;
  };

  const testing = testInlineMut.isPending || testByIdMut.isPending;
  const saving = createMut.isPending || updateMut.isPending || updateCrawlFilterMut.isPending;

  const onTest = async () => {
    setTestResult(null);
    const v = form.getValues();
    const useStored = secretStored && !v.password;
    if (useStored && form.formState.isDirty) {
      toast.info('Có thay đổi chưa lưu — bấm "Lưu và kiểm tra" để kiểm tra cấu hình mới, hoặc nhập lại mật khẩu.');
      return;
    }
    if (!validate(false)) return;
    const hostless = kind === 'file' || kind === 'rest_api';
    try {
      const res = useStored
        ? await testByIdMut.mutateAsync(connection!.id)
        : await testInlineMut.mutateAsync({
            db_type: v.db_type,
            host: hostless ? undefined : v.host.trim(),
            port: hostless ? undefined : v.port,
            database_name: kind === 'database' ? v.database_name.trim() : undefined,
            username: hostless ? undefined : v.username.trim(),
            password: v.password || undefined,
            ssl_enabled: v.ssl_enabled,
            ca_certificate: v.ssl_enabled && v.ca_certificate ? v.ca_certificate : null,
            conn_timeout: Math.min(v.conn_timeout, 60),
            extra: kind === 'database' ? undefined : v.extra,
          });
      setTestResult(res);
      setTestedDirty(form.formState.isDirty);
    } catch (e: unknown) {
      toastApiError(e, 'Kiểm tra kết nối thất bại');
    }
  };

  const crawlFilterFor = (base: Connection['crawl_filter'] | undefined) => {
    const scope = schemaScope.split(/[\s,;]+/).map((s) => s.trim()).filter(Boolean);
    return {
      ...EMPTY_CRAWL_FILTER,
      ...(base ?? {}),
      include_views: dbType === 'oracle' && includeViews,
      schema_includes: scope,
    };
  };

  const onSubmit = async () => {
    if (!validate(true)) return;
    const v = form.getValues();
    const hostless = kind === 'file' || kind === 'rest_api';
    const ssl = kind === 'database' && v.ssl_enabled;
    const common: Record<string, unknown> = {
      name: v.name.trim(),
      ssl_enabled: ssl,
      ca_certificate: ssl && v.ca_certificate ? v.ca_certificate : null,
      conn_timeout: v.conn_timeout,
      max_pool_size: v.max_pool_size,
      description: v.description.trim() || null,
    };
    if (showPrefix && !prefixLocked) common.sink_table_prefix = v.sink_table_prefix;
    if (!hostless) {
      common.host = v.host.trim();
      common.port = v.port;
      common.database_name = kind === 'database' ? v.database_name.trim() : '';
      common.username = v.username.trim();
    }
    if (v.extra && kind !== 'database') common.extra = v.extra;
    if (v.password) common.password = v.password;

    try {
      let savedId: string;
      if (isEdit && connection) {
        const updated = await updateMut.mutateAsync({ id: connection.id, payload: common });
        savedId = updated.id;
        const before = connection.crawl_filter ?? EMPTY_CRAWL_FILTER;
        const next = crawlFilterFor(before);
        const changed =
          !!before.include_views !== next.include_views ||
          (before.schema_includes ?? []).join(',') !== next.schema_includes.join(',');
        if (kind === 'database' && changed) {
          await updateCrawlFilterMut.mutateAsync({ connectionId: connection.id, filter: next });
        }
      } else if (createdId) {
        const updated = await updateMut.mutateAsync({ id: createdId, payload: common });
        savedId = updated.id;
      } else {
        const created = await createMut.mutateAsync({
          ...(common as object),
          slug: v.slug,
          db_type: v.db_type,
          roles: ['source'],
          database_name: (common.database_name as string) ?? '',
          ...(kind === 'database' ? { crawl_filter: crawlFilterFor(undefined) } : {}),
        } as Parameters<typeof createMut.mutateAsync>[0]);
        savedId = created.id;
        setCreatedId(created.id);
      }

      const checked = await testByIdMut.mutateAsync(savedId);
      setTestResult(checked);
      setTestedDirty(false);
      if (!checked.success) {
        toast.error('Đã lưu, nhưng kết nối chưa thông', { description: checked.message });
        return;
      }
      toast.success(isEdit ? 'Đã lưu và kiểm tra thành công' : 'Đã tạo kết nối và kiểm tra thành công');
      onOpenChange(false);
    } catch (e: unknown) {
      toastApiError(e, isEdit ? 'Cập nhật kết nối thất bại' : 'Tạo kết nối thất bại');
    }
  };

  const preview = spec.preview?.({ host: values.host, port: values.port, database: values.database_name });
  const secret = kind === 'rest_api' ? restSecretLabel(authKind) : null;
  const grouped = useMemo(
    () => [
      { title: 'Cơ sở dữ liệu', items: SOURCE_TYPES.filter((s) => s.group === 'database') },
      { title: 'Tệp và API', items: SOURCE_TYPES.filter((s) => s.group === 'file_api') },
    ],
    [],
  );

  const reg = (name: keyof FormData) => ({ id: `conn-${name}`, 'aria-invalid': !!form.formState.errors[name] });
  const err = (name: keyof FormData) => form.formState.errors[name]?.message as string | undefined;

  const passwordField = needsSecret && (
    <Field
      label={secret?.label ?? (kind === 'snapshot' ? 'Mật khẩu SSH' : 'Mật khẩu')}
      required={!secretStored}
      htmlFor="conn-password"
      error={err('password')}
      hint={secretStored ? 'Đã lưu mật khẩu (mã hóa AES-256-GCM). Để trống để giữ nguyên.' : secret?.hint ?? 'Được mã hóa AES-256-GCM trước khi lưu.'}
    >
      <div className="relative">
        <Input
          {...form.register('password')}
          {...reg('password')}
          type={showPwd ? 'text' : 'password'}
          autoComplete="new-password"
          className="pr-10"
          placeholder={secretStored ? '••••••••  (giữ nguyên)' : secret?.placeholder ?? 'Nhập mật khẩu'}
        />
        <button
          type="button"
          className="absolute right-1 top-1/2 flex h-8 w-8 -translate-y-1/2 items-center justify-center rounded text-muted-foreground hover:text-foreground"
          onClick={() => setShowPwd((s) => !s)}
          aria-label={showPwd ? 'Ẩn mật khẩu' : 'Hiện mật khẩu'}
        >
          {showPwd ? <EyeOff className="h-4 w-4" /> : <Eye className="h-4 w-4" />}
        </button>
      </div>
    </Field>
  );

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent
        dismissOnOutsideClick={false}
        className="flex max-h-[92vh] flex-col gap-0 overflow-hidden p-0 sm:max-w-5xl"
      >
        <DialogHeader className="border-b px-6 py-4 text-left">
          <DialogTitle className="text-lg">
            {isEdit ? `Sửa kết nối · ${connection?.name}` : 'Tạo kết nối nguồn'}
          </DialogTitle>
          <DialogDescription>
            {isEdit
              ? 'Cập nhật thông tin rồi bấm "Lưu và kiểm tra". Loại nguồn không đổi được sau khi tạo.'
              : 'Chọn loại nguồn — form sẽ hiện đúng những thông tin cần nhập cho loại đó.'}
          </DialogDescription>
        </DialogHeader>

        <div className="flex min-h-0 flex-1 flex-col md:flex-row">
          {!isEdit && (
            <nav
              aria-label="Loại nguồn"
              className="flex shrink-0 gap-2 overflow-x-auto border-b bg-muted/30 p-3 md:w-64 md:flex-col md:gap-4 md:overflow-y-auto md:border-b-0 md:border-r md:p-4"
            >
              {grouped.map((g) => (
                <div key={g.title} className="flex gap-2 md:flex-col md:gap-1">
                  <p className="hidden px-2 pb-1 text-[11px] font-semibold uppercase tracking-wide text-muted-foreground md:block">
                    {g.title}
                  </p>
                  {g.items.map((s) => {
                    const Icon = s.icon;
                    const active = s.dbType === dbType;
                    return (
                      <button
                        key={s.dbType}
                        type="button"
                        onClick={() => selectType(s)}
                        aria-pressed={active}
                        className={cn(
                          'flex min-w-max items-center gap-3 rounded-lg border px-3 py-2 text-left transition-colors focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring md:min-w-0',
                          active
                            ? 'border-primary bg-background shadow-sm ring-1 ring-primary'
                            : 'border-transparent hover:border-border hover:bg-background',
                        )}
                      >
                        <span className={cn('flex h-8 w-8 shrink-0 items-center justify-center rounded-md', s.chip)}>
                          <Icon className="h-4 w-4" />
                        </span>
                        <span className="min-w-0">
                          <span className="block text-sm font-medium leading-tight">{s.label}</span>
                          <span className="hidden truncate text-xs text-muted-foreground md:block">{s.tagline}</span>
                        </span>
                      </button>
                    );
                  })}
                </div>
              ))}
            </nav>
          )}

          <div ref={bodyRef} className="min-h-0 flex-1 overflow-y-auto">
            <form
              id="connection-form"
              noValidate
              onSubmit={(e) => {
                e.preventDefault();
                void onSubmit();
              }}
              className="space-y-6 px-6 py-5"
            >
              {/* Loại nguồn + những thứ cần chuẩn bị */}
              <section className="rounded-xl border bg-muted/20 p-4">
                <div className="flex flex-wrap items-start gap-3">
                  <span className={cn('flex h-10 w-10 shrink-0 items-center justify-center rounded-lg', spec.chip)}>
                    <spec.icon className="h-5 w-5" />
                  </span>
                  <div className="min-w-0 flex-1">
                    <div className="flex flex-wrap items-center gap-2">
                      <h3 className="text-base font-semibold">{spec.label}</h3>
                      {isEdit && (
                        <span className="inline-flex items-center gap-1 rounded-full border px-2 py-0.5 text-[11px] text-muted-foreground">
                          <Lock className="h-3 w-3" /> Không đổi loại
                        </span>
                      )}
                    </div>
                    <p className="text-sm text-muted-foreground">{spec.tagline}</p>
                    {spec.modes.length > 0 && (
                      <div className="mt-2 flex flex-wrap gap-1.5">
                        {spec.modes.map((m) => (
                          <span key={m} className="rounded-full bg-background px-2 py-0.5 text-[11px] font-medium text-foreground ring-1 ring-border">
                            {MODE_LABEL[m]}
                          </span>
                        ))}
                      </div>
                    )}
                  </div>
                </div>
                {!isEdit && spec.prerequisites.length > 0 && (
                  <div className="mt-4 border-t pt-3">
                    <p className="mb-2 text-xs font-semibold uppercase tracking-wide text-muted-foreground">Cần chuẩn bị</p>
                    <ul className="grid gap-1.5 sm:grid-cols-2">
                      {spec.prerequisites.map((p) => (
                        <li key={p} className="flex items-start gap-2 text-sm">
                          <CheckCircle2 className="mt-0.5 h-4 w-4 shrink-0 text-success" aria-hidden />
                          <span>{p}</span>
                        </li>
                      ))}
                    </ul>
                  </div>
                )}
              </section>

              {kind === 'database' && (
                <Section step={1} title="Máy chủ cơ sở dữ liệu">
                  <div className="grid gap-4 sm:grid-cols-[1fr_8rem]">
                    <Field label="Địa chỉ máy chủ" required htmlFor="conn-host" error={err('host')} hint="Tên miền hoặc IP mà máy chủ ETL truy cập được.">
                      <Input {...form.register('host')} {...reg('host')} placeholder={spec.hostPlaceholder} autoComplete="off" />
                    </Field>
                    <Field label="Cổng" required htmlFor="conn-port" error={err('port')} hint={`Mặc định ${spec.defaultPort}`}>
                      <Input {...form.register('port')} {...reg('port')} type="number" min={1} max={65535} />
                    </Field>
                  </div>
                  <Field
                    label={spec.databaseLabel ?? 'Database'}
                    required={!!spec.databaseRequired}
                    htmlFor="conn-database_name"
                    error={err('database_name')}
                    hint={spec.databaseHint}
                  >
                    <Input {...form.register('database_name')} {...reg('database_name')} placeholder={spec.databasePlaceholder} autoComplete="off" />
                  </Field>
                  {preview && (
                    <div className="flex items-center gap-2 rounded-md border bg-muted/30 px-3 py-2">
                      <span className="shrink-0 text-xs text-muted-foreground">Chuỗi kết nối</span>
                      <code className="min-w-0 flex-1 truncate font-mono text-xs" title={preview}>{preview}</code>
                      <CopyButton value={preview} label="Sao chép chuỗi kết nối" />
                    </div>
                  )}
                </Section>
              )}

              {kind === 'database' && (
                <Section step={2} title="Tài khoản đọc dữ liệu">
                  <div className="grid gap-4 sm:grid-cols-2">
                    <Field label="Tài khoản" required htmlFor="conn-username" error={err('username')} hint="Nên dùng tài khoản chỉ đọc dành riêng cho ETL.">
                      <Input {...form.register('username')} {...reg('username')} placeholder={spec.usernamePlaceholder} autoComplete="off" />
                    </Field>
                    {passwordField}
                  </div>
                </Section>
              )}

              {kind === 'file' && (
                <Section step={1} title="Vị trí và định dạng tệp">
                  <FileFields extra={extra} setExtra={setExtra} errors={extraErrors} />
                </Section>
              )}

              {kind === 'rest_api' && (
                <>
                  <Section step={1} title="Endpoint">
                    <RestEndpointFields extra={extra} setExtra={setExtra} errors={extraErrors} />
                  </Section>
                  <Section step={2} title="Xác thực">
                    <Field label="Kiểu xác thực" required>
                      <Segmented
                        ariaLabel="Kiểu xác thực"
                        value={authKind}
                        onChange={(v) => setExtra({ auth_kind: v })}
                        options={REST_AUTH_OPTIONS.map((o) => ({ value: o.value, label: o.label }))}
                      />
                    </Field>
                    {authKind === 'api_key' && (
                      <Field label="Tên header chứa API key" required>
                        <Input
                          className="font-mono"
                          value={String(extra.api_key_header ?? 'X-API-Key')}
                          onChange={(e) => setExtra({ api_key_header: e.target.value })}
                        />
                      </Field>
                    )}
                    {passwordField}
                  </Section>
                </>
              )}

              {kind === 'snapshot' && (
                <>
                  <Section step={1} title="Máy chủ SSH">
                    <div className="grid gap-4 sm:grid-cols-[1fr_8rem]">
                      <Field label="Địa chỉ máy chủ" required htmlFor="conn-host" error={err('host')}>
                        <Input {...form.register('host')} {...reg('host')} placeholder={spec.hostPlaceholder} autoComplete="off" />
                      </Field>
                      <Field label="Cổng SSH" required htmlFor="conn-port" error={err('port')} hint="Mặc định 22">
                        <Input {...form.register('port')} {...reg('port')} type="number" min={1} max={65535} />
                      </Field>
                    </div>
                    <SnapshotFields extra={extra} setExtra={setExtra} errors={extraErrors} />
                  </Section>
                  <Section step={2} title="Tài khoản SSH">
                    <div className="grid gap-4 sm:grid-cols-2">
                      <Field label="Tài khoản" required htmlFor="conn-username" error={err('username')}>
                        <Input {...form.register('username')} {...reg('username')} placeholder={spec.usernamePlaceholder} autoComplete="off" />
                      </Field>
                      {passwordField}
                    </div>
                  </Section>
                </>
              )}

              <Section step={kind === 'file' ? 2 : 3} title="Đặt tên">
                <div className="grid gap-4 sm:grid-cols-2">
                  <Field label="Tên hiển thị" required htmlFor="conn-name" error={err('name')} hint="Tên người vận hành nhìn thấy, có thể dùng tiếng Việt.">
                    <Input {...form.register('name')} {...reg('name')} placeholder="VD: Billing PROD" autoComplete="off" />
                  </Field>
                  {showPrefix && (
                    <Field
                      label="Tiền tố tên bảng đích"
                      required
                      htmlFor="conn-sink_table_prefix"
                      error={err('sink_table_prefix') ?? (prefixLocked ? undefined : prefixError && values.sink_table_prefix ? prefixError : undefined)}
                      hint={
                        prefixLocked
                          ? 'Không đổi được vì kết nối đã có pipeline.'
                          : values.sink_table_prefix && !prefixError
                            ? <>Bảng đích mặc định: <code className="font-mono">{values.sink_table_prefix.toUpperCase()}_SCHEMA_TABLE</code></>
                            : 'Tự sinh từ tên hiển thị; dùng chung được cho nhiều kết nối cùng hệ thống.'
                      }
                    >
                      <Input
                        {...form.register('sink_table_prefix', { onChange: () => setPrefixTouched(true) })}
                        {...reg('sink_table_prefix')}
                        disabled={prefixLocked}
                        className="font-mono"
                        placeholder="billing"
                        autoComplete="off"
                      />
                    </Field>
                  )}
                </div>
                <Field label="Ghi chú" htmlFor="conn-description">
                  <Input {...form.register('description')} {...reg('description')} maxLength={500} placeholder="VD: Đọc từ standby, chỉ chạy sau 18:00" />
                </Field>
              </Section>

              {/* Nâng cao — mặc định đóng để form chính gọn */}
              <section className="rounded-xl border">
                <button
                  type="button"
                  onClick={() => setAdvancedOpen((o) => !o)}
                  aria-expanded={advancedOpen}
                  className="flex w-full items-center justify-between gap-2 px-4 py-3 text-left text-sm font-medium hover:bg-muted/40"
                >
                  <span>
                    Tùy chọn nâng cao
                    <span className="ml-2 text-xs font-normal text-muted-foreground">
                      {kind === 'database' ? 'SSL, timeout, phạm vi quét, mã kỹ thuật' : 'Mã kỹ thuật'}
                    </span>
                  </span>
                  <ChevronDown className={cn('h-4 w-4 transition-transform', advancedOpen && 'rotate-180')} />
                </button>
                {advancedOpen && (
                  <div className="space-y-4 border-t px-4 py-4">
                    <Field
                      label="Mã kỹ thuật (slug)"
                      required={!isEdit}
                      htmlFor="conn-slug"
                      error={err('slug')}
                      hint={isEdit ? 'Không đổi được sau khi tạo.' : 'Định danh duy nhất trong hệ thống, tự sinh từ tên hiển thị.'}
                    >
                      {isEdit ? (
                        <div className="flex items-center gap-2">
                          <code className="rounded border bg-muted px-2 py-1 font-mono text-sm">{values.slug}</code>
                          <CopyButton value={values.slug} label="Sao chép" />
                        </div>
                      ) : (
                        <Input
                          {...form.register('slug', { onChange: () => setSlugTouched(true) })}
                          {...reg('slug')}
                          className="font-mono"
                          autoComplete="off"
                        />
                      )}
                    </Field>
                    {kind === 'database' && (
                      <>
                        <div className="grid gap-4 sm:grid-cols-2">
                          <Field label="Timeout kết nối (giây)" required htmlFor="conn-conn_timeout" error={err('conn_timeout')}
                            hint="Nút Kiểm tra dừng sau tối đa 10 giây; khi chạy pipeline dùng đủ giá trị này.">
                            <Input {...form.register('conn_timeout')} {...reg('conn_timeout')} type="number" min={1} max={300} />
                          </Field>
                          <Field label="Số kết nối tối đa" required htmlFor="conn-max_pool_size" error={err('max_pool_size')}>
                            <Input {...form.register('max_pool_size')} {...reg('max_pool_size')} type="number" min={1} max={100} />
                          </Field>
                        </div>
                        <Field
                          label="Chỉ quét các schema"
                          htmlFor="conn-scope"
                          hint="Ngăn cách bằng dấu phẩy, hỗ trợ * (vd GOVDB, BILLING_*). Để trống = mọi schema tài khoản được đọc. Nên giới hạn với nguồn lớn."
                        >
                          <Input id="conn-scope" className="font-mono" value={schemaScope} onChange={(e) => setSchemaScope(e.target.value)} placeholder="GOVDB, BILLING_*" />
                        </Field>
                        {dbType === 'oracle' && (
                          <label className="flex items-start gap-3 text-sm">
                            <Switch checked={includeViews} onCheckedChange={setIncludeViews} className="mt-0.5" />
                            <span>
                              <span className="font-medium">Quét cả VIEW</span>
                              <span className="block text-xs text-muted-foreground">Cho phép chọn view làm nguồn (chỉ nạp toàn bộ hoặc tăng dần). Tắt nếu nguồn có hàng nghìn view.</span>
                            </span>
                          </label>
                        )}
                        <label className="flex items-start gap-3 text-sm">
                          <Switch checked={values.ssl_enabled} onCheckedChange={(v) => form.setValue('ssl_enabled', v, { shouldDirty: true })} className="mt-0.5" />
                          <span>
                            <span className="font-medium">Mã hóa SSL/TLS</span>
                            <span className="block text-xs text-muted-foreground">Bật khi máy chủ nguồn yêu cầu kết nối mã hóa.</span>
                          </span>
                        </label>
                        {values.ssl_enabled && (
                          <Field label="Chứng chỉ CA (PEM)" hint="Chỉ cần khi máy chủ dùng chứng chỉ tự ký nội bộ." error={err('ca_certificate')}>
                            <Textarea
                              defaultValue={values.ca_certificate}
                              onBlur={(e) => form.setValue('ca_certificate', e.target.value, { shouldDirty: true })}
                              rows={5}
                              placeholder={'-----BEGIN CERTIFICATE-----\n…\n-----END CERTIFICATE-----'}
                              className="font-mono text-xs"
                            />
                          </Field>
                        )}
                      </>
                    )}
                  </div>
                )}
              </section>
            </form>
          </div>
        </div>

        <footer className="border-t bg-background">
          {testResult && (
            <div
              role="status"
              className={cn(
                'flex items-start gap-2 border-b px-6 py-2.5 text-sm',
                testResult.success ? 'bg-success-bg text-success-fg' : 'bg-danger-bg text-danger-fg',
              )}
            >
              {testResult.success ? <CheckCircle2 className="mt-0.5 h-4 w-4 shrink-0" /> : <XCircle className="mt-0.5 h-4 w-4 shrink-0" />}
              <div className="min-w-0 flex-1">
                <span className="font-semibold">{testResult.success ? 'Kết nối thông' : 'Chưa kết nối được'}</span>
                <span className="ml-2 break-words">{testResult.message}</span>
                {testResult.success && testedDirty && (
                  <span className="mt-0.5 flex items-center gap-1 text-xs"><Info className="h-3 w-3" /> Kết quả kiểm tra thử — thay đổi chưa được lưu.</span>
                )}
              </div>
            </div>
          )}
          <div className="flex flex-wrap items-center gap-2 px-6 py-3">
            <Button type="button" variant="outline" onClick={onTest} disabled={testing || saving}>
              {testing ? <Loader2 className="mr-2 h-4 w-4 animate-spin" /> : <Zap className="mr-2 h-4 w-4" />}
              Kiểm tra kết nối
            </Button>
            <div className="flex-1" />
            <Button type="button" variant="ghost" onClick={() => onOpenChange(false)}>Hủy</Button>
            <Button type="submit" form="connection-form" disabled={saving || testing}>
              {(saving || testByIdMut.isPending) && <Loader2 className="mr-2 h-4 w-4 animate-spin" />}
              Lưu và kiểm tra
            </Button>
          </div>
        </footer>
      </DialogContent>
    </Dialog>
  );
}

function Section({ step, title, children }: { step: number; title: string; children: ReactNode }) {
  return (
    <section className="space-y-4">
      <h3 className="flex items-center gap-2 text-sm font-semibold">
        <span className="flex h-6 w-6 items-center justify-center rounded-full bg-primary text-xs font-semibold text-primary-foreground">{step}</span>
        {title}
      </h3>
      <div className="space-y-4 pl-0 sm:pl-8">{children}</div>
    </section>
  );
}
