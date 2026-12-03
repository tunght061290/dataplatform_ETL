import { useEffect, useState } from 'react';
import { zodResolver } from '@hookform/resolvers/zod';
import { useForm } from 'react-hook-form';
import { z } from 'zod';
import { Link } from 'react-router-dom';
import {
  CalendarClock,
  CheckCircle2,
  ChevronDown,
  ChevronRight,
  Copy,
  Loader2,
  Plus,
  ShieldCheck,
  X,
} from 'lucide-react';
import { toast } from 'sonner';

import { Button } from '@/components/ui/button';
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
import { Input } from '@/components/ui/input';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import { Textarea } from '@/components/ui/textarea';
import { APP_TIMEZONE } from '@/lib/formatters';
import { useAppConfig } from '@/hooks/useAppConfig';
import { useConnections } from '@/hooks/useConnections';
import { useCreatePipeline, useUpdatePipeline } from '@/hooks/usePipelines';
import { toastApiError } from '@/lib/apiError';
import {
  SOURCE_DB_DEFAULT_SCHEMA,
  SOURCE_DB_LABELS,
  SOURCE_DB_TYPES,
  sourceRequirements,
  type SourceDbType,
} from './snapshotMetadataSql';
import type { Pipeline, SnapshotPipelineConfig } from '@/types/pipeline';
import { safeClipboardWrite } from '@/lib/utils';

const SOURCE_CODE = /^[A-Z][A-Z0-9_]{1,15}$/;

/** "12:00" -> "1200"; trả null nếu sai định dạng. */
export function parseWindow(input: string): string | null {
  const item = input.trim().replace(':', '');
  return /^([01][0-9]|2[0-3])[0-5][0-9]$/.test(item) ? item : null;
}

/** "1200" -> "12:00" */
export const formatWindow = (window: string): string =>
  `${window.slice(0, 2)}:${window.slice(2)}`;

export function describeWindows(windows: string[]): string {
  if (windows.length === 0) return 'Chưa có mốc giờ nào — đồng bộ sẽ không tự chạy.';
  const times = windows.map(formatWindow).join(' và ');
  return windows.length === 1
    ? `Chạy 1 lần mỗi ngày, lúc ${times}.`
    : `Chạy ${windows.length} lần mỗi ngày, lúc ${times}.`;
}

const schema = z.object({
  name: z.string().trim().min(1, 'Bắt buộc nhập tên').max(200),
  description: z.string().max(1000),
  source_connection_id: z.string().uuid('Chọn kết nối thư mục snapshot'),
  source_db_type: z.enum(SOURCE_DB_TYPES),
  source_schema: z.string().trim().min(1, 'Bắt buộc nhập schema nguồn').max(128),
  delivery_windows: z.array(z.string()).min(1, 'Thêm ít nhất một mốc giờ'),
  source_code: z.string().trim().toUpperCase().min(2, 'Tối thiểu 2 ký tự').max(16)
    .regex(SOURCE_CODE, 'Chỉ dùng A-Z, 0-9, _ và bắt đầu bằng chữ'),
  keep_history: z.boolean(),
});

type FormValues = z.infer<typeof schema>;

interface Props {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  pipeline?: Pipeline | null;
  onCreated?: (pipelineId: string) => void;
  onSaved?: () => void;
}

function valuesFromPipeline(pipeline: Pipeline | null | undefined): FormValues {
  const cfg = pipeline?.snapshot_config;
  return {
    name: pipeline?.name ?? 'Đồng bộ thư mục snapshot',
    description: pipeline?.description ?? '',
    source_connection_id: pipeline?.source_connection_id ?? '',
    source_db_type: cfg?.source_db_type ?? 'postgres',
    source_schema: cfg?.source_schema ?? 'public',
    delivery_windows: cfg?.expected_windows ?? ['1200', '2300'],
    source_code: cfg?.source_code ?? '',
    keep_history: cfg?.keep_history ?? true,
  };
}

export default function SnapshotPipelineDialog({
  open,
  onOpenChange,
  pipeline,
  onCreated,
  onSaved,
}: Props) {
  const isEdit = Boolean(pipeline);
  const createMu = useCreatePipeline();
  const updateMu = useUpdatePipeline();
  const appConfig = useAppConfig();
  const connsQ = useConnections({ role: 'source', page_size: 200 });
  const snapshotConnections = (connsQ.data?.items ?? []).filter(
    (item) => item.db_type === 'snapshot_folder',
  );
  const defaultDatabase = appConfig.data?.lakehouse_database ?? '';
  const [newWindow, setNewWindow] = useState('');
  const [showRequirements, setShowRequirements] = useState(false);
  const form = useForm<FormValues>({
    resolver: zodResolver(schema),
    defaultValues: valuesFromPipeline(pipeline),
  });

  useEffect(() => {
    if (!open) return;
    form.reset(valuesFromPipeline(pipeline));
    setNewWindow('');
    setShowRequirements(false);
  }, [open, pipeline, form]);

  useEffect(() => {
    if (!open || pipeline || snapshotConnections.length !== 1) return;
    if (!form.getValues('source_connection_id')) {
      form.setValue('source_connection_id', snapshotConnections[0].id, {
        shouldValidate: true,
      });
    }
  }, [open, pipeline, snapshotConnections, form]);

  const submit = async (values: FormValues) => {
    const targetDatabase = defaultDatabase;
    if (!targetDatabase) {
      toast.error('Chưa tải được cấu hình Lake StarRocks. Hãy thử lại.');
      return;
    }
    const sourceCode = values.source_code.trim().toUpperCase();
    const snapshotConfig: SnapshotPipelineConfig = {
      kind: 'snapshot_ssh',
      operating_mode: 'direct',
      loader: 'direct_ssh',
      target_database: targetDatabase,
      raw_database: targetDatabase,
      raw_table_name_mode: 'isolated',
      source_code: sourceCode,
      keep_history: values.keep_history,
      source_db_type: values.source_db_type,
      source_schema: values.source_schema.trim(),
      expected_windows: [...values.delivery_windows].sort(),
      poll_interval_seconds: pipeline?.snapshot_config?.poll_interval_seconds ?? 300,
      stable_seconds: pipeline?.snapshot_config?.stable_seconds ?? 60,
      max_wait_minutes: pipeline?.snapshot_config?.max_wait_minutes ?? 120,
    };
    try {
      if (pipeline) {
        await updateMu.mutateAsync({
          id: pipeline.id,
          payload: {
            name: values.name.trim(),
            description: values.description.trim() || null,
            source_connection_id: values.source_connection_id,
            sink_database: targetDatabase,
            sink_schema: targetDatabase,
            snapshot_config: snapshotConfig,
          },
        });
        toast.success('Đã cập nhật cấu hình thư mục snapshot');
        onSaved?.();
      } else {
        const created = await createMu.mutateAsync({
          name: values.name.trim(),
          description: values.description.trim() || null,
          source_connection_id: values.source_connection_id,
          source_schema: values.source_schema.trim(),
          sink_database: targetDatabase,
          sink_schema: targetDatabase,
          sync_mode: 'full_load',
          schedule_type: 'manual',
          error_handling: 'abort_job',
          snapshot_config: snapshotConfig,
        });
        toast.success('Đã tạo đồng bộ thư mục snapshot');
        onCreated?.(created.id);
      }
      onOpenChange(false);
    } catch (error: unknown) {
      toastApiError(error, isEdit ? 'Cập nhật thư mục snapshot thất bại' : 'Tạo thư mục snapshot thất bại');
    }
  };

  const sourceCode = form.watch('source_code').trim().toUpperCase() || 'SRC';
  const database = defaultDatabase || 'database';
  const sourceSchema = form.watch('source_schema').trim() || 'public';
  const sourceDbType = form.watch('source_db_type');
  const windows = form.watch('delivery_windows');
  const pending = createMu.isPending || updateMu.isPending || appConfig.isLoading;

  const requirements = sourceRequirements({
    dbType: sourceDbType,
    schema: sourceSchema,
    windowsText: windows.map(formatWindow).join(', ') || '(chưa khai)',
  });

  const addWindow = () => {
    const parsed = parseWindow(newWindow);
    if (!parsed) {
      toast.error('Giờ không hợp lệ. Chọn một mốc giờ trong ngày.');
      return;
    }
    if (windows.some((item) => item.slice(0, 2) === parsed.slice(0, 2))) {
      toast.error(`Đã có mốc giờ trong khung ${parsed.slice(0, 2)}h. Mỗi giờ chỉ khai một lần.`);
      return;
    }
    form.setValue('delivery_windows', [...windows, parsed].sort(), { shouldValidate: true });
    setNewWindow('');
  };

  const removeWindow = (window: string) => {
    form.setValue('delivery_windows', windows.filter((item) => item !== window), {
      shouldValidate: true,
    });
  };

  const changeDbType = (value: SourceDbType) => {
    form.setValue('source_db_type', value, { shouldValidate: true });
    const suggested = SOURCE_DB_DEFAULT_SCHEMA[value];
    // Chỉ gợi ý khi người dùng chưa tự sửa, để không ghi đè giá trị đang đúng.
    const current = form.getValues('source_schema').trim();
    const isSuggestion = Object.values(SOURCE_DB_DEFAULT_SCHEMA).includes(current);
    if (suggested && (!current || isSuggestion)) {
      form.setValue('source_schema', suggested, { shouldValidate: true });
    }
  };

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent dismissOnOutsideClick={false} className="max-h-[90vh] overflow-y-auto sm:max-w-2xl">
        <DialogHeader>
          <DialogTitle>{isEdit ? 'Sửa đồng bộ thư mục snapshot' : 'Thêm đồng bộ thư mục snapshot'}</DialogTitle>
          <DialogDescription>
            Chọn nguồn SSH và nơi nhận dữ liệu. Danh sách bảng được tự nhận từ metadata.
          </DialogDescription>
        </DialogHeader>

        <div className="rounded-md border border-teal-400/50 bg-teal-50 p-3 text-sm dark:bg-teal-950/20">
          <div className="flex items-start gap-2">
            <ShieldCheck className="mt-0.5 h-4 w-4 shrink-0 text-teal-700" />
            <div>
              <div className="font-medium">Không cần khai báo từng bảng</div>
              <div className="mt-1 text-xs text-muted-foreground">
                Bảng/cột mới được tự phát hiện; thay đổi không tương thích sẽ dừng để bảo vệ dữ liệu.
              </div>
            </div>
          </div>
        </div>

        <Form {...form}>
          <form onSubmit={form.handleSubmit(submit)} className="space-y-4">
            <div className="grid grid-cols-1 gap-3 md:grid-cols-2">
              <FormField
                control={form.control}
                name="name"
                render={({ field }) => (
                  <FormItem>
                    <FormLabel>Tên đồng bộ</FormLabel>
                    <FormControl><Input {...field} placeholder="Đồng bộ ERP hằng ngày" /></FormControl>
                    <FormMessage />
                  </FormItem>
                )}
              />
              <FormField
                control={form.control}
                name="source_connection_id"
                render={({ field }) => (
                  <FormItem>
                    <FormLabel>Nguồn thư mục snapshot</FormLabel>
                    <Select value={field.value} onValueChange={field.onChange}>
                      <FormControl><SelectTrigger><SelectValue placeholder="Chọn connection" /></SelectTrigger></FormControl>
                      <SelectContent>
                        {snapshotConnections.map((item) => (
                          <SelectItem key={item.id} value={item.id}>
                            {item.name} · {item.host}:{item.port}
                          </SelectItem>
                        ))}
                      </SelectContent>
                    </Select>
                    <FormMessage />
                  </FormItem>
                )}
              />
            </div>

            {snapshotConnections.length === 0 && !connsQ.isLoading && (
              <div className="rounded-md border border-dashed p-3 text-sm text-muted-foreground">
                Chưa có kết nối thư mục snapshot.{' '}
                <Button asChild variant="link" className="h-auto p-0">
                  <Link to="/connections?new=1">Tạo connection trước</Link>
                </Button>
              </div>
            )}

            <div className="grid grid-cols-1 gap-3 md:grid-cols-3">
              <FormField
                control={form.control}
                name="source_code"
                render={({ field }) => (
                  <FormItem>
                    <FormLabel>Mã nguồn</FormLabel>
                    <FormControl>
                      <Input
                        {...field}
                        className="font-mono uppercase"
                        placeholder="CCBS"
                        onChange={(event) => field.onChange(event.target.value.toUpperCase())}
                      />
                    </FormControl>
                    <FormDescription className="text-xs">Prefix để các nguồn không trùng tên bảng.</FormDescription>
                    <FormMessage />
                  </FormItem>
                )}
              />
              <FormField
                control={form.control}
                name="source_db_type"
                render={({ field }) => (
                  <FormItem>
                    <FormLabel>Loại DB nguồn</FormLabel>
                    <Select value={field.value} onValueChange={(value) => changeDbType(value as SourceDbType)}>
                      <FormControl><SelectTrigger><SelectValue /></SelectTrigger></FormControl>
                      <SelectContent>
                        {SOURCE_DB_TYPES.map((item) => (
                          <SelectItem key={item} value={item}>{SOURCE_DB_LABELS[item]}</SelectItem>
                        ))}
                      </SelectContent>
                    </Select>
                    <FormDescription className="text-xs">Quyết định câu lệnh gửi cho nguồn bên dưới.</FormDescription>
                    <FormMessage />
                  </FormItem>
                )}
              />
              <FormField
                control={form.control}
                name="source_schema"
                render={({ field }) => (
                  <FormItem>
                    <FormLabel>Schema nguồn</FormLabel>
                    <FormControl><Input {...field} className="font-mono" placeholder="public" /></FormControl>
                    <FormDescription className="text-xs">
                      {sourceDbType === 'oracle'
                        ? 'Tên owner, viết hoa.'
                        : sourceDbType === 'mysql'
                          ? 'MySQL dùng tên database.'
                          : `Thường là ${SOURCE_DB_DEFAULT_SCHEMA[sourceDbType] || 'public'}.`}
                    </FormDescription>
                    <FormMessage />
                  </FormItem>
                )}
              />
            </div>

            <FormField
              control={form.control}
              name="keep_history"
              render={({ field }) => (
                <FormItem className="flex items-center gap-2 space-y-0">
                  <FormControl>
                    <input
                      type="checkbox"
                      className="h-4 w-4"
                      checked={field.value}
                      onChange={(event) => field.onChange(event.target.checked)}
                    />
                  </FormControl>
                  <FormLabel className="font-normal">
                    Giữ lịch sử từng kỳ (bảng <span className="font-mono">_HIST</span>)
                  </FormLabel>
                </FormItem>
              )}
            />

            <FormField
              control={form.control}
              name="delivery_windows"
              render={() => (
                <FormItem>
                  <FormLabel>Lịch chạy</FormLabel>
                  <div className="rounded-md border bg-card p-3">
                    <div className="flex flex-wrap items-center gap-2">
                      {windows.map((window) => (
                        <span
                          key={window}
                          className="inline-flex items-center gap-1.5 rounded-md border border-primary/30 bg-primary/10 py-1 pl-2.5 pr-1 font-mono text-sm text-primary"
                        >
                          {formatWindow(window)}
                          <button
                            type="button"
                            aria-label={`Bỏ mốc giờ ${formatWindow(window)}`}
                            onClick={() => removeWindow(window)}
                            className="rounded p-0.5 hover:bg-primary/20"
                          >
                            <X className="h-3.5 w-3.5" />
                          </button>
                        </span>
                      ))}
                      <span className="inline-flex items-center gap-1.5">
                        <Input
                          type="time"
                          aria-label="Mốc giờ mới"
                          value={newWindow}
                          onChange={(event) => setNewWindow(event.target.value)}
                          onKeyDown={(event) => {
                            if (event.key !== 'Enter') return;
                            event.preventDefault();
                            addWindow();
                          }}
                          className="h-8 w-[130px]"
                        />
                        <Button
                          type="button"
                          variant="outline"
                          size="sm"
                          className="h-8 gap-1 text-xs"
                          onClick={addWindow}
                          disabled={!newWindow}
                        >
                          <Plus className="h-3.5 w-3.5" /> Thêm mốc giờ
                        </Button>
                      </span>
                    </div>
                    <div className="mt-3 flex items-start gap-2 border-t pt-2.5 text-xs">
                      <CalendarClock className="mt-0.5 h-4 w-4 shrink-0 text-primary" />
                      <div>
                        <div className="font-medium text-foreground">{describeWindows(windows)}</div>
                        <div className="mt-0.5 text-muted-foreground">Múi giờ: {APP_TIMEZONE}</div>
                      </div>
                    </div>
                  </div>
                  <FormDescription className="text-xs">
                    Mỗi mốc là một lần nguồn giao xong một lô. Đến giờ, nền tảng mới đi tìm thư mục
                    mới. Lô giao ngoài các mốc này sẽ bị từ chối, nên khai đủ mọi giờ nguồn có đẩy
                    dữ liệu. Mỗi khung giờ chỉ khai một lần.
                  </FormDescription>
                  <FormMessage />
                </FormItem>
              )}
            />

            <div className="rounded-md border bg-muted/20 p-3 text-sm">
              <div className="flex items-center justify-between gap-2">
                <button
                  type="button"
                  onClick={() => setShowRequirements((value) => !value)}
                  aria-expanded={showRequirements}
                  className="flex items-center gap-1.5 font-medium hover:text-primary"
                >
                  {showRequirements
                    ? <ChevronDown className="h-4 w-4" />
                    : <ChevronRight className="h-4 w-4" />}
                  Yêu cầu gửi cho phía nguồn · {SOURCE_DB_LABELS[sourceDbType]}
                </button>
                <Button
                  type="button"
                  variant="outline"
                  size="sm"
                  className="h-7 gap-1.5 text-xs"
                  onClick={async () => {
                    if (await safeClipboardWrite(requirements)) {
                      toast.success('Đã sao chép, gửi cho phía nguồn là được');
                    } else {
                      toast.error('Không sao chép được');
                    }
                  }}
                >
                  <Copy className="h-3.5 w-3.5" /> Sao chép
                </Button>
              </div>
              {showRequirements && (
                <pre className="mt-2 max-h-64 overflow-auto whitespace-pre-wrap border-t pt-2 font-mono text-[11.5px] leading-relaxed text-muted-foreground">
{requirements}
                </pre>
              )}
            </div>

            <FormField
              control={form.control}
              name="description"
              render={({ field }) => (
                <FormItem>
                  <FormLabel>Mô tả <span className="font-normal text-muted-foreground">(không bắt buộc)</span></FormLabel>
                  <FormControl><Textarea {...field} rows={2} placeholder="Nguồn dữ liệu và người phụ trách" /></FormControl>
                  <FormMessage />
                </FormItem>
              )}
            />

            <div className="rounded-md border bg-muted/20 p-3 text-sm">
              <div className="mb-2 flex items-center gap-2 font-medium">
                <CheckCircle2 className="h-4 w-4 text-emerald-600" />
                Bảng được tạo trong {database}
              </div>
              <div className="grid gap-1 text-xs">
                <div className="text-muted-foreground">
                  <code className="font-mono">hr_employee</code> →
                </div>
                <code className="font-mono">{sourceCode}_RAW_PUBLIC_HR_EMPLOYEE</code>
                <code className="font-mono">{sourceCode}_PUBLIC_HR_EMPLOYEE</code>
                <code className="font-mono">{sourceCode}_PUBLIC_HR_EMPLOYEE_HIST</code>
                <div className="mt-1 text-muted-foreground">
                  + <code className="font-mono">{sourceCode}_SNAPSHOT_RUNS</code>,{' '}
                  <code className="font-mono">{sourceCode}_IMPORT_DQ_ERRORS</code>
                </div>
              </div>
            </div>

            <DialogFooter>
              <Button type="button" variant="outline" onClick={() => onOpenChange(false)}>
                Hủy
              </Button>
              <Button type="submit" disabled={pending || !defaultDatabase || snapshotConnections.length === 0}>
                {pending && <Loader2 className="mr-2 h-4 w-4 animate-spin" />}
                {isEdit ? 'Lưu thay đổi' : 'Tạo đồng bộ'}
              </Button>
            </DialogFooter>
          </form>
        </Form>
      </DialogContent>
    </Dialog>
  );
}
