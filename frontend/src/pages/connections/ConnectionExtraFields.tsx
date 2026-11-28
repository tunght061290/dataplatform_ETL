// [081 / 2026-06-10] Type-specific config fields cho db_type=file/rest_api.
// Tách khỏi ConnectionFormDialog để không phình file gốc.
// Form state shape khớp `extra` JSONB ở BE — xem app/schemas/connection.py.
import { useTranslation } from 'react-i18next';
import type { UseFormReturn } from 'react-hook-form';
import { Input } from '@/components/ui/input';
import { NumericInput } from '@/components/ui/numeric-input';
import { Label } from '@/components/ui/label';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import { Switch } from '@/components/ui/switch';

type AnyForm = UseFormReturn<Record<string, unknown>>;

interface Props {
  // useForm trả về typed FormData ở caller, nhưng ta cast `any` tại biên giới
  // vì shape phụ thuộc db_type — kiểm RT thay vì compile-time union.
  form: AnyForm;
  dbType: string;
}

export function ConnectionExtraFields({ form, dbType }: Props) {
  const { t } = useTranslation();
  const extra = (form.watch('extra') ?? {}) as Record<string, unknown>;

  const setExtra = (patch: Record<string, unknown>) => {
    form.setValue('extra', { ...extra, ...patch }, { shouldValidate: true });
  };

  if (dbType === 'file') {
    return (
      <div className="space-y-3 rounded-md border border-fuchsia-300/30 bg-fuchsia-50/30 dark:bg-fuchsia-950/10 p-3">
        <p className="text-[11px] font-medium text-fuchsia-700 dark:text-fuchsia-300 uppercase tracking-wide">
          {t('connections.extra.fileTitle', 'Cấu hình file')}
        </p>
        <div className="grid grid-cols-1 md:grid-cols-3 gap-3">
          <div>
            <Label className="text-xs">
              {t('connections.extra.storage', 'Lưu trữ')}
            </Label>
            <Select
              value={(extra.storage as string) || 'local'}
              onValueChange={(v) => setExtra({ storage: v })}
            >
              <SelectTrigger><SelectValue /></SelectTrigger>
              <SelectContent>
                <SelectItem value="local">Local (trong container)</SelectItem>
                <SelectItem value="s3">S3 / MinIO</SelectItem>
              </SelectContent>
            </Select>
          </div>
          <div>
            <Label className="text-xs">
              {t('connections.extra.format', 'Định dạng')}
            </Label>
            <Select
              value={(extra.format as string) || 'csv'}
              onValueChange={(v) => setExtra({ format: v })}
            >
              <SelectTrigger><SelectValue /></SelectTrigger>
              <SelectContent>
                <SelectItem value="csv">CSV</SelectItem>
                <SelectItem value="json">JSON</SelectItem>
                <SelectItem value="parquet">Parquet</SelectItem>
              </SelectContent>
            </Select>
          </div>
          <div>
            <Label className="text-xs">
              {t('connections.extra.encoding', 'Encoding')}
            </Label>
            <Input
              value={(extra.encoding as string) || 'utf-8'}
              onChange={(e) => setExtra({ encoding: e.target.value })}
            />
          </div>
        </div>
        <div>
          <Label className="text-xs">
            {t('connections.extra.path', 'Đường dẫn')}
          </Label>
          <Input
            value={(extra.path as string) || ''}
            onChange={(e) => setExtra({ path: e.target.value })}
            placeholder={
              extra.storage === 's3'
                ? 's3://landing/customers.csv'
                : '/data/ingest/customers.csv'
            }
          />
          <p className="text-[11px] text-muted-foreground mt-1">
            {extra.storage === 's3'
              ? t('connections.extra.pathHintS3', 'Bucket + key. S3 credentials dùng từ cấu hình MinIO platform.')
              : t('connections.extra.pathHintLocal', 'Đường dẫn TUYỆT ĐỐI trong container dp_api (mount volume hoặc copy vào trước).')}
          </p>
          <p className="text-[11px] text-muted-foreground mt-0.5">
            {t('connections.extra.pathFolderHint', 'Trỏ tới 1 file, hoặc tới thư mục (kết thúc /) để nạp tất cả file cùng định dạng trong đó.')}
          </p>
        </div>
        {extra.format === 'csv' && (
          <div className="grid grid-cols-1 md:grid-cols-3 gap-3">
            <div>
              <Label className="text-xs">
                {t('connections.extra.delimiter', 'Delimiter')}
              </Label>
              <Input
                value={(extra.delimiter as string) || ','}
                onChange={(e) => setExtra({ delimiter: e.target.value })}
                maxLength={4}
              />
            </div>
            <div>
              <Label className="text-xs">
                {t('connections.extra.quoteChar', 'Quote char')}
              </Label>
              <Input
                value={(extra.quote_char as string) || '"'}
                onChange={(e) => setExtra({ quote_char: e.target.value })}
                maxLength={2}
              />
            </div>
            <div className="flex items-end pb-1">
              <label className="flex items-center gap-2 text-xs">
                <Switch
                  checked={(extra.has_header as boolean) ?? true}
                  onCheckedChange={(v) => setExtra({ has_header: v })}
                />
                {t('connections.extra.hasHeader', 'Có dòng header')}
              </label>
            </div>
          </div>
        )}
        {extra.format === 'json' && (
          <div>
            <Label className="text-xs">
              {t('connections.extra.jsonRoot', 'JSON root path (JSONPath)')}
            </Label>
            <Input
              value={(extra.json_root_path as string) || ''}
              onChange={(e) => setExtra({ json_root_path: e.target.value })}
              placeholder="$.data.items"
            />
            <p className="text-[11px] text-muted-foreground mt-1">
              {t('connections.extra.jsonRootHint', 'Để trống nếu response là array gốc.')}
            </p>
          </div>
        )}
      </div>
    );
  }

  if (dbType === 'rest_api') {
    return (
      <div className="space-y-3 rounded-md border border-purple-300/30 bg-purple-50/30 dark:bg-purple-950/10 p-3">
        <p className="text-[11px] font-medium text-purple-700 dark:text-purple-300 uppercase tracking-wide">
          {t('connections.extra.restTitle', 'Cấu hình REST API')}
        </p>
        <div>
          <Label className="text-xs">
            {t('connections.extra.baseUrl', 'Base URL')}
          </Label>
          <Input
            value={(extra.base_url as string) || ''}
            onChange={(e) => setExtra({ base_url: e.target.value })}
            placeholder="https://api.example.com/v1/orders"
          />
        </div>
        <div className="grid grid-cols-1 md:grid-cols-2 gap-3">
          <div>
            <Label className="text-xs">
              {t('connections.extra.authKind', 'Loại auth')}
            </Label>
            <Select
              value={(extra.auth_kind as string) || 'none'}
              onValueChange={(v) => setExtra({ auth_kind: v })}
            >
              <SelectTrigger><SelectValue /></SelectTrigger>
              <SelectContent>
                <SelectItem value="none">Không xác thực</SelectItem>
                <SelectItem value="bearer">Bearer token</SelectItem>
                <SelectItem value="basic">Basic (user:pass)</SelectItem>
                <SelectItem value="api_key">API Key (header)</SelectItem>
              </SelectContent>
            </Select>
          </div>
          {extra.auth_kind === 'api_key' && (
            <div>
              <Label className="text-xs">
                {t('connections.extra.apiKeyHeader', 'Header name')}
              </Label>
              <Input
                value={(extra.api_key_header as string) || 'X-API-Key'}
                onChange={(e) => setExtra({ api_key_header: e.target.value })}
              />
            </div>
          )}
        </div>
        {!!extra.auth_kind && extra.auth_kind !== 'none' && (
          <p className="text-[11px] text-muted-foreground">
            {extra.auth_kind === 'basic'
              ? t('connections.extra.basicHint', 'Trường "password" dưới điền dạng user:pass.')
              : t('connections.extra.tokenHint', 'Trường "password" dưới = token / API key.')}
          </p>
        )}
        <div>
          <Label className="text-xs">
            {t('connections.extra.responsePath', 'Response path (JSONPath)')}
          </Label>
          <Input
            value={(extra.response_path as string) || ''}
            onChange={(e) => setExtra({ response_path: e.target.value })}
            placeholder="$.data.items"
          />
        </div>
        <div className="grid grid-cols-1 md:grid-cols-2 gap-3">
          <div>
            <Label className="text-xs">
              {t('connections.extra.pagination', 'Phân trang')}
            </Label>
            <Select
              value={(extra.pagination_kind as string) || 'none'}
              onValueChange={(v) => setExtra({ pagination_kind: v })}
            >
              <SelectTrigger><SelectValue /></SelectTrigger>
              <SelectContent>
                <SelectItem value="none">Không phân trang</SelectItem>
                <SelectItem value="page">Theo trang (?page=N&size=L)</SelectItem>
              </SelectContent>
            </Select>
          </div>
          <div className="flex items-end pb-1">
            <label className="flex items-center gap-2 text-xs">
              <Switch
                checked={(extra.verify_ssl as boolean) ?? true}
                onCheckedChange={(v) => setExtra({ verify_ssl: v })}
              />
              {t('connections.extra.verifySsl', 'Verify SSL cert')}
            </label>
          </div>
        </div>

        {/* [081 P2] Cấu hình phân trang theo trang — total_pages bắt buộc ≥1
            (SeaTunnel không loop-until-empty an toàn). */}
        {extra.pagination_kind === 'page' && (
          <div className="space-y-3 rounded-md border border-purple-300/40 bg-purple-50/40 dark:bg-purple-950/10 p-3">
            <p className="text-[11px] text-amber-700">
              {t('connections.extra.paginationNote', 'Phải biết trước tổng số trang — hệ thống gọi page=1..N rồi dừng. Không hỗ trợ "đọc tới khi hết" (tránh chạy loạn).')}
            </p>
            <div className="grid grid-cols-2 md:grid-cols-4 gap-2">
              <div>
                <Label className="text-xs">{t('connections.extra.totalPages', 'Tổng số trang')}</Label>
                <NumericInput
                  integer
                  min={1}
                  emptyValue={1}
                  value={(extra.total_pages as number) ?? 1}
                  onValueChange={(v) => setExtra({ total_pages: v ?? 1 })}
                />
              </div>
              <div>
                <Label className="text-xs">{t('connections.extra.pageSize', 'Số dòng/trang')}</Label>
                <NumericInput
                  integer
                  min={1}
                  emptyValue={100}
                  value={(extra.page_size as number) ?? 100}
                  onValueChange={(v) => setExtra({ page_size: v ?? 100 })}
                />
              </div>
              <div>
                <Label className="text-xs">{t('connections.extra.pageParam', 'Param trang')}</Label>
                <Input
                  value={(extra.page_param as string) ?? 'page'}
                  onChange={(e) => setExtra({ page_param: e.target.value })}
                  placeholder="page"
                />
              </div>
              <div>
                <Label className="text-xs">{t('connections.extra.pageSizeParam', 'Param size')}</Label>
                <Input
                  value={(extra.page_size_param as string) ?? 'size'}
                  onChange={(e) => setExtra({ page_size_param: e.target.value })}
                  placeholder="size"
                />
              </div>
            </div>
          </div>
        )}
      </div>
    );
  }

  return null;
}
