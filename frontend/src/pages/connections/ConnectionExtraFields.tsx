// Trường cấu hình riêng cho nguồn không phải RDBMS: tệp, REST API, thư mục
// snapshot qua SSH. Giá trị nằm trong `extra` (JSONB ở BE — xem
// app/schemas/connection.py FileExtra / RestApiExtra / SnapshotFolderExtra).
import type { ReactNode } from 'react';
import { Input } from '@/components/ui/input';
import { NumericInput } from '@/components/ui/numeric-input';
import { Label } from '@/components/ui/label';
import { Switch } from '@/components/ui/switch';
import { CopyButton } from '@/components/ui/copy-button';
import { cn } from '@/lib/utils';

type Extra = Record<string, unknown>;

export interface ExtraFieldProps {
  extra: Extra;
  setExtra: (patch: Extra) => void;
  errors: Record<string, string | undefined>;
}

/** Nhóm nút chọn một — rõ ràng hơn dropdown khi chỉ có 2–4 lựa chọn. */
export function Segmented<T extends string>({
  value,
  options,
  onChange,
  ariaLabel,
}: {
  value: T;
  options: { value: T; label: string }[];
  onChange: (v: T) => void;
  ariaLabel: string;
}) {
  return (
    <div role="radiogroup" aria-label={ariaLabel} className="inline-flex flex-wrap rounded-md border bg-muted/40 p-0.5">
      {options.map((o) => {
        const active = o.value === value;
        return (
          <button
            key={o.value}
            type="button"
            role="radio"
            aria-checked={active}
            onClick={() => onChange(o.value)}
            className={cn(
              'min-h-8 rounded px-3 text-sm transition-colors focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring',
              active ? 'bg-background font-medium text-foreground shadow-sm' : 'text-muted-foreground hover:text-foreground',
            )}
          >
            {o.label}
          </button>
        );
      })}
    </div>
  );
}

export function Field({
  label,
  required,
  hint,
  error,
  className,
  htmlFor,
  children,
}: {
  label: string;
  required?: boolean;
  hint?: ReactNode;
  error?: string;
  className?: string;
  htmlFor?: string;
  children: ReactNode;
}) {
  return (
    <div className={cn('space-y-1.5', className)}>
      <Label htmlFor={htmlFor} className="text-sm font-medium">
        {label}
        {required ? <span className="ml-0.5 text-destructive" aria-hidden>*</span> : (
          <span className="ml-1.5 text-xs font-normal text-muted-foreground">(tùy chọn)</span>
        )}
      </Label>
      {children}
      {error ? (
        <p role="alert" className="text-xs font-medium text-destructive">{error}</p>
      ) : hint ? (
        <p className="text-xs leading-relaxed text-muted-foreground">{hint}</p>
      ) : null}
    </div>
  );
}

const str = (v: unknown, d = '') => (typeof v === 'string' ? v : d);

export function FileFields({ extra, setExtra, errors }: ExtraFieldProps) {
  const storage = str(extra.storage, 'local') as 'local' | 's3';
  const format = str(extra.format, 'csv') as 'csv' | 'json' | 'parquet';
  return (
    <div className="space-y-4">
      <div className="grid gap-4 sm:grid-cols-2">
        <Field label="Nơi lưu tệp" required>
          <Segmented
            ariaLabel="Nơi lưu tệp"
            value={storage}
            onChange={(v) => setExtra({ storage: v })}
            options={[
              { value: 'local', label: 'Máy chủ SeaTunnel' },
              { value: 's3', label: 'MinIO / S3' },
            ]}
          />
        </Field>
        <Field label="Định dạng" required>
          <Segmented
            ariaLabel="Định dạng tệp"
            value={format}
            onChange={(v) => setExtra({ format: v })}
            options={[
              { value: 'csv', label: 'CSV' },
              { value: 'json', label: 'JSON' },
              { value: 'parquet', label: 'Parquet' },
            ]}
          />
        </Field>
      </div>
      <Field
        label="Đường dẫn"
        required
        htmlFor="extra-path"
        error={errors.path}
        hint={
          storage === 's3'
            ? 'Dạng s3://bucket/đường/dẫn/tệp.csv. Dùng thông tin truy cập MinIO của nền tảng. Kết thúc bằng / để nạp cả thư mục.'
            : 'Đường dẫn tuyệt đối trên máy chạy SeaTunnel (không phải máy của bạn). Kết thúc bằng / để nạp mọi tệp cùng định dạng trong thư mục.'
        }
      >
        <Input
          id="extra-path"
          className="font-mono"
          value={str(extra.path)}
          onChange={(e) => setExtra({ path: e.target.value })}
          placeholder={storage === 's3' ? 's3://landing/khach_hang.csv' : '/data/ingest/khach_hang.csv'}
          aria-invalid={!!errors.path}
        />
      </Field>
      {format === 'csv' && (
        <div className="grid gap-4 sm:grid-cols-3">
          <Field label="Ký tự phân tách" required>
            <Input
              className="font-mono"
              value={str(extra.delimiter, ',')}
              onChange={(e) => setExtra({ delimiter: e.target.value })}
              maxLength={4}
            />
          </Field>
          <Field label="Ký tự bao chuỗi" required>
            <Input
              className="font-mono"
              value={str(extra.quote_char, '"')}
              onChange={(e) => setExtra({ quote_char: e.target.value })}
              maxLength={2}
            />
          </Field>
          <Field label="Mã hóa ký tự" required>
            <Input value={str(extra.encoding, 'utf-8')} onChange={(e) => setExtra({ encoding: e.target.value })} />
          </Field>
          <label className="flex items-center gap-2 text-sm sm:col-span-3">
            <Switch
              checked={(extra.has_header as boolean) ?? true}
              onCheckedChange={(v) => setExtra({ has_header: v })}
            />
            Dòng đầu tiên là tên cột
          </label>
        </div>
      )}
      {format === 'json' && (
        <Field label="Đường dẫn tới mảng bản ghi (JSONPath)" hint="Để trống nếu tệp là một mảng JSON ở gốc.">
          <Input
            className="font-mono"
            value={str(extra.json_root_path)}
            onChange={(e) => setExtra({ json_root_path: e.target.value })}
            placeholder="$.data.items"
          />
        </Field>
      )}
    </div>
  );
}

export function RestEndpointFields({ extra, setExtra, errors }: ExtraFieldProps) {
  const paging = str(extra.pagination_kind, 'none') as 'none' | 'page';
  return (
    <div className="space-y-4">
      <Field label="URL endpoint (GET)" required htmlFor="extra-url" error={errors.base_url}
        hint="Hệ thống gọi đúng URL này bằng phương thức GET và đọc phản hồi JSON.">
        <Input
          id="extra-url"
          className="font-mono"
          value={str(extra.base_url)}
          onChange={(e) => setExtra({ base_url: e.target.value })}
          placeholder="https://api.example.com/v1/orders"
          aria-invalid={!!errors.base_url}
        />
      </Field>
      <Field label="Đường dẫn tới mảng bản ghi (JSONPath)" hint="Để trống nếu phản hồi là một mảng JSON ở gốc.">
        <Input
          className="font-mono"
          value={str(extra.response_path)}
          onChange={(e) => setExtra({ response_path: e.target.value })}
          placeholder="$.data.items"
        />
      </Field>
      <Field label="Phân trang" required>
        <Segmented
          ariaLabel="Phân trang"
          value={paging}
          onChange={(v) => setExtra({ pagination_kind: v, total_pages: v === 'page' ? Math.max(1, Number(extra.total_pages) || 1) : 0 })}
          options={[
            { value: 'none', label: 'Không phân trang' },
            { value: 'page', label: 'Theo số trang' },
          ]}
        />
      </Field>
      {paging === 'page' && (
        <div className="space-y-3 rounded-md border bg-muted/30 p-3">
          <p className="text-xs text-muted-foreground">
            Hệ thống gọi <code className="font-mono">?{str(extra.page_param, 'page')}=1…N&amp;{str(extra.page_size_param, 'size')}={String(extra.page_size ?? 100)}</code> rồi dừng — cần biết trước tổng số trang.
          </p>
          <div className="grid grid-cols-2 gap-3 md:grid-cols-4">
            <Field label="Tổng số trang" required>
              <NumericInput integer min={1} emptyValue={1} value={(extra.total_pages as number) || 1}
                onValueChange={(v) => setExtra({ total_pages: v ?? 1 })} />
            </Field>
            <Field label="Số dòng mỗi trang" required>
              <NumericInput integer min={1} emptyValue={100} value={(extra.page_size as number) ?? 100}
                onValueChange={(v) => setExtra({ page_size: v ?? 100 })} />
            </Field>
            <Field label="Tham số trang" required>
              <Input className="font-mono" value={str(extra.page_param, 'page')} onChange={(e) => setExtra({ page_param: e.target.value })} />
            </Field>
            <Field label="Tham số cỡ trang" required>
              <Input className="font-mono" value={str(extra.page_size_param, 'size')} onChange={(e) => setExtra({ page_size_param: e.target.value })} />
            </Field>
          </div>
        </div>
      )}
      <label className="flex items-center gap-2 text-sm">
        <Switch checked={(extra.verify_ssl as boolean) ?? true} onCheckedChange={(v) => setExtra({ verify_ssl: v })} />
        Xác minh chứng chỉ HTTPS
      </label>
    </div>
  );
}

export const REST_AUTH_OPTIONS = [
  { value: 'none', label: 'Không' },
  { value: 'bearer', label: 'Bearer token' },
  { value: 'api_key', label: 'API key' },
  { value: 'basic', label: 'Basic' },
] as const;

export function restSecretLabel(authKind: string): { label: string; placeholder: string; hint: string } {
  if (authKind === 'basic') {
    return { label: 'Tài khoản và mật khẩu', placeholder: 'user:matkhau', hint: 'Nhập theo dạng user:matkhau.' };
  }
  if (authKind === 'api_key') {
    return { label: 'API key', placeholder: 'Dán API key', hint: 'Gửi trong header bên trên ở mỗi lần gọi.' };
  }
  return { label: 'Bearer token', placeholder: 'Dán token', hint: 'Gửi dạng Authorization: Bearer <token>.' };
}

export function SnapshotFields({ extra, setExtra, errors }: ExtraFieldProps) {
  const cmd = 'ssh-keyscan -t ed25519 <máy chủ> | ssh-keygen -lf -';
  return (
    <div className="space-y-4">
      <Field label="Thư mục gốc chứa snapshot" required htmlFor="extra-base" error={errors.remote_base_path}
        hint="Thư mục chứa các thư mục snapshot theo thời điểm, đọc qua SFTP (Linux hoặc Windows OpenSSH).">
        <Input
          id="extra-base"
          className="font-mono"
          value={str(extra.remote_base_path)}
          onChange={(e) => setExtra({ remote_base_path: e.target.value })}
          placeholder="/data/exports hoặc D:\\exports"
          aria-invalid={!!errors.remote_base_path}
        />
      </Field>
      <Field
        label="SSH fingerprint"
        required
        htmlFor="extra-fp"
        error={errors.ssh_fingerprint}
        hint={
          <span className="inline-flex flex-wrap items-center gap-1">
            Lấy bằng lệnh <code className="rounded bg-muted px-1 font-mono">{cmd}</code>
            <CopyButton value={cmd} label="Sao chép lệnh" />
          </span>
        }
      >
        <Input
          id="extra-fp"
          className="font-mono"
          value={str(extra.ssh_fingerprint)}
          onChange={(e) => setExtra({ ssh_fingerprint: e.target.value.trim() })}
          placeholder="SHA256:AbC123…"
          aria-invalid={!!errors.ssh_fingerprint}
        />
      </Field>
      <SnapshotFileContract extra={extra} setExtra={setExtra} errors={errors} />
    </div>
  );
}

const DELIMITERS = [
  { value: '|', label: '| (gạch đứng)' },
  { value: ';', label: '; (chấm phẩy)' },
  { value: ',', label: ', (phẩy)' },
  { value: '\t', label: 'Tab' },
];
const ENCODINGS = ['utf-8-sig', 'utf-8', 'cp1258', 'latin-1'];
const DEFAULT_METADATA_FILE = 'information_schema_columns.csv';

/** How the source writes its folders. Defaults are the first source's
 *  convention, so most connections never open this. */
function SnapshotFileContract({ extra, setExtra, errors }: ExtraFieldProps) {
  const metadataFile = extra.metadata_file === undefined ? DEFAULT_METADATA_FILE : str(extra.metadata_file);
  const hasMetadata = metadataFile !== '';
  const delimiter = extra.delimiter === undefined ? '|' : str(extra.delimiter);
  const encoding = extra.encoding === undefined ? 'utf-8-sig' : str(extra.encoding);
  const folderFormat = extra.folder_format === undefined ? '%Y%m%d_%H%M%S' : str(extra.folder_format);
  const select = 'h-9 w-full rounded-md border bg-background px-2 text-sm';
  return (
    <details className="rounded-md border px-3 py-2">
      <summary className="cursor-pointer select-none text-sm font-medium">Quy ước file (nâng cao)</summary>
      <div className="mt-3 grid gap-3 sm:grid-cols-2">
        <label className="col-span-full flex items-center gap-2 text-sm">
          <input
            type="checkbox"
            checked={hasMetadata}
            onChange={(e) => setExtra({ metadata_file: e.target.checked ? DEFAULT_METADATA_FILE : '' })}
          />
          Mỗi thư mục có file mô tả cột (metadata)
        </label>
        {hasMetadata ? (
          <Field label="Tên file metadata" htmlFor="extra-meta" error={errors.metadata_file}
            hint="Export của information_schema.columns.">
            <Input id="extra-meta" className="font-mono" value={metadataFile}
              onChange={(e) => setExtra({ metadata_file: e.target.value })} />
          </Field>
        ) : (
          <p className="col-span-full text-xs text-muted-foreground">
            Mỗi file .csv là một bảng; cột lấy từ dòng tiêu đề, kiểu văn bản.
          </p>
        )}
        <Field label="Ký tự phân cách" htmlFor="extra-delim" error={errors.delimiter}>
          <select id="extra-delim" className={select} value={delimiter}
            onChange={(e) => setExtra({ delimiter: e.target.value })}>
            {DELIMITERS.map((d) => <option key={d.value} value={d.value}>{d.label}</option>)}
          </select>
        </Field>
        <Field label="Bảng mã" htmlFor="extra-enc" error={errors.encoding}>
          <select id="extra-enc" className={select} value={encoding}
            onChange={(e) => setExtra({ encoding: e.target.value })}>
            {ENCODINGS.map((v) => <option key={v} value={v}>{v}</option>)}
          </select>
        </Field>
        <Field label="Giá trị NULL" htmlFor="extra-null" error={errors.null_marker}>
          <Input id="extra-null" className="font-mono"
            value={extra.null_marker === undefined ? '\\N' : str(extra.null_marker)}
            onChange={(e) => setExtra({ null_marker: e.target.value })} />
        </Field>
        <Field label="Định dạng tên thư mục" htmlFor="extra-folder" error={errors.folder_format}
          hint="Mã strftime, vd %Y%m%d_%H%M%S → 20261201_080000.">
          <Input id="extra-folder" className="font-mono" value={folderFormat}
            onChange={(e) => setExtra({ folder_format: e.target.value })} />
        </Field>
      </div>
    </details>
  );
}
