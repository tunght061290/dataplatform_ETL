// Danh mục các loại nguồn mà nền tảng ĐÃ hỗ trợ đầu-cuối (kiểm tra kết nối →
// quét danh mục/khai báo schema → sinh job SeaTunnel → nạp vào Iceberg).
//
// Chỉ những loại có ở đây mới được tạo mới trên giao diện. Các loại khác còn
// trong DB_TYPES (starrocks, singlestore, s3, mongodb) chỉ để hiển thị kết nối
// cũ — backend không có crawler/codegen cho chúng nên không cho tạo mới.
//
// Mỗi loại mô tả đủ để form tự đổi nhãn, gợi ý, giá trị mặc định và danh sách
// "Cần chuẩn bị" — người dùng chọn loại là thấy ngay phải nhập gì.
import {
  Database,
  FileSpreadsheet,
  FolderSync,
  Globe,
  type LucideIcon,
} from 'lucide-react';
import type { DbType } from '@/types/connection';

export type SourceKind = 'database' | 'file' | 'rest_api' | 'snapshot';
export type SourceGroup = 'database' | 'file_api';

export interface SourceTypeSpec {
  dbType: DbType;
  label: string;
  /** Một dòng mô tả trên thẻ chọn loại. */
  tagline: string;
  group: SourceGroup;
  kind: SourceKind;
  icon: LucideIcon;
  /** Lớp màu Tailwind cho icon + nền chip. */
  accent: string;
  chip: string;
  /** Viết tắt 2 ký tự cho bảng danh sách. */
  abbr: string;
  defaultPort: number;
  hostPlaceholder?: string;
  /** Nhãn ô cơ sở dữ liệu — mỗi hệ gọi một kiểu (Service name, Database…). */
  databaseLabel?: string;
  databasePlaceholder?: string;
  databaseHint?: string;
  databaseRequired?: boolean;
  usernamePlaceholder?: string;
  /** Những thứ người dùng cần có trong tay trước khi điền form. */
  prerequisites: string[];
  /** Chế độ nạp mà loại nguồn này hỗ trợ trong wizard pipeline. */
  modes: ('full_load' | 'incremental' | 'snapshot')[];
  /** Dựng chuỗi kết nối để người dùng soát lại trước khi kiểm tra. */
  preview?: (v: { host?: string; port?: number; database?: string }) => string;
}

const hostOr = (h?: string) => (h && h.trim()) || '<máy chủ>';
const portOr = (p: number | undefined, d: number) => (p && p > 0 ? p : d);

export const SOURCE_TYPES: SourceTypeSpec[] = [
  {
    dbType: 'oracle',
    label: 'Oracle',
    tagline: 'Hệ nghiệp vụ lõi, ERP, billing',
    group: 'database',
    kind: 'database',
    icon: Database,
    accent: 'text-red-600 dark:text-red-400',
    chip: 'bg-red-500/15 text-red-700 dark:text-red-300',
    abbr: 'OR',
    defaultPort: 1521,
    hostPlaceholder: '10.1.14.44 hoặc oracle.noibo.vn',
    databaseLabel: 'Service name',
    databasePlaceholder: 'ORCLPDB1',
    databaseHint: "Dùng SERVICE_NAME, không phải SID. Xem bằng: SELECT sys_context('USERENV','SERVICE_NAME') FROM dual",
    databaseRequired: true,
    usernamePlaceholder: 'ETL_READER',
    prerequisites: [
      'Địa chỉ máy chủ và cổng listener (mặc định 1521)',
      'Service name của database (không phải SID)',
      'Tài khoản có CREATE SESSION và quyền SELECT trên các bảng cần lấy',
      'Firewall cho phép máy chủ ETL truy cập cổng listener',
    ],
    modes: ['full_load', 'incremental'],
    preview: (v) =>
      `jdbc:oracle:thin:@${hostOr(v.host)}:${portOr(v.port, 1521)}/${v.database || '<service_name>'}`,
  },
  {
    dbType: 'postgresql',
    label: 'PostgreSQL',
    tagline: 'Ứng dụng nội bộ, OLTP',
    group: 'database',
    kind: 'database',
    icon: Database,
    accent: 'text-sky-600 dark:text-sky-400',
    chip: 'bg-sky-500/15 text-sky-700 dark:text-sky-300',
    abbr: 'PG',
    defaultPort: 5432,
    hostPlaceholder: 'pg.noibo.vn',
    databaseLabel: 'Database',
    databasePlaceholder: 'app_db',
    databaseHint: 'Mỗi kết nối PostgreSQL đọc một database; các schema bên trong sẽ được quét tự động.',
    databaseRequired: true,
    usernamePlaceholder: 'etl_reader',
    prerequisites: [
      'Địa chỉ máy chủ và cổng (mặc định 5432)',
      'Tên database cần lấy dữ liệu',
      'Tài khoản có CONNECT, USAGE trên schema và SELECT trên bảng',
      'pg_hba.conf cho phép IP máy chủ ETL',
    ],
    modes: ['full_load', 'incremental'],
    preview: (v) =>
      `jdbc:postgresql://${hostOr(v.host)}:${portOr(v.port, 5432)}/${v.database || '<database>'}`,
  },
  {
    dbType: 'mysql',
    label: 'MySQL',
    tagline: 'Ứng dụng nghiệp vụ, web',
    group: 'database',
    kind: 'database',
    icon: Database,
    accent: 'text-orange-600 dark:text-orange-400',
    chip: 'bg-orange-500/15 text-orange-700 dark:text-orange-300',
    abbr: 'MY',
    defaultPort: 3306,
    hostPlaceholder: 'mysql.noibo.vn',
    databaseLabel: 'Database',
    databasePlaceholder: 'Để trống = mọi database được cấp quyền',
    databaseHint: 'Điền tên database để chỉ quét database đó; để trống để quét mọi database tài khoản được đọc.',
    databaseRequired: false,
    usernamePlaceholder: 'etl_reader',
    prerequisites: [
      'Địa chỉ máy chủ và cổng (mặc định 3306)',
      'Tài khoản có quyền SELECT trên database cần lấy',
      'Tài khoản được phép đăng nhập từ IP máy chủ ETL (user@\'ip\')',
    ],
    modes: ['full_load', 'incremental'],
    preview: (v) =>
      `jdbc:mysql://${hostOr(v.host)}:${portOr(v.port, 3306)}/${v.database || ''}`,
  },
  {
    dbType: 'sqlserver',
    label: 'SQL Server',
    tagline: 'Hệ sinh thái Microsoft',
    group: 'database',
    kind: 'database',
    icon: Database,
    accent: 'text-blue-600 dark:text-blue-400',
    chip: 'bg-blue-500/15 text-blue-700 dark:text-blue-300',
    abbr: 'MS',
    defaultPort: 1433,
    hostPlaceholder: 'mssql.noibo.vn',
    databaseLabel: 'Database',
    databasePlaceholder: 'SalesDB',
    databaseHint: 'Mỗi kết nối SQL Server đọc một database.',
    databaseRequired: true,
    usernamePlaceholder: 'etl_reader',
    prerequisites: [
      'Địa chỉ máy chủ và cổng TCP (mặc định 1433, đã bật TCP/IP)',
      'Tên database cần lấy dữ liệu',
      'Tài khoản SQL Server Authentication (không hỗ trợ Windows Authentication)',
      'Tài khoản thuộc db_datareader hoặc có SELECT trên bảng',
    ],
    modes: ['full_load', 'incremental'],
    preview: (v) =>
      `jdbc:sqlserver://${hostOr(v.host)}:${portOr(v.port, 1433)};databaseName=${v.database || '<database>'}`,
  },
  {
    dbType: 'file',
    label: 'Tệp dữ liệu',
    tagline: 'CSV, JSON, Parquet trên máy chủ hoặc MinIO',
    group: 'file_api',
    kind: 'file',
    icon: FileSpreadsheet,
    accent: 'text-emerald-600 dark:text-emerald-400',
    chip: 'bg-emerald-500/15 text-emerald-700 dark:text-emerald-300',
    abbr: 'FI',
    defaultPort: 0,
    prerequisites: [
      'Đường dẫn tệp/thư mục trên máy chạy SeaTunnel, hoặc s3://bucket/key trên MinIO của nền tảng',
      'Định dạng tệp: CSV, JSON hoặc Parquet',
      'Với CSV: ký tự phân tách và có/không dòng tiêu đề',
    ],
    modes: ['full_load'],
  },
  {
    dbType: 'rest_api',
    label: 'REST API',
    tagline: 'Endpoint GET trả JSON',
    group: 'file_api',
    kind: 'rest_api',
    icon: Globe,
    accent: 'text-violet-600 dark:text-violet-400',
    chip: 'bg-violet-500/15 text-violet-700 dark:text-violet-300',
    abbr: 'AP',
    defaultPort: 0,
    prerequisites: [
      'URL endpoint (GET) trả về JSON',
      'Token / API key / tài khoản nếu API yêu cầu xác thực',
      'JSONPath tới mảng bản ghi (vd $.data.items) nếu không phải mảng gốc',
      'Tổng số trang nếu API phân trang',
    ],
    modes: ['full_load'],
  },
  {
    dbType: 'snapshot_folder',
    label: 'Snapshot qua SSH',
    tagline: 'Thư mục snapshot theo thời điểm, đọc qua SFTP',
    group: 'file_api',
    kind: 'snapshot',
    icon: FolderSync,
    accent: 'text-teal-600 dark:text-teal-400',
    chip: 'bg-teal-500/15 text-teal-700 dark:text-teal-300',
    abbr: 'SH',
    defaultPort: 22,
    hostPlaceholder: 'fileserver.noibo.vn',
    usernamePlaceholder: 'etl_ssh',
    prerequisites: [
      'Máy chủ Windows có OpenSSH, tài khoản và mật khẩu SSH',
      'Thư mục gốc chứa các folder snapshot theo thời điểm',
      'Mỗi snapshot có tệp information_schema_columns.csv (phân tách bằng |)',
      'SSH fingerprint SHA256 của máy chủ (chống giả mạo)',
    ],
    modes: ['snapshot'],
  },
];

export const CREATABLE_DB_TYPES: DbType[] = SOURCE_TYPES.map((s) => s.dbType);

/** Nguồn dùng được trong wizard pipeline batch. thư mục snapshot có luồng tạo
 * riêng (nút "Pipeline snapshot"); loại cũ không có crawler/codegen. */
export const WIZARD_SOURCE_TYPES: DbType[] = ['oracle', 'postgresql', 'mysql', 'sqlserver', 'file', 'rest_api'];

const BY_TYPE = new Map(SOURCE_TYPES.map((s) => [s.dbType, s]));

/** Kết nối cũ có thể thuộc loại không còn tạo mới được — vẫn cần nhãn để hiển thị. */
const LEGACY: Partial<Record<DbType, Pick<SourceTypeSpec, 'label' | 'abbr' | 'chip'>>> = {
  starrocks: { label: 'StarRocks', abbr: 'SR', chip: 'bg-rose-500/15 text-rose-700 dark:text-rose-300' },
  singlestore: { label: 'SingleStore', abbr: 'S2', chip: 'bg-fuchsia-500/15 text-fuchsia-700 dark:text-fuchsia-300' },
  s3: { label: 'S3 / MinIO', abbr: 'S3', chip: 'bg-amber-500/15 text-amber-700 dark:text-amber-300' },
  mongodb: { label: 'MongoDB', abbr: 'MG', chip: 'bg-green-500/15 text-green-700 dark:text-green-300' },
};

export function sourceSpec(dbType: DbType): SourceTypeSpec | undefined {
  return BY_TYPE.get(dbType);
}

export function sourceLabel(dbType: DbType): string {
  return BY_TYPE.get(dbType)?.label ?? LEGACY[dbType]?.label ?? dbType;
}

export function sourceChip(dbType: DbType): { abbr: string; chip: string } {
  const s = BY_TYPE.get(dbType) ?? LEGACY[dbType];
  return { abbr: s?.abbr ?? dbType.slice(0, 2).toUpperCase(), chip: s?.chip ?? 'bg-muted text-muted-foreground' };
}

export const MODE_LABEL: Record<SourceTypeSpec['modes'][number], string> = {
  full_load: 'Nạp toàn bộ',
  incremental: 'Nạp tăng dần',
  snapshot: 'Nạp theo snapshot',
};
