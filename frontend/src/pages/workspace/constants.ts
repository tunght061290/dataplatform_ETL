// Mock PII column names — khớp default `PII_COLUMNS` ở backend
// (`backend/app/core/config.py`).  Phase 4.2 sẽ thay bằng OM tags từ Catalog.
export const FE_PII_COLUMNS = new Set([
  'email',
  'phone',
  'cccd',
  'full_name',
  'address',
  'salary',
]);

export const isPiiColumn = (name: string) => FE_PII_COLUMNS.has(name.toLowerCase());

export const MAX_TABS = 10;
// [2026-05-29] UNION both catalogs so the schema browser shows every zone:
//   • 'iceberg' src  — Iceberg/Lakekeeper tables (raw zone, ingest landing).
//                      SQL must use iceberg_catalog.<schema>.<table>.
//   • 'starrocks' src — StarRocks internal tables (mart zone, transform output).
//                      SQL uses <schema>.<table> (no catalog prefix).
// The extra `src` column (col[0]) tells SchemaExplorer which prefix to use
// when inserting SELECT statements or building autocomplete suggestions.
// `ordinal_position` MUST be projected: after UNION ALL, StarRocks resolves
// ORDER BY only against output columns, so ordering by an unprojected
// `ordinal_position` fails with "Column cannot be resolved" (error 1064).
// SchemaExplorer destructures only the first 5 columns, so the trailing
// ordinal_position is ignored downstream.
//
// [PERF 2026-06-02] Iceberg part dùng information_schema.TABLES (KHÔNG .columns).
// Lý do: `iceberg_catalog.information_schema.columns` ép StarRocks đọc schema
// CỘT của MỌI bảng trong TOÀN catalog (daily/staging/rawdata/warehouse ~525
// bảng) trước khi lọc WHERE → ~33s cold > axios timeout 30s → panel quay mãi +
// query dài còn làm rớt PG conn (ghi history fail). .tables chỉ liệt kê tên bảng
// → ~1s. Cột của bảng raw/mart sẽ load lazy khi user mở bảng (raw hiện rỗng tới
// khi ingest chạy). col/dtype để '' (SchemaExplorer bỏ qua cột rỗng).
// The Iceberg half lists every ingest namespace (`raw_daily` since
// 2026-09-27, legacy `raw`), not the literal `raw`.
export function schemaIntrospectSql(ingestNamespaces: string[]): string {
  const names = [...ingestNamespaces, 'mart']
    .filter((n) => /^[A-Za-z0-9_]+$/.test(n))
    .map((n) => `'${n}'`)
    .join(', ');
  return SCHEMA_INTROSPECT_SQL.replace("('raw', 'mart')", `(${names})`);
}

export const SCHEMA_INTROSPECT_SQL = `
SELECT 'iceberg' AS src, table_schema, table_name, '' AS column_name, '' AS data_type, 0 AS ordinal_position
FROM iceberg_catalog.information_schema.tables
WHERE table_schema IN ('raw', 'mart')
UNION ALL
SELECT 'starrocks' AS src, table_schema, table_name, column_name, data_type, ordinal_position
FROM information_schema.columns
WHERE table_schema NOT IN ('information_schema', '_statistics_', 'sys')
ORDER BY src, table_schema, table_name, ordinal_position
LIMIT 5000
`.trim();
