/**
 * Câu lệnh lấy metadata cho phía nguồn, theo từng loại DB.
 *
 * Loader chỉ hiểu tên kiểu PostgreSQL: mọi tên kiểu khác bị từ chối ở bước
 * kiểm tra snapshot. Các câu lệnh dưới đây ánh xạ sẵn để phía nguồn chỉ việc
 * chạy và gửi kết quả.
 */

export const SOURCE_DB_TYPES = ['postgres', 'mysql', 'sqlserver', 'oracle'] as const;

export type SourceDbType = (typeof SOURCE_DB_TYPES)[number];

export const SOURCE_DB_LABELS: Record<SourceDbType, string> = {
  postgres: 'PostgreSQL',
  mysql: 'MySQL / MariaDB',
  sqlserver: 'SQL Server',
  oracle: 'Oracle',
};

/** Schema mặc định mà mỗi loại DB hay dùng. */
export const SOURCE_DB_DEFAULT_SCHEMA: Record<SourceDbType, string> = {
  postgres: 'public',
  mysql: '',
  sqlserver: 'dbo',
  oracle: '',
};

const postgresSql = (schema: string) => `-- PostgreSQL: information_schema đã đúng chuẩn, chỉ cần xuất ra file.
COPY (
  SELECT table_schema, table_name, ordinal_position, column_name,
         data_type, udt_name, character_maximum_length,
         numeric_precision, numeric_scale, datetime_precision
  FROM information_schema.columns
  WHERE table_schema = '${schema}'
  ORDER BY table_name, ordinal_position
) TO STDOUT WITH (FORMAT csv, DELIMITER '|', HEADER true, NULL '\\N', QUOTE '"');`;

const mysqlSql = (schema: string) => `-- MySQL/MariaDB: ánh xạ tên kiểu sang PostgreSQL.
-- tinyint -> smallint (KHÔNG map sang boolean: nguồn xuất 0/1, loader chỉ nhận t/f).
SELECT TABLE_SCHEMA AS table_schema, TABLE_NAME AS table_name,
       ORDINAL_POSITION AS ordinal_position, COLUMN_NAME AS column_name,
       CASE DATA_TYPE
         WHEN 'tinyint' THEN 'smallint'   WHEN 'smallint'   THEN 'smallint'
         WHEN 'mediumint' THEN 'integer'  WHEN 'int'        THEN 'integer'
         WHEN 'bigint' THEN 'bigint'      WHEN 'decimal'    THEN 'numeric'
         WHEN 'float' THEN 'real'         WHEN 'double'     THEN 'double precision'
         WHEN 'date' THEN 'date'          WHEN 'time'       THEN 'time without time zone'
         WHEN 'datetime' THEN 'timestamp without time zone'
         WHEN 'timestamp' THEN 'timestamp without time zone'
         WHEN 'char' THEN 'character varying'
         WHEN 'varchar' THEN 'character varying'
         ELSE 'text'
       END AS data_type,
       '' AS udt_name,
       CHARACTER_MAXIMUM_LENGTH AS character_maximum_length,
       NUMERIC_PRECISION AS numeric_precision,
       NUMERIC_SCALE AS numeric_scale,
       DATETIME_PRECISION AS datetime_precision
FROM information_schema.COLUMNS
WHERE TABLE_SCHEMA = '${schema || '<ten_database>'}'
ORDER BY TABLE_NAME, ORDINAL_POSITION;`;

const sqlserverSql = (schema: string) => `-- SQL Server: ánh xạ tên kiểu sang PostgreSQL.
-- bit -> smallint vì nguồn xuất 0/1, loader chỉ nhận t/f cho boolean.
SELECT TABLE_SCHEMA AS table_schema, TABLE_NAME AS table_name,
       ORDINAL_POSITION AS ordinal_position, COLUMN_NAME AS column_name,
       CASE DATA_TYPE
         WHEN 'tinyint' THEN 'smallint'  WHEN 'smallint' THEN 'smallint'
         WHEN 'bit' THEN 'smallint'      WHEN 'int'      THEN 'integer'
         WHEN 'bigint' THEN 'bigint'
         WHEN 'decimal' THEN 'numeric'   WHEN 'numeric'  THEN 'numeric'
         WHEN 'money' THEN 'numeric'     WHEN 'smallmoney' THEN 'numeric'
         WHEN 'real' THEN 'real'         WHEN 'float'    THEN 'double precision'
         WHEN 'date' THEN 'date'         WHEN 'time'     THEN 'time without time zone'
         WHEN 'datetime' THEN 'timestamp without time zone'
         WHEN 'datetime2' THEN 'timestamp without time zone'
         WHEN 'smalldatetime' THEN 'timestamp without time zone'
         WHEN 'datetimeoffset' THEN 'timestamp with time zone'
         WHEN 'char' THEN 'character varying'
         WHEN 'nchar' THEN 'character varying'
         WHEN 'varchar' THEN 'character varying'
         WHEN 'nvarchar' THEN 'character varying'
         ELSE 'text'
       END AS data_type,
       '' AS udt_name,
       CHARACTER_MAXIMUM_LENGTH AS character_maximum_length,
       NUMERIC_PRECISION AS numeric_precision,
       NUMERIC_SCALE AS numeric_scale,
       DATETIME_PRECISION AS datetime_precision
FROM INFORMATION_SCHEMA.COLUMNS
WHERE TABLE_SCHEMA = '${schema}'
ORDER BY TABLE_NAME, ORDINAL_POSITION;`;

const oracleSql = (schema: string) => `-- Oracle: không có information_schema, lấy từ ALL_TAB_COLUMNS.
-- DATE của Oracle CÓ phần giờ nên phải map sang timestamp, không phải date.
-- File gửi đi vẫn phải đặt tên information_schema_columns.csv.
SELECT OWNER AS table_schema, TABLE_NAME AS table_name,
       COLUMN_ID AS ordinal_position, COLUMN_NAME AS column_name,
       CASE
         WHEN DATA_TYPE IN ('VARCHAR2','NVARCHAR2','CHAR','NCHAR') THEN 'character varying'
         WHEN DATA_TYPE IN ('CLOB','NCLOB','LONG') THEN 'text'
         WHEN DATA_TYPE = 'BINARY_FLOAT' THEN 'real'
         WHEN DATA_TYPE = 'BINARY_DOUBLE' THEN 'double precision'
         WHEN DATA_TYPE = 'DATE' THEN 'timestamp without time zone'
         WHEN DATA_TYPE LIKE 'TIMESTAMP%WITH TIME ZONE' THEN 'timestamp with time zone'
         WHEN DATA_TYPE LIKE 'TIMESTAMP%' THEN 'timestamp without time zone'
         WHEN DATA_TYPE = 'NUMBER' AND NVL(DATA_SCALE, -1) = 0 AND DATA_PRECISION <= 4 THEN 'smallint'
         WHEN DATA_TYPE = 'NUMBER' AND NVL(DATA_SCALE, -1) = 0 AND DATA_PRECISION <= 9 THEN 'integer'
         WHEN DATA_TYPE = 'NUMBER' AND NVL(DATA_SCALE, -1) = 0 AND DATA_PRECISION <= 18 THEN 'bigint'
         WHEN DATA_TYPE IN ('NUMBER','FLOAT') THEN 'numeric'
         ELSE 'text'
       END AS data_type,
       '' AS udt_name,
       CHAR_LENGTH AS character_maximum_length,
       DATA_PRECISION AS numeric_precision,
       DATA_SCALE AS numeric_scale,
       6 AS datetime_precision
FROM ALL_TAB_COLUMNS
WHERE OWNER = '${(schema || '<TEN_OWNER>').toUpperCase()}'
ORDER BY TABLE_NAME, COLUMN_ID;`;

export function metadataSql(dbType: SourceDbType, schema: string): string {
  const value = schema.trim();
  if (dbType === 'mysql') return mysqlSql(value);
  if (dbType === 'sqlserver') return sqlserverSql(value || 'dbo');
  if (dbType === 'oracle') return oracleSql(value);
  return postgresSql(value || 'public');
}

interface RequirementsInput {
  dbType: SourceDbType;
  schema: string;
  windowsText: string;
}

/** Bốn quy ước phía nguồn phải tuân thủ, kèm câu lệnh lấy metadata. */
export function sourceRequirements({
  dbType,
  schema,
  windowsText,
}: RequirementsInput): string {
  return [
    `1. Mỗi lô = 1 thư mục tên <YYYYMMDD>_<HHMMSS>, đẩy vào thư mục gốc đã cấp.`,
    `   Giờ giao đã thống nhất: ${windowsText}`,
    ``,
    `2. Trong mỗi lô: mỗi bảng 1 file <ten_bang>.csv`,
    ``,
    `3. Kèm 1 file metadata tên information_schema_columns.csv, lọc schema '${schema}'.`,
    `   Nền tảng chỉ nhận tên kiểu PostgreSQL. Câu lệnh cho ${SOURCE_DB_LABELS[dbType]}:`,
    ``,
    metadataSql(dbType, schema)
      .split('\n')
      .map((line) => `   ${line}`)
      .join('\n'),
    ``,
    `4. Định dạng mọi file: phân tách bằng |  ·  bọc giá trị bằng "  ·  NULL ghi là \\N`,
    `   ·  UTF-8 không BOM  ·  có dòng header là tên cột gốc`,
  ].join('\n');
}
