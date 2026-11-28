/** Lightweight, dependency-free SQL formatter used by compact editors. */
export function formatSqlBasic(sql: string): string {
  const keywords = [
    'select', 'from', 'where', 'group by', 'order by', 'having', 'limit',
    'offset', 'inner join', 'left join', 'right join', 'full join', 'join',
    'on', 'and', 'or', 'not', 'as', 'distinct', 'union all', 'union',
    'with', 'case', 'when', 'then', 'else', 'end', 'is null', 'is not null',
    'in', 'between', 'like', 'desc', 'asc',
  ];
  // Only touch CODE. String literals, quoted identifiers and comments pass
  // through untouched — upper-casing "select"/"from" inside 'text values' and
  // breaking lines inside strings changed what the query compares against.
  const PROTECTED = /('(?:[^']|'')*'|"(?:[^"]|"")*"|`[^`]*`|--[^\n]*|\/\*[\s\S]*?\*\/)/;
  const formatCode = (code: string) => {
    let out = code;
    for (const keyword of keywords) {
      out = out.replace(new RegExp(`\\b${keyword}\\b`, 'gi'), keyword.toUpperCase());
    }
    out = out.replace(
      /\s+(FROM|WHERE|GROUP BY|ORDER BY|HAVING|LIMIT|OFFSET|UNION|UNION ALL)\s+/g,
      '\n$1 ',
    );
    out = out.replace(
      /\s+(INNER JOIN|LEFT JOIN|RIGHT JOIN|FULL JOIN|JOIN)\s+/g,
      '\n$1 ',
    );
    return out;
  };
  // split() with a capture group alternates code / protected segments.
  return sql
    .split(PROTECTED)
    .map((part, i) => (i % 2 === 0 ? formatCode(part) : part))
    .join('')
    .trim();
}
