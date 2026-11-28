// Iceberg namespaces that hold ingested data, mirroring backend
// `app/core/lake_namespaces.py`. The Lake moved every ingest target from `raw`
// to `raw_daily` on 2026-09-27; `/public/app-config.lakehouse_database`
// names the current one, and `raw` is still recognised for tables not moved.
export const LEGACY_INGEST_NAMESPACE = 'raw';

export function ingestNamespaces(current: string | null | undefined): string[] {
  const name = (current ?? '').trim();
  if (!name || name.toLowerCase() === LEGACY_INGEST_NAMESPACE) return [LEGACY_INGEST_NAMESPACE];
  return [name, LEGACY_INGEST_NAMESPACE];
}

export function isIngestNamespace(
  namespace: string | null | undefined,
  current: string | null | undefined,
): boolean {
  const ns = (namespace ?? '').trim().toLowerCase();
  return !!ns && ingestNamespaces(current).some((n) => n.toLowerCase() === ns);
}
